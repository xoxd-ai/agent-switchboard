//! In-memory operation series for `/metrics` (TIN-9221).
//!
//! Every label value comes from a fixed list in this file: an operation
//! name, an outcome code or a histogram bound. No series carries an agent
//! id, a session id, a ticket, a message id or any part of a body, so the
//! label set stays bounded and holds no message or session text. The
//! counters live in process memory and reset when the broker restarts.
//! Prometheus `rate()` and `increase()` handle the reset.

/// The operations the broker serves, the `op` label.
pub const OPERATIONS: [&str; 12] = [
    "register",
    "heartbeat",
    "peers",
    "send",
    "inbox",
    "ack",
    "thread",
    "claim",
    "release",
    "handoff",
    "claims",
    "end",
];

/// The `outcome` label: `ok`, or the stable error code of a failure
/// ([`crate::ErrorKind::code`]).
pub const OUTCOMES: [&str; 9] = [
    "ok",
    "invalid_argument",
    "unregistered",
    "message_unavailable",
    "msg_id_conflict",
    "claim_unavailable",
    "unauthorized",
    "rate_limited",
    "internal",
];

/// Upper bounds, in seconds, of the store latency histogram. 1.5 is the
/// client's request deadline, so a bucket shows how many store calls
/// alone used it up.
pub const LATENCY_BUCKETS: [f64; 13] = [
    0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 1.5, 2.5, 5.0,
];

const OPS: usize = OPERATIONS.len();
const BUCKETS: usize = LATENCY_BUCKETS.len();

#[derive(Default)]
pub(crate) struct OpMetrics {
    outcomes: [[u64; OUTCOMES.len()]; OPS],
    /// Cumulative bucket counts are computed when rendered; this keeps one
    /// count per bucket plus the overflow bucket at the end.
    buckets: [[u64; BUCKETS + 1]; OPS],
    sum: [f64; OPS],
    count: [u64; OPS],
    sends_created: u64,
    sends_replayed: u64,
    deliveries: u64,
    acks: u64,
}

fn op_index(op: &str) -> Option<usize> {
    OPERATIONS.iter().position(|o| *o == op)
}

impl OpMetrics {
    pub(crate) fn outcome(&mut self, op: &str, outcome: &str) {
        let (Some(o), Some(k)) = (op_index(op), OUTCOMES.iter().position(|c| *c == outcome)) else {
            return;
        };
        self.outcomes[o][k] = self.outcomes[o][k].saturating_add(1);
    }

    pub(crate) fn latency(&mut self, op: &str, seconds: f64) {
        let Some(o) = op_index(op) else {
            return;
        };
        let b = LATENCY_BUCKETS
            .iter()
            .position(|bound| seconds <= *bound)
            .unwrap_or(BUCKETS);
        self.buckets[o][b] = self.buckets[o][b].saturating_add(1);
        self.sum[o] += seconds;
        self.count[o] = self.count[o].saturating_add(1);
    }

    pub(crate) fn send(&mut self, created: bool) {
        if created {
            self.sends_created = self.sends_created.saturating_add(1);
        } else {
            self.sends_replayed = self.sends_replayed.saturating_add(1);
        }
    }

    pub(crate) fn delivered(&mut self, messages: u64) {
        self.deliveries = self.deliveries.saturating_add(messages);
    }

    pub(crate) fn acked(&mut self) {
        self.acks = self.acks.saturating_add(1);
    }

    /// The Prometheus text for these series.
    pub(crate) fn render(&self, text: &mut String) {
        use std::fmt::Write;
        text.push_str("# HELP swb_operations_total Broker operations by name and outcome.\n# TYPE swb_operations_total counter\n");
        for (o, op) in OPERATIONS.iter().enumerate() {
            for (k, outcome) in OUTCOMES.iter().enumerate() {
                let n = self.outcomes[o][k];
                if n > 0 || k == 0 {
                    let _ = writeln!(
                        text,
                        "swb_operations_total{{op=\"{op}\",outcome=\"{outcome}\"}} {n}"
                    );
                }
            }
        }
        let _ = write!(
            text,
            "# HELP swb_sends_total Accepted sends: created is a new message, replayed is a retry of a stored msg_id.\n# TYPE swb_sends_total counter\nswb_sends_total{{result=\"created\"}} {}\nswb_sends_total{{result=\"replayed\"}} {}\n",
            self.sends_created, self.sends_replayed
        );
        let _ = write!(
            text,
            "# HELP swb_deliveries_total Messages an inbox read returned, redeliveries included.\n# TYPE swb_deliveries_total counter\nswb_deliveries_total {}\n# HELP swb_acks_total Successful acknowledgements.\n# TYPE swb_acks_total counter\nswb_acks_total {}\n",
            self.deliveries, self.acks
        );
        text.push_str("# HELP swb_store_operation_seconds Time one store call took, the store lock wait included. An inbox long-poll counts each read, not the wait.\n# TYPE swb_store_operation_seconds histogram\n");
        for (o, op) in OPERATIONS.iter().enumerate() {
            let mut cumulative = 0u64;
            for (b, bound) in LATENCY_BUCKETS.iter().enumerate() {
                cumulative += self.buckets[o][b];
                let _ = writeln!(
                    text,
                    "swb_store_operation_seconds_bucket{{op=\"{op}\",le=\"{bound}\"}} {cumulative}"
                );
            }
            cumulative += self.buckets[o][BUCKETS];
            let _ = writeln!(
                text,
                "swb_store_operation_seconds_bucket{{op=\"{op}\",le=\"+Inf\"}} {cumulative}"
            );
            let _ = writeln!(
                text,
                "swb_store_operation_seconds_sum{{op=\"{op}\"}} {}",
                self.sum[o]
            );
            let _ = writeln!(
                text,
                "swb_store_operation_seconds_count{{op=\"{op}\"}} {}",
                self.count[o]
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unknown_labels_are_dropped_and_buckets_are_cumulative() {
        let mut m = OpMetrics::default();
        m.outcome("send", "ok");
        m.outcome("send", "rate_limited");
        m.outcome("made-up", "ok");
        m.outcome("send", "some text from a body");
        m.latency("send", 0.003);
        m.latency("send", 9.0);
        m.latency("made-up", 1.0);
        let mut text = String::new();
        m.render(&mut text);
        assert!(text.contains("swb_operations_total{op=\"send\",outcome=\"ok\"} 1\n"));
        assert!(text.contains("swb_operations_total{op=\"send\",outcome=\"rate_limited\"} 1\n"));
        assert!(!text.contains("made-up") && !text.contains("body"));
        assert!(text.contains("swb_store_operation_seconds_bucket{op=\"send\",le=\"0.0025\"} 0\n"));
        assert!(text.contains("swb_store_operation_seconds_bucket{op=\"send\",le=\"0.005\"} 1\n"));
        assert!(text.contains("swb_store_operation_seconds_bucket{op=\"send\",le=\"5\"} 1\n"));
        assert!(text.contains("swb_store_operation_seconds_bucket{op=\"send\",le=\"+Inf\"} 2\n"));
        assert!(text.contains("swb_store_operation_seconds_count{op=\"send\"} 2\n"));
    }
}
