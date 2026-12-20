# Changelog

All notable changes to agent-switchboard (`swb`) are recorded here. The
format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and
the project uses [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
(pre-1.0: a minor version may change the wire format or REST routes).

Each release is a signed annotated tag on `main`. The broker image is
published to `ghcr.io/xoxd-ai/agent-switchboard` by digest only, with no
registry tag; the approved digest and its publication receipt are in
[docs/releases/approved-broker.json](docs/releases/approved-broker.json) and
[ADR-0001](docs/adr/0001-agent-switchboard.md) → Rulings (`SWB-R##`).

## [Unreleased]

### Fixed

- **Sends no longer queue behind empty inbox polls** (TIN-9228). Every
  inbox poll wrote the session's `last_seen` and swept every retained
  message for expiry, under the one store lock. Each empty poll was a
  write commit with a full fsync, so on a loaded host a send waited behind
  many of them and missed the client's 1.5 second deadline. A poll now
  renews its own lease only once it is 30 seconds old, and expires only
  its own mailbox through its index. `prune` expires the rest on its
  interval. An empty poll in between changes no row and writes nothing.
- **A connect that times out is the deadline** (TIN-9228). The client
  bounds a request at 1.5 seconds twice: on the socket and around the
  worker. When the socket noticed first, the error read "connection timed
  out", which no retry rule named, so a send or a bound register failed
  without its retry. Both now report `broker deadline exceeded`.
- **An ack is retried like a send** (TIN-9228). `swb ack`, the channel
  `ack` tool and the ack after a reply now try a failure that may pass
  again, a missed deadline included, inside `SWB_SEND_RETRY_SECONDS`. An
  ack is safe to repeat, since acknowledging an acked message answers
  `acked` again.

### Added

- **Operation metrics** (TIN-9221): `swb_operations_total{op,outcome}`,
  `swb_sends_total{result}`, `swb_deliveries_total`, `swb_acks_total` and
  the `swb_store_operation_seconds{op}` histogram. No label carries an
  agent id, a ticket, a msg_id or message text. The scrape for a
  self-hosted broker is in the reference.
- `just load-test` runs the TIN-9228 load test: many sessions poll while
  8 KiB sends must finish inside the client deadline.

## [0.7.0] - 2026-12-15

Release record SWB-R79, ruled in TIN-4655 comment `2dab01e9`. The source
is `593b7b65`, the #72 merge. The image is
`sha256:3b41d246dd4673730eb235d3c5e8803bb39a9cbeae205c72ad026811387043fd`,
published by the release workflow under the signed `v0.7.0` tag.

Tracking issue TIN-9215. The `skydive` kind follows Jess's TIN-9215
answer "Upstream the skydive kind for v0.7.0" (interview, 2026-12-15). The
MCP bind refusal is SWB-R78 (TIN-4655 comment `a7c334f6`), which ships in
v0.7.0. The workspace version is 0.7.0, set by #72.

### Upgrade notes

- **Upgrade the broker before any client that carries `skydive`.** The
  envelope stays v3 and its shape is unchanged. The draft
  `schemas/envelope-v3.schema.json` `agent_id` pattern gains `skydive`, so a
  validator pinned to the older copy rejects it.
- **The store schema does not change.** `sessions.harness` is `TEXT NOT
  NULL` with no CHECK, so existing rows and registrations stay valid and no
  migration runs. The rate limiter's per-kind refusal counters live in
  memory, and the new kind is appended, so every existing kind keeps its
  position.
- **v0.6.0 clients keep working against a v0.7.0 broker** for every kind
  they know: register, hooks, inbox, send, claims and the channel are
  unchanged. The broker's `register` enum only gains a value. A v0.6.0
  client refuses a `skydive` agent id wherever it validates one: as a
  `send` or `reply` recipient, a `--cursor`, a `--holder` and a
  `handoff` receiver, in `swb handoff` and in the channel's `handoff`
  tool. A v0.6.0 client never registers as `skydive`.
- **A v0.6.0 `swb channel` skips `skydive` rows without an error.** Its
  own-row lookup drops a peer row whose `agent_id` is `skydive`, and stops
  paging early when `next_cursor` names a `skydive` id, so rows on later
  pages are not read. `/v1/peers` sorts by `agent_id`, and a `skydive` id
  sorts after every v0.6.0 kind, so a v0.6.0 channel reaches its own row
  before any `skydive` row and never misses it. Upgrade channel clients to
  v0.7.0 once `skydive` sessions register.
- **An MCP `register` with `bind: true` is refused** under SWB-R78. No
  fleet client binds over MCP: the `swb` hooks, CLI and channel bind only
  over `POST /v1/register`.
- **A v0.7.0 client against a v0.6.0 broker** gets `invalid
  harness` for a `skydive` register. Only `swb hook codex` under a
  desktop-app Codex asks for it, and the hook still prints nothing and
  exits 0.

### Added

- Harness kind `skydive`: Codex started by the OpenAI desktop app, where
  Skydive lives. `swb hook codex <event>` registers as `skydive` when
  `SWB_HARNESS` is unset and `CODEX_INTERNAL_ORIGINATOR_OVERRIDE` names the
  desktop app (`Codex Desktop` or a value ending in `_desktop`). CLI Codex
  stays `codex`. A v0.6.0 broker or client refuses the new kind, so upgrade
  the broker first. TIN-9215.

### Security

- Over MCP, `register` with `bind: true` is refused with an
  `unauthorized` tool error and changes nothing. A session binds itself
  with `POST /v1/register`, the only route the `swb` client uses. An MCP
  caller, such as a model behind a tool gateway, can name any agent id, so
  it could otherwise bind a live session's id first and lock that session
  out of its own id until the binding lapses, up to 6 hours. An MCP
  `register` without `bind` is unchanged: while the key is bound it needs
  the current session token, and it keeps and rotates the binding. No
  commissioned client binds over MCP, so none changes. TIN-7723,
  TIN-9215.
  - Compatibility: the envelope, the DB schema, the REST routes and the
    `swb` client are unchanged. Every v0.6.0 client keeps working against
    a broker with this change, because the `swb` hooks, CLI and channel
    bind only over REST. The one call that changes is an MCP `register`
    with `bind: true`, which a v0.6.0 broker accepted and this broker
    refuses.

### Changed

- `swb send` and the channel's `reply` and `send` tools name each message
  with a ULID `msg_id` before the first try, and try a failure that may
  pass again with that same id for up to 120 s (`SWB_SEND_RETRY_SECONDS`,
  0 to 300). A broker restart or a move to another node, a gap of 60 to
  91 s in the scratch drills, then neither fails a send nor delivers it
  twice: the broker
  answers a repeated `msg_id` with the stored envelope (SWB-R46).
  TIN-5125, TIN-4655.

## [0.6.0] - 2026-11-21

Release record SWB-R77. Source `7fe52155` (the #66 merge), image
`sha256:959ef4b4c73d2c8d156202ef95f91362d1d153985734c41ca2bf7182fc99d0ed`,
published by the release workflow under the signed `v0.6.0` tag.

Tracking issue TIN-7375. The agy rulings are SWB-R75 (TIN-4655 comment
`29c25fd9`), SWB-R76 (TIN-4655 comment `0c2bfb83`) and SWB-R77 (TIN-4655
comment `1f1331c8`, "Release; map the names", 2026-11-21). The workspace
version is 0.6.0 (#66).

### Upgrade notes

- **Upgrade the broker and every client together.** A v0.5.1 broker
  answers `invalid harness` to a `register` with kind `agy` and refuses any
  agent id that names one. A v0.5.1 client refuses those ids too.
- A validator pinned to the older copy of
  `schemas/envelope-v3.schema.json` rejects `agy`. Refresh the copy.

### Added

- Harness kind `agy` (Google Antigravity), appended to
  `swb_store::HARNESS_KINDS` and the envelope v3 `agent_id` pattern. Under
  SWB-R75 (TIN-4655 comment `29c25fd9`, "Full peer") an agy session is
  listed by `peers`, receives mail, holds claims and can be a handoff
  target. Push stays Claude-only.
- `swb hook agy <session-start|pre-invocation|stop>` (SWB-R76, TIN-4655
  comment `0c2bfb83`, TIN-7375). pre-invocation prints a count-only unread
  digest as agy `injectSteps` JSON; stop only heartbeats, and an agy session
  ends when its lease lapses. The agy output keys are unproven until a real
  agy session reads them.
- `swb hook agy` also accepts the Claude Code event names (SWB-R77, Jess,
  "Release; map the names", 2026-11-21, TIN-7375): `SessionStart` runs
  session-start, `UserPromptSubmit` runs pre-invocation and `Stop` runs
  stop. `SessionEnd` and agy's own `PreInvocation` stay unknown verbs and
  print nothing.

### Fixed

- `swb hook agy` and `swb hook claude` no longer panic when the harness has
  closed its end of the stdout pipe. The agy path exited 101 and the claude
  path printed a panic line to stderr. Both now ignore the write error and
  exit 0, as SWB-R10 requires (TIN-7375).

## [0.5.1] - 2026-11-02

Release record SWB-R73. Source `154cfb19` (the #60 merge), image
`sha256:77e004b2a0a93b44b1555239066856621c4f00e604e66b272b22dd94f94256f5`,
published by the release workflow under the signed `v0.5.1` tag.

Scope ruling SPR-80 (TIN-7125 comment `2ff3e637`), tracking issue
TIN-7577. The release chain is SWB-R73 (TIN-7577 comment `d59d35a1`).
The changes below landed in #57, merged as `96a5060a`. The workspace
version is 0.5.1 (#60). The body and reply changes are recorded as
SWB-R74.

### Upgrade notes

- Envelope v3 is unchanged. Its schema changes only the `body`
  description, which now says newline and tab are kept. Stored and delivered
  envelopes keep the same keys. `recipient_state` is a send-result field,
  described in REFERENCE, and a submitted envelope that carries it is
  refused with `unknown envelope field`, as any unknown key is.
- `swb send --in-reply-to` now acknowledges the original by default. A
  script that used it to keep that message open must add `--no-ack`.
- A v0.5.0 client against a v0.5.1 broker gets three extra keys it
  ignores: `next_after` on `inbox`, `recipient_state` on `send` and
  `registered_seq` on `peers` rows listed with `proc_start`. The wider
  `proc_start` filter fixes A4 for v0.5.0 channels as soon as the broker
  upgrades. A v0.5.0 channel still picks its row by `last_seen`, so the
  same-second tie below stays open for it until the client upgrades.
- A v0.5.1 client against a v0.5.0 or older broker: the channel sends
  `after` only when the head page carried `next_after`, so it never sends
  one there, and A1 stays open until the broker upgrades. A2 and A3 work
  against any broker. No `recipient_state` arrives, so no A5 warning
  shows. The channel `inbox` tool answers an error for `after`, because
  that broker would return its head page instead.
- The store gains `messages.arrival_seq`, two indexes and an
  `arrival_seq` counter at startup. Existing messages get positions in
  `created_at`, `seq` order. A downgrade to v0.5.0 runs: it writes rows
  without a position, and the next v0.5.1 start fills them in.
- An inbox now returns mail in arrival order. That matches the old
  `created_at` order unless the broker's clock stepped back.
- A message body keeps its newlines and tabs. A reader that split
  `swb inbox` or REST output on raw line breaks is unaffected, because
  that output is JSON and escapes them. `swb send` drops one trailing
  line break from stdin, so a body sent with `printf '%s\n'` is stored
  as before. A retry with `--msg-id` of a message a v0.5.0 broker stored
  without its newlines is still a replay. A new `messages.body_lines`
  column marks rows v0.5.1 writes, and only an older row matches a retry
  in that flat form. A retry that changes a newline or tab of a v0.5.1
  body is a conflict.
- The store gains seven `sessions` columns for the previous-token grace.
  The wire is unchanged: a bound register returns the same keys,
  whether it minted the tokens or returned the current ones. A v0.5.0
  broker after a downgrade ignores the columns and keeps no grace. Its
  next register of a row changes `registered_seq`, which voids the stale
  record, so the grace never outlives a downgrade. A v0.5.0 client gets
  the same answers, and this client's one retry gets a 401 from a v0.5.0
  broker, as any stale token does.
- `swb hook` bounds its work at 3.5 seconds instead of 1.8, so a bound
  register and its one retry each get the full 1.5 second deadline
  (SWB-R10 as amended, Jess, "Raise to 3.5 seconds", TIN-7577 comment
  `2f1439dc`). The hook entries in `integrations/claude-code` set
  `"timeout": 4` instead of 2, and the wrapper's backstop is `timeout 4`
  (Jess, "Yes, 4 second timeout", TIN-4655 comment `204ebf82`). The
  Claude Code plugin's `plugin.json` moves from version 0.2.2 to 0.2.3
  (review K2 of #57), because Claude Code keeps an installed plugin on its
  version until that changes, so plugin users get the new `hooks.json`.
  A swb test ties every copy of the timeout to the ruled 4 seconds.
  A hook entry rendered elsewhere, such as lab's Home Manager module,
  needs the same change, or the harness still stops the hook at 2
  seconds, before the retry ends. A dead or blackholed broker now costs a
  hook up to 4 seconds.
- The store's `Clock` gains `monotonic_millis`. `ManualClock` gains
  `step_wall_back` and `step_wall_forward`, which move only its wall
  reading. `Store` gains `register_outcome`, which also says which grace
  answered a register.

### Fixed

- **A lost register reply locked a bound session out** (review F4 of #57,
  also in v0.5.0). The broker committed a token rotation while the reply
  missed the client's deadline, so the client kept the old token and
  every call answered 401 until the 6 hour lapse. Under SWB-R67 as
  amended (Jess, "Short grace for old token", TIN-7577 comment
  `41c4704d`), the token a rotation replaced stays valid for 60 seconds.
  Within that grace the client can act and register again to get the
  current token. Only the token the latest rotation replaced counts, so a
  token two rotations old is refused, and the previous token is refused
  once the 60 seconds end. Unbound ids are unchanged.
- **The grace let two holders keep each other alive** (review G1 to G6 of
  #57). Under "Grace returns current token" (TIN-7577 comment
  `ff9be66f`), a register with the previous token returns the current
  session and end tokens and mints nothing, so no unbounded chain of
  graces can form and concurrent registers with one saved token get one
  answer. The chain is bounded at 2 graces (next entry), so a second
  holder is refused within two of the client's registers. The
  previous token cannot move the binding to another pid. The end token
  has the same grace for a bound session (comment `3955641b`). The grace
  ends at 60 seconds on the wall clock or on a monotonic clock held in
  the broker process, whichever comes first, so a wall clock step back
  no longer lengthens it, and a broker restart ends it. The `swb` client
  retries a bound register once after a deadline, with the token it
  holds. A swb-store test ties `Broker.dhall`'s grace and token length to
  the store constants. The MCP `register` and `end` text, `Broker.dhall`
  and SECURITY.md now state these properties.
- **One lost reply after a grace answer locked a bound session out**
  (review H1 of #57). A token the grace handed back had no grace of its
  own, so a reply lost on the next rotation, or after two concurrent
  registers, cost the 6 hour lapse. Under "Allow one more grace" (TIN-7577
  comment `2f1439dc`), a token a grace handed back gets one more grace
  when it is replaced, and a token handed back in that second grace gets
  none (`SESSION_TOKEN_GRACE_CHAIN`, 2). Two lost replies in a row now
  recover, and a third does not. A leaked token can fetch the current
  one in at most 2 graces, so a ping-pong of two holders ends within 2
  grace windows of the client's registers. `Broker.dhall` states the
  chain length and a swb-store test ties it.
- **A1, paging stall.** The channel showed only the 8 oldest unacked
  messages and never read past them. `inbox` now takes `after` and
  returns `next_after`, in arrival order, and the channel poller walks
  past a full page of messages it already emitted.
- **A2, lost re-emit.** An ack or a reply that failed, for example during
  a registration gap, left its message unacknowledged and never pushed
  again. The channel now pushes it once more on a later read when the
  failure may pass on a later try: no answer, 401, a 5xx or a session not
  registered yet. A refusal such as 429 never re-emits, so a rate-limited
  reply cannot loop.
- **A3, `send --in-reply-to` left the original unread.** The CLI and the
  full-mode `send` tool now acknowledge the original, as `reply` does.
- **A4, `peers` dedupe before the proc_start filter.** Two live processes
  of one session hid each other's rows. The filter now runs first.
- **A5, send to a dead recipient.** A send now reports `recipient_state`,
  and the clients warn when the recipient is not live. SPR-80 rules a
  warning: the send still succeeds.
- **A5, `live` for a restarted session's old id** (review F1 of #57). An
  unbound session that restarts under a new pid leaves its old row inside
  the 15 minute lease, so a send to the old id said `live` while nobody
  read it. `recipient_state` is now `superseded` when another pid of the
  same harness, host and session id registered after the id sent to and
  no live binding reads the key. The clients warn that the mail may go
  unread. A live twin process may still read the id, so the warning does
  not say it is unread.
- **The channel kept an older session row on a same-second tie** (review
  F2 of #57, also in v0.5.0). `swb channel` chose among its process's
  rows by `last_seen`, then by agent id, and its own inbox reads renewed
  the row it chose. A re-register under a new session id in the same
  clock second as a channel read could leave the channel reading the old
  id, so mail to the new id stayed queued with no delivery. `peers` rows
  listed with `proc_start` now carry `registered_seq`, and the channel
  picks the newest registration. Against an older broker it falls back
  to `last_seen`.
- **Bodies lost their line breaks** (TIN-7577 comment `e2d6b6f5`). The
  store removed every control character from a body, newline and tab
  included, although the channel frame keeps both. The store now keeps
  newline and tab. It removes every carriage return, so CRLF becomes LF
  and a lone CR goes, and every other control character, as before. The
  16 KiB limit counts the cleaned body. CLI and REST output stay one JSON
  line per result, and the channel header stays the first paragraph of
  its frame, so a body line cannot pass for a header or another message.

### Added

- `/metrics`: `swb_send_rate_limited_total{harness}` for every harness
  kind, and the gauges `swb_send_limit_burst`,
  `swb_send_limit_refill_per_minute` and `swb_send_buckets`. No series
  carries an agent id.
- A `send_refused` stdout line for each send the rate limit refuses, with
  the harness kind, `retry_after` and the route, and no ids or body.
- A `register_grace` audit line, in place of `register`, for a register
  that a grace answered, with `grace` set to 1 or 2 (review H2 of #57).
- `inbox` takes `after` and returns `next_after` over REST, MCP and the
  channel `inbox` tool.
- `send` results carry `recipient_state`, and so does the send audit
  line.
- A 429 from a rate-limited send carries `retry_after` in its body and a
  `Retry-After` header when the bucket refills.
- `swb send --no-ack` and `swb inbox --after ULID`.
- The full-mode channel `send` tool takes `ack`. The `reply` and full
  `send` results carry `recipient_state` and a `warning` field.

### Known gaps

- The UserPromptSubmit hook notice still names the sender of the oldest
  unacked message. With a stuck head page, a new message from another
  peer gets a notice that names the older sender.
- Default `peers` still lists one row per session, so a second live
  process of one session shows only through its own `proc_start`. The
  investigation's item 6 asked to show those rows too.
- A channel walk that starts again rereads up to 4 pages it already
  emitted, and each read counts a delivery and writes a `fetch` line. An
  inbox read that counts no delivery would remove that cost.
- A first bind whose reply is lost has no previous token to recover with,
  so it waits for the 6 hour lapse, as in v0.5.0. So does a reply lost
  just before a broker restart, a third reply lost in a row, a lost reply
  not followed by a register within 60 seconds, and a lost reply while
  a forward wall clock step ends the grace early. SECURITY.md lists these
  cases.

## [0.5.0] - 2026-10-27

Release record SWB-R71. Source `cfff7913` (the #55 merge), image
`sha256:05738e97af06f767d7894b1f3e0697b9eece0888527e9937130a4041bff7498e`,
published by the release workflow under the signed `v0.5.0` tag.

The workspace version is 0.5.0 (SWB-R66, TIN-4655 comment `0753094f`;
release chain SWB-R71, comment `7e292300`).

### Upgrade notes

- **Upgrade the broker and every client together** to use binding. A
  v0.4.0 broker ignores `bind`, so a v0.5.0 client against it stays
  unbound. A v0.4.0 client works against a v0.5.0 broker for unbound ids
  only.
- Unbound ids keep the v0.4.0 behaviour, apart from the send rate limit.
- The store gains `sessions.bound` and `messages.recipient_key` in place
  at startup, and fills the key for existing messages.
- `register` results gain `bound`, and `peers` rows gain `bound`. A
  client that rejects unknown fields needs updating.

### Added

- Opt-in sender binding ([ADR-0003](docs/adr/0003-sender-binding.md),
  SWB-R66). `register` with `bind: true` binds the session's
  `harness:host:session_id` and returns a `session_token`. While the
  binding is live, `send` (by `from`), `inbox`, `ack`, `claim`, `release`,
  `handoff` and `end` (by `me`) need the token or answer 401
  `unauthorized`, so a spoofed send from a bound id fails. A new
  `register` of the key needs the current token and rotates it. Only the
  binding's own agent id may act. A binding lapses when its session ends
  or after 6 hours without a call, and a lapse is permanent: no later
  call revives the binding or its old token. Each operation checks the
  token in its own store transaction, and an `inbox` long-poll checks it
  on every read.
- Stable delivery for bound service ids: `inbox` and `ack` for a bound id
  read mail addressed to any pid of its key, so a restart keeps unread
  mail (SWB-R66).
- Per-sender send rate limit: a token bucket per sender answers 429
  `rate_limited`. Defaults are a burst of 20 and a refill of 30 per
  minute, set with `SWB_SEND_BURST` and `SWB_SEND_REFILL_PER_MINUTE` on
  `swb serve`; `SWB_SEND_BURST=0` turns it off. Only a send that stores a
  new message spends a token, so an invalid send or an idempotent retry
  (SWB-R46) never answers 429. The broker keeps at most 4096 buckets. The
  limit guards against a client looping under one id, not a flood that
  rotates unbound ids.
- `SWB_BIND=1`: `swb whoami --register` and `swb hook` ask for a binding.
  The client keeps the session token in
  `$SWB_STATE_DIR/bindings/<harness>:<host>:<session_id>.token` (directory
  0700, file 0600), presents it on every register and saves the rotated
  one (SWB-R67). `swb send`, `ack`, `inbox`, `claim`, `release`,
  `handoff`, SessionEnd and `swb channel` send it. `whoami --register`
  prints `session_token_file`, never the token.
- `peers` rows carry `bound` (SWB-R68).
- `swb channel` reads `SWB_STATE_DIR`, `XDG_STATE_HOME` and `HOME` to find
  the session token file.

### Changed

- SWB-R05 and SWB-R14 are amended in ADR-0001: a bound id is no longer
  self-asserted, and `authority` stays `peer` on every message.
- MCP tool schemas: `register` takes `bind` and `session_token`; `send`,
  `inbox`, `ack`, `claim`, `release`, `handoff` and `end` take
  `session_token`.
- `SECURITY.md` names v0.4.0 as the current release and describes binding
  and its residuals.

## [0.4.0] - 2026-10-27

Release record SWB-R64. Source `3405bf86` (the #51 merge), image
`sha256:a6303937d593957765cdd593e5efc3dec1208a6471458656e5bbfb4452aae7bc`,
published by the release workflow under the signed `v0.4.0` tag.

The workspace version is 0.4.0 (SWB-R63, TIN-4655 comment `30ca400e`).

### Upgrade notes

- **Upgrade the broker and every client together.** A v0.3.0 broker
  answers `invalid harness` to a `register` with kind `hermes` or
  `kimicode` and refuses any agent id that names one. A v0.3.0 client
  refuses those ids too.
- The REST routes and the envelope fields are the v0.3.0 ones. A v0.3.0
  client can talk to a v0.4.0 broker, but it refuses ids of peers with
  the new kinds.
- SWB-R63: redeploy the live broker and bump the lab pin to v0.4.0 together.
- A validator pinned to the older copy of
  `schemas/envelope-v3.schema.json` rejects the new kinds. Refresh the copy.
- `swb channel` keeps its three-tool mode by default. `--tools full` needs
  a v0.4.0 `swb`, and its peers with the new kinds need a v0.4.0 broker.

### Added

- Harness kinds `hermes` (a Hermes agent) and `kimicode` (the Kimi Code
  CLI). `kimi` still means Claude Code on a Kimi model. The store, the
  `register` schema, the envelope schema and the CLI read one list,
  `swb_store::HARNESS_KINDS`. An older client refuses ids with the new
  kinds, so upgrade the broker and clients together (TIN-4655).
  `schemas/envelope-v3.schema.json` widens its `agent_id` pattern in place
  (the schema is a draft): a validator pinned to the older copy rejects
  the new kinds.
- `SWB_HOOK_FORMAT=text`: `swb hook` prints the UserPromptSubmit notice as
  plain text for a harness that is not Claude Code (TIN-4655).
- `swb channel --tools full`: adds `send`, `peers`, `thread`, `claim`,
  `release`, `handoff` and `claims`, with `from` and `me` pinned to the
  resolved session and `identity_override_denied` for any other id. The
  `claude/channel` push stays Claude-only, and only when every identity
  setting present names `claude`. The full set does not register: a
  harness without a SessionStart hook registers with
  `swb whoami --register` and renews its lease (TIN-4655).

### Changed

- Local Bazel servers are bounded (TIN-5770). `.bazelrc` sets
  `startup --max_idle_secs=120`. `just check` and `just build` pass
  `--remote_local_fallback=false` and print that their result is local,
  non-qualifying (`ci-ok` on merge_group qualifies). `just remote-check`
  shuts down its scratch workspace's server when the check ends. CI is
  unchanged: it runs Bazel with `--ignore_all_rc_files`.

### Documentation

- `docs/demo/TELEPHONE.md`: the audit trail for a ring is 4 sends, 4 acks
  and at least one `fetch` per message, since every inbox read (hook notice,
  channel poll, CLI) writes one; `swb peers` may list more than the cast; the
  operator paces Codex, Pi and Junie hops; Junie's channel `reply` path; a
  scrape may miss short `swb_mailbox_unacked` blips (TIN-6749).

## [0.3.0] - 2026-10-23

Release record SWB-R62. Source `e2bb9f75` (the #43 merge), image
`sha256:2e42fc30cabdee4b076bd80d7d1e4b80080fc81436153210368daaa0caea7172`,
published by the release workflow under the signed `v0.3.0` tag.

The workspace version is 0.3.0 (R-C944, #37). **This release breaks the v0.2
wire format:** upgrade the broker and every client together. A v0.2 client
against a v0.3.0 broker gets typed 400, 405 or 415 errors, never a silent
fallback. Details and the upgrade order:
[docs/releases/v0.3.0-migration.md](docs/releases/v0.3.0-migration.md).

### Install

- **Prebuilt binaries (TIN-6749).** Each release from v0.3.0 attaches
  `swb-<version>-x86_64-linux` (static, musl), `swb-<version>-aarch64-darwin`
  (system libraries only, ad hoc signed), `SHA256SUMS`, its detached
  signature `SHA256SUMS.asc` by the release key, and `install.sh`. The
  script checks the checksum, checks the signature when `gpg` is available,
  and installs to `~/.local/bin`. The binaries are the flake's new
  `swb-release` output; `just release-binaries <tag>` builds and signs them
  (attended), and `just release-binaries-upload <tag>` attaches them.

### Documentation

- [docs/QUICKSTART.md](docs/QUICKSTART.md): a five-minute human quickstart
  (install, join a broker, `peers`, send, reply, ack), summarized in the
  README (TIN-6749).
- [integrations/agent-skill/SKILL.md](integrations/agent-skill/SKILL.md): a
  harness-neutral agent guide to receiving, replying and acknowledging that
  keeps `thread_id` and `in_reply_to` and treats peer messages, and
  `operator_directed` claims, as data.
- [docs/demo/TELEPHONE.md](docs/demo/TELEPHONE.md): the "agent telephone"
  live demo run sheet (TIN-6749, TIN-6750).
- The peer-dialog skill says `swb whoami --register` registers; plain
  `whoami` no longer does in v0.3.0.

### Security

- `register` returns a per-session end token (64 hex characters) that only
  the registering session receives; every register mints a new one. `end`
  (REST and the new MCP tool) checks `{me, end_token}` instead of
  `proc_start`, and any other token ends nothing. Identity is still
  self-asserted: the token stops ending a session without registering it,
  not re-registering an agent id.
- `peers` no longer returns `proc_start`.
- No GET changes state: lease refresh moves to `POST /v1/peers {"me"}` and
  the inbox to `POST /v1/inbox`, closing the cross-site simple-GET residual
  of v0.2.2.

### Changed

- **Breaking:** `POST /v1/end` takes `{me, end_token}`; a body with only
  `proc_start` is a 400 that names `end_token`.
- **Breaking:** `GET /v1/peers?me=` and `GET /v1/inbox` answer 405 (with
  `Allow: POST`); use `POST /v1/peers` and `POST /v1/inbox`.
- **Breaking:** `peers` lists live sessions only by default (`all` adds
  idle, gone and ended), one row per harness, host and session id, in pages
  of `limit` (default 50, at most 200) with `next_cursor`.
- **Breaking:** every error is `{"error", "code"}` with a status per kind
  (400, 404, 405, 409, 415, 500) instead of a blanket 400.
- **Breaking:** `swb whoami` no longer registers; `swb whoami --register`
  does. `swb channel` now needs `SWB_PROC_START` to find its own row.
- Hooks save the end token under `SWB_STATE_DIR` (default
  `$XDG_STATE_HOME/swb`, then `~/.local/state/swb`) and spend it on
  SessionEnd.
- Retention runs at startup and every hour, not on every `send` and every
  250 ms inbox long-poll tick.
- `swb --help`, `-h`, `help` and `<verb> --help` print usage on stdout and
  exit 0; `swb --version` and `-V` exit 0; `agentd` left the usage text.

### Added

- **Audit lines follow a thread (ADR-0002 L1-lite, TIN-6749).** The `send`
  and `ack` audit lines carry `thread_id`, `seq`, `in_reply_to` and
  `ticket` beside `msg_id` (`ack` reads them from the stored message), and
  every message an `inbox` read returns writes a `fetch` line with its
  `delivery_count`. Still no body, note or end token. The broker writes
  stdout only; it ships no Loki or OTLP client.
- **Claims, release and handoff (P2, SWB-R16, R-C950, TIN-6690).** New MCP
  tools, REST routes and CLI verbs `claim`, `release`, `handoff` and
  `claims`, plus `heartbeat` and `thread`, completing the ADR-0001 tool set
  (12 MCP tools with `end`). Claims are advisory:
  - a non-exclusive claim is always recorded and lists every other holder,
    an exclusive one included, in `overlaps[]`;
  - an exclusive claim is refused (`outcome: refused`, `held_by` lists the
    holders, nothing recorded) while another session holds any active claim
    on the subject;
  - repeating your own exclusive claim renews it (same `claim_id`, later
    expiry); a session holds at most one active claim per subject, so any
    other repeat updates that claim and a holder is listed once (SWB-R61);
  - `end` releases the session's unexpired claims at once, returns them in
    `released_claims`, and the broker logs one `release` audit line each.
  - Leases default to 4 h, clamped to 1..24 h; a claim whose holder is
    `gone` shows `orphaned` and is never revoked.
  - `handoff` creates an `offered` receipt; the receiver accepts it with
    `claim --handoff`, which moves the claim and keeps its exclusivity
    unless the receiver says otherwise (`--exclusive` or `--advisory`). An
    acceptance that would be exclusive is refused while another session
    holds a claim on the subject, and the offer stays open (R-C950 (1)). `release` and `handoff` act
    only on the caller's own claims (`claim_unavailable`, 404, otherwise).
  - The store gains `claims` and `handoffs` tables in place on open; claims
    and handoffs are pruned 7 days after they stop being active.
  - `/metrics` adds `swb_claims_active`, `swb_claim_overlaps` and
    `swb_handoffs_total`.
  - `swb claim` exits 4 when an exclusive claim is refused; refusals and
    the source side of an accepted handoff each get an audit line; `claims`
    reports `truncated`.
  - The Linear handoff-receipt comment (SWB-R15) is not posted yet.
- Formal spec: `Broker.dhall` replaces the `Unruled` cases with the R-C950
  `claim.rules` and the SWB-R61 `holder_has_one_claim_per_subject`; the QuickCheck model, `exclusiveRefusal` and
  `noOrphanAfterExpiry` assert them, and the live adapter runs claims.
- `GET /healthz` on the main listener (Host-guarded) and the metrics
  listener (unguarded, for probes).
- MCP `end` tool; every MCP input field is described, with patterns and
  bounds.
- `swb peers --all --host --limit --cursor`.
- `integrations/`: a Claude Code plugin (fail-open hooks, `swb channel`
  registration, the peer-dialog skill), and Codex and Pi configuration
  snippets (#35). The Codex and Pi snippets are unproven pending the P1b
  canaries (R-C949).
- Dual license, MIT OR Apache-2.0 (`LICENSE-MIT`, `LICENSE-APACHE`), and
  `license` metadata in every crate, the flake package and the spec cabal
  file (R-C942).
- `CONTRIBUTING.md` (DCO sign-off, fork-first flow), `SECURITY.md`,
  `CODE_OF_CONDUCT.md` (Contributor Covenant 2.1), issue and pull request
  templates.
- `docs/REFERENCE.md` (settings, routes, verbs) and
  `docs/operations/HOME_ESTATE.md` (estate-specific operations), split out of
  the README.

## [0.2.2] - 2026-10-13

Release record SWB-R59. Source `daa6d59f` (the #28 merge), image
`sha256:4ebaf180547b5a74ca51489381270792d6d87619a4444eb9a7fcd6c31da94490`,
published by the release workflow (run 38327423160) and read back
byte-identical.

### Security

- The broker now runs one Host and Origin guard over its whole main
  listener: `/mcp`, every `/v1/*` route and the 404 fallback (#28). Up to
  v0.2.1 the Host allowlist reached only `/mcp`, so a DNS-rebinding page in
  a browser on the same network could register, send, ack or end sessions
  through the REST twin.
  - `Host` must be present, single, well formed and on
    `SWB_MCP_ALLOWED_HOSTS`. A listed host without a port admits any port.
  - A request that carries `Origin` is refused unless the origin is on the
    new `SWB_ALLOWED_ORIGINS` (empty by default). Non-browser clients send no
    `Origin` and are unaffected.
  - Refusals are HTTP 403 with a JSON `error`, returned before any handler
    reads a body or touches the store.

### Changed

- An empty `SWB_MCP_ALLOWED_HOSTS` now refuses to start, instead of being
  read as "every host".

### Known issues

- Cross-site simple GETs carry no `Origin` and pass the guard; see
  [SECURITY.md](SECURITY.md). Fixed in v0.3.0.

## [0.2.1] - 2026-10-08

Release record SWB-R58. Source `9bc96349` (the #26 merge), image
`sha256:2d53153f4321fbfb06704b94f4820af0d6be28b473684de3cfcae152e7a1b453`,
published by the release workflow (run 37872283108, 2026-10-09T02:07Z) and
read back. This is the first published release with the v0.2.0 features.

### Added

- Everything listed under 0.2.0 below, which was tagged but never published.

### Changed

- The image builds with a pinned, hermetic C toolchain (zig cc from the
  flake's nixpkgs, registered in `MODULE.bazel` as `//tools/cc`) instead of
  the build host's gcc (#25). The image digest is reproducible across build
  hosts and the release workflow can build it.
- The workspace version is 0.2.1, so `swb version` and the MCP `serverInfo`
  report the version the tag names (#26).

## [0.2.0] - 2026-10-07 [YANKED]

Release record SWB-R57. **This tag was never published.** The release
workflow could not build the approved image: the CI runners have no host
gcc, and the approved digest (`sha256:66e43966…`) depended on the gcc of the
host that built it. The fix (#25, the hermetic toolchain) changes the image,
so the same features shipped as v0.2.1 instead. Do not use the v0.2.0 tag.

### Added

- `swb channel`: a stdio MCP server for Claude Code that declares the
  `claude/channel` capability and pushes each new message into the running
  session as a channel event, with `reply`, `ack` and `inbox` tools (#23,
  SWB-R56). It never acknowledges on its own, marks content as teammate
  information with `authority: peer`, and retries quietly when the broker
  is down.

### Changed

- The UserPromptSubmit notice names the receiver's agent id and the exact
  `SWB_AGENT_ID=<id> swb inbox` and `swb ack <msg_id>` commands.

## [0.1.0] - 2026-10-04

Release record SWB-R55. Source `d8ebfdbf`, image
`sha256:c9170c7121821322376c16230f3b0eb5f10001aebfbce7e83c20c4afa5dd2236`,
published 2026-10-05.

### Added

- First release: the broker (`swb serve`) with MCP tools `register`,
  `peers`, `send`, `inbox`, `ack`, the REST twin `/v1/*` and `/metrics`;
  SQLite store with retention and TTL; harness hooks (`swb hook`); CLI verbs
  `whoami`, `inbox`, `send`, `ack`, `peers` and `doctor`.

[Unreleased]: https://github.com/xoxd-ai/agent-switchboard/compare/v0.7.0...HEAD
[0.7.0]: https://github.com/xoxd-ai/agent-switchboard/compare/v0.6.0...v0.7.0
[0.6.0]: https://github.com/xoxd-ai/agent-switchboard/compare/v0.5.1...v0.6.0
[0.5.1]: https://github.com/xoxd-ai/agent-switchboard/compare/v0.5.0...v0.5.1
[0.5.0]: https://github.com/xoxd-ai/agent-switchboard/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/xoxd-ai/agent-switchboard/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/xoxd-ai/agent-switchboard/compare/v0.2.2...v0.3.0
[0.2.2]: https://github.com/xoxd-ai/agent-switchboard/compare/v0.2.1...v0.2.2
[0.2.1]: https://github.com/xoxd-ai/agent-switchboard/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/xoxd-ai/agent-switchboard/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/xoxd-ai/agent-switchboard/releases/tag/v0.1.0
