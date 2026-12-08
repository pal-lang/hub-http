# The hub protocol over HTTPS, version 1

This is the whole specification a hub is built against to work with `@pal-lang/hub-http`. A hub keeps a project's
decision snapshot and a log of events for it; `pal-cli` sends the snapshot and its own events, and hears the hub's
events back. The shapes named here (`Snapshot`, `SnapshotDelta`, `Envelope`, `HubCapabilities`, ...) are the
TypeScript types of `@pal-lang/sdk/hub`; the digest and the delta use its functions (`snapshotDigest`, `itemsOf`,
`assemble`, `applyDelta`), so every side computes the same digest from the same decisions.

`@pal-lang/hub-http/testing` checks a hub against this file (section 10).

## 1. Address, headers and the token

- **Base**: the configured address plus `/v1`, for example `https://hub.example.test/v1`. `{p}` below is the
  configured project name, percent-encoded.
- Every request carries:
  - `Authorization: Bearer <token>`. A token is never put in the address.
  - `Pal-Client: pal-cli/<version> @pal-lang/hub-http/<version>`.
  - `Pal-Client-Id: <ULID>`: one per checkout of the project, stable across runs. Acknowledgements are kept per
    project and client id.
  - `Accept` and `Content-Type` as each call says.
  - `Pal-Request-Id` and `Pal-Correlation-Id`, both optional, each `[0-9A-Za-z_-]{8,64}`: the request's own id (new
    per request; a retry is a new request with a new id) and the id of the flow it belongs to on the ground.
- **A hub that lists the feature `trace` answers every request with `Pal-Request-Id`**: the request's own when it
  was well-formed, else one the hub makes (never a malformed one echoed). A hub uses either id for nothing but its
  records; it grants nothing and names no file.
- **The token rule.** A token belongs to exactly one project. A request with no token or a token the hub does not
  know gets `401`. A known token used under another project's path gets `403`, so a token pasted into the wrong
  project fails loudly. A project the hub does not know gets `404` with the code `unknown_project` (checked before
  the token's project).
- The client follows a redirect only to the same scheme, host and port, and never sends the token elsewhere. It
  reads at most 5 MB of any answer.

## 2. The calls

| # | Call | Request | Success |
| --- | --- | --- | --- |
| 1 | `GET /v1/hello` | | `200 { protocol: "pal-hub", versions: [1], kinds: { down, up, reserved }, features, limits }` |
| 2 | `GET /v1/projects/{p}` | | `200 { project: { name, title }, snapshot: { version, digest } or null, acked }` |
| 3 | `GET /v1/projects/{p}/events?after={seq}` | `Accept: text/event-stream`; `Last-Event-ID: <seq>` on reconnect | an event stream (section 3) |
| 4 | `GET /v1/projects/{p}/events?after={seq}&wait={s}` | `Accept: application/json` | `200 { events: Envelope[], cursor }` |
| 5 | `POST /v1/projects/{p}/acks` | `{ seq }` | `204` |
| 6 | `PUT /v1/projects/{p}/snapshot` | the whole `Snapshot` as JSON, `Content-Encoding: gzip`, `Pal-Digest: <digest>` | `201 { version, digest }`; `200 { version, digest, unchanged: true }` |
| 7 | `POST /v1/projects/{p}/snapshot/delta` | a `SnapshotDelta`, `Idempotency-Key: <ULID>` | `201 { version, digest }` |
| 8 | `POST /v1/projects/{p}/events` | one ground event (`Envelope` with `seq: null`), `Idempotency-Key: <its id>` | `201 { seq, state }`; `200 { seq, state, duplicate: true }` |
| - | `POST /v1/projects/{p}/replies/{id}` | reserved for `query.reply` | not built: `404` |

### 2.1 `hello` (1)

The body is `HubCapabilities` with the kinds grouped: `kinds.down` (hub to ground: `task`, `snapshot.wanted`),
`kinds.up` (ground to hub: `task.event`), `kinds.reserved` (`query`, `query.reply`). `features` names what the hub
serves: `events.stream`, `events.poll`, `snapshot.delta`, and `trace` when it keeps the ids of section 1 and of an
envelope's `trace` (sections 3 and 8.1). `limits`:

| Limit | Meaning | Usual value |
| --- | --- | --- |
| `snapshotBytes` | the largest snapshot, as uncompressed JSON | 5000000 |
| `deltaItems` | the most upserts plus deletes in one delta | 10000 |
| `eventBytes` | the largest ground event body | 65536 |
| `heartbeatSeconds` | the interval of the stream's heartbeat; at most 15 | 15 |
| `longPollSeconds` | the longest `wait` of a long poll; at most 30 | 30 |
| `logDays` | how long the event log is kept | 30 |

A client that does not find `1` in `versions` stops. A client that finds no `events.stream` uses long polling only.

### 2.2 The project (2)

`snapshot` is the version and digest the hub holds, or `null`. `acked` is the highest seq acknowledged by the
asking client id, or `null`.

## 3. The event stream (3)

- Headers: `Content-Type: text/event-stream`, `Cache-Control: no-cache`, `X-Accel-Buffering: no` (a proxy such as
  nginx buffers the stream otherwise).
- The stream starts with `retry: 5000` and a blank line.
- Each event is three fields and a blank line:

  ```text
  id: 42
  event: task
  data: {"v":1,"id":"01J...","seq":42,"kind":"task","ts":"2026-12-05T09:12:00.000Z","data":{...}}

  ```

  `data` is the `Envelope` as one line of JSON; `id` is its `seq`; `event` its `kind`.
- An envelope, either way, may carry `trace: { rid, corr, starts }` (`Trace`, each field optional): the request that
  produced it, the flow it belongs to, and, on a `needs` answer only, the flow it starts. A side that keeps no ids
  leaves it out; one that knows none ignores it.
- A comment line `: hb` and a blank line is sent every `heartbeatSeconds`, so idle proxies keep the connection.
- **Where it starts.** `Last-Event-ID` wins over `after`. With either, the stream sends every event with a seq
  above it, then live events. With neither, the hub first sends its current state (each open task once, as a
  `task` event) and then live events.
- **Expired cursor.** When the cursor is older than the oldest event the hub keeps (or newer than any seq it
  gave), the hub answers `410 { error: { code: "cursor_expired", message, oldest } }`, where `oldest` is the oldest
  seq it keeps or `null`. The client then starts again from the current state.
- Events are sent in seq order. Seqs increase per project; they may have gaps.

## 4. Falling back to long polling

The client closes the stream and uses long polling (4) for the rest of that connection when the stream yields no
byte, event or comment, within twice `heartbeatSeconds` of opening or of the last byte. It tries the stream again
on a connection opened 30 minutes or more later. A client set to `stream = "poll"` never tries the stream.

## 5. Long polling (4)

- `wait` is 0 to `longPollSeconds`; a larger value is treated as `longPollSeconds`. Without `wait`, 0.
- The hub answers as soon as an event after `after` exists, else when `wait` ends, with an empty list. The client
  asks again at once.
- `events` are envelopes in seq order (a hub may cap a page; the client asks again from `cursor`). `cursor` is the
  seq of the last event in the page; with no event, it is `after`, or the hub's latest seq when `after` was not
  given.
- Without `after`, the first page is the current state, as for the stream.
- A drain (deliver what waits, then stop) asks with `wait=0` until a page comes back empty.
- The same `410` as the stream for an expired cursor.

## 6. Acknowledgements (5)

The client acknowledges after it has stored an event, at most once a second, with the highest seq stored. The hub
keeps the highest acknowledged seq per project and client id: a lower seq is accepted (`204`) and changes nothing.
A seq the hub never gave is `422`. Acknowledgements are informational; a hub may show them, and it must not drop
events because of them before `logDays`.

## 7. The snapshot (6, 7)

- **Whole (6).** The body is the `Snapshot` as JSON, gzip-compressed. The hub recomputes the digest with
  `snapshotDigest` (sha256 of the canonical JSON of everything but `digest` and `meta`) and refuses a snapshot whose
  digest differs from `Pal-Digest` or from its own `digest` field with `422 { error: { code: "digest_mismatch" } }`.
  When the hub already holds that digest it answers `200 { version, digest, unchanged: true }` and keeps its
  version; else it stores it under a higher version and answers `201`. A `schema` other than `pal-hub-snapshot/1`
  is `422`. Larger than `snapshotBytes` once uncompressed is `413`.
- **Delta (7).** The body is a `SnapshotDelta`: `base` (the digest the hub must hold), `digest` (the digest after
  applying), `upserts`, `deletes` and `meta`. The hub applies it with `applyDelta` to the items it holds (`itemsOf`
  of its snapshot):
  - The hub holds no snapshot, or not `base`: `409 { error: { code: "base_mismatch", current } }`, with `current`
    the digest it holds or `null`.
  - After applying, the digest is not `digest`: `409 { error: { code: "digest_mismatch" } }`.
  - In both cases the hub stores nothing, and the client sends the whole snapshot (6) at once.
  - More than `deltaItems` upserts and deletes: `413`. A malformed delta: `422`.
  - Applied: `201 { version, digest }` with a higher version; a delta that changes nothing: `200 { version, digest,
    unchanged: true }`.
- Every answer of 6 and 7 may carry `url`: the hub's page for that version.
- The hub stores and hashes every field it receives, including one it does not know: the digest is over the
  snapshot as sent. A hub that drops an unknown field before hashing answers `digest_mismatch` to a valid snapshot.

### 7.1 Notes

A note sits where it is pinned: in the `notes` of the intent it is pinned to (that intent's `storyLevel` says
whether it is a story, a feature or a decision), or in the snapshot's own `notes` when it is pinned to no intent.
Two optional fields, each left out when it has no value:

- `written: "pal"`: the note is written in a PAL file. In an intent's `notes` it is written in that intent's own
  block: a note on the story, the feature or the decision itself. Left out: the note is written beside code.
- `domains`: the glossary's domains (`glossary.domains[].name`, in that order) whose `categories` list one of the
  note's `categories`. A note's own; it inherits nothing from its intent.

A note's key, for a hub that names one note: take the note's `tags`, `categories`, `entities` and `words`, and
`written` when the note has it (never `place`, `domains` or any other field); write them as canonical JSON (object
keys sorted, arrays in order, no white space, strings as JavaScript's `JSON.stringify` writes them: other than `"`, `\`
and control characters, nothing escaped, non-ASCII as itself); take the sha256 of that text (UTF-8) in hex and keep
its first 16 characters. The key is `note:<16 hex>` for a note in the snapshot's own `notes` and
`note:<16 hex>@<slug>` for a note in the `notes` of intent `<slug>`. When two notes of one list (one intent's
`notes`, or the snapshot's own) get the same key, the second gets `#2` added, the third `#3`, in the list's order.
For example:

```text
{"categories":["payments"],"entities":[],"tags":["doubt"],"words":"Guest checkout is not decided.","written":"pal"}
sha256 begins 1f84554783845526: in the snapshot's own notes  note:1f84554783845526
                                in the notes of buy_what_i_need  note:1f84554783845526@buy_what_i_need
```

A note has no name: reworded, or moved to another intent, it is another note with another key; one that only moved
and is still pinned where it was, or whose category another domain now lists, keeps its key. The key of a note
pinned to none is also its item key in `itemsOf`; items a hub received from an older `pal-cli` may be keyed
otherwise, so a hub computes a note's key by this rule. In `@pal-lang/sdk/hub`: `noteKey(note, slug or null)`, and
`notesOf(snapshot)`, which lists every note with its key, its intent and that intent's level (each intent's notes
in the snapshot's order, then the snapshot's own).

## 8. Ground events (8)

The body is one `Envelope` with `v: 1`, a ULID `id`, `seq: null`, a `kind` from `kinds.up`, `ts` and `data`. The
hub assigns a seq and answers `201 { seq, state }`; `state` is the hub's state of what the event is about, or
`null`. A kind the hub does not take, or a malformed envelope, is `422`; larger than `eventBytes` is `413`.

### 8.1 Tasks

A task (`pal-hub-task/1`, `Task` in `@pal-lang/sdk/hub`) comes down as a `task` event with `data: { task }`, the task as it
is now. The hub sends a new `task` event on every change to it: the author's answers, a withdrawal, a confirmation,
and the ground's own answers once recorded (so the ground hears that its answer arrived). On a fresh start (no
cursor) the hub sends each open task once. An attached intent may carry the level the hub showed it at
(`attached[].level`: `story`, `feature` or `decision`, the `storyLevel` of the snapshot in `basedOn`).

A hub that lists `trace` makes a correlation id where a task is written and puts it in `trace.corr` of every `task`
envelope for that task, a resent copy and an echo of a ground answer included, for the task's whole life. A ground
answer carries the task's `trace.corr`; a `needs` answer also carries `trace.starts`, which the hub uses as the
correlation id of the further task it writes for it.

A ground answer is a `task.event` with `data: { task, who, event }`: `task` is the task's
id, `who` the person's name as git's `user.name` gives it on the ground, or `ground agent` without one (never an e-mail address), `event` a `TaskEvent`: `type` one of `received`, `accept`, `reject`,
`amend`, `ask`, `start`, `needs`, `done`, with its text fields (`done` also carries the synced snapshot's version and
digest). The hub checks the move against the task's state with the moves
table `TASK_MOVES` of `@pal-lang/sdk/hub` (`allowedTaskEvents(state)` names those allowed):

- the move is allowed: `201 { seq, state }` with the task's new state, and a `task` event carrying the new copy;
- the move is not allowed from the task's state: `409 { error: { code: "move_refused", state, allowed } }`, with the
  task's state and the events allowed from it; the plugin reports it as `conflict`, and `pal-cli` keeps the answer
  in `.pal/hub/failed/`;
- no such task: `422 { error: { code: "unknown_task" } }`; a body without `task`, `who` or `event.type`: `422`.

## 9. Idempotency

- `Idempotency-Key` is a ULID per sync attempt for a delta (7), reused by the retries of that attempt, and the
  event's own `id` for a ground event (8). A whole snapshot (6) is idempotent by its digest.
- A hub keeps keys for at least 24 hours. The same key with the same body returns the first answer (for 8:
  `200 { seq, state, duplicate: true }` with the first seq, so the event is stored once). The same key with another
  body is `422 { error: { code: "idempotency_key_reused" } }`. While the first request with a key is still being
  handled, `409 { error: { code: "in_progress" } }`; the client retries it.
- The comparison is over the body. `Pal-Request-Id` and `Pal-Correlation-Id` differ between a request and its retry
  and are not part of it; an envelope's `trace` is part of the body, and a resent event carries the same one.

## 10. Errors

Every error body is `{ error: { code, message } }`, with more fields where a section says so.

| Status | Meaning | The plugin's `HubError` kind |
| --- | --- | --- |
| `401` | no token, or a token unknown or revoked | `unauthorised` |
| `403` | the token of another project | `forbidden` |
| `404` | unknown project (`unknown_project`), or an unknown call | `unknown project`, or `refused` |
| `409` | `base_mismatch`, `digest_mismatch` (sections 7), `move_refused` (section 8.1), `in_progress` (section 9), or another conflict | handled, or `conflict` |
| `410` | `cursor_expired` (section 3) | the connection closes as `cursor expired` |
| `413` | too large | `too large` |
| `422` | an invalid body, a schema or kind the hub does not take, `unknown_task` (section 8.1), a reused key | `invalid` |
| `429`, `500`, `502`, `503`, `504` | busy or failing; `Retry-After` in seconds or as a date | retried, then `unreachable` |

The client retries `429` and these `5xx` answers up to three times, waiting `Retry-After` or a random time between
half and the whole of 1 s, 2 s, then 4 s. Every write can be repeated safely because of its key or its digest. A
request times out after the configured `timeout_ms` (default 10 s); a long poll after its `wait` plus `timeout_ms`.
While the event connection is open, a failed request, `429` or `5xx` ends the connection as lost (with
`Retry-After` when given) and `pal-cli` decides when to open again.

## 11. Versions and unknown things

- `/v1` is the major version. New kinds and new optional fields are added under `/v1` only (the envelope's `trace`
  is one); a change that breaks a client goes to `/v2`.
- Both sides ignore kinds and fields they do not know. The client hands an unknown event kind over unchanged;
  `pal-cli` ignores and counts it. Ignoring a field in a snapshot means storing and hashing it as sent (section 7).
- **Reserved:** the kinds `query` (a question with a deadline from the hub, `data: { question, deadline, about }`)
  and `query.reply`, and the call `POST /v1/projects/{p}/replies/{id}`. They are not built: a hub may list
  them under `kinds.reserved`, and answers the call with `404`.

## 12. Checking a hub

```js
// hub.conformance.test.js, run with node --test
import { runHubConformance } from "@pal-lang/hub-http/testing";

runHubConformance("https://hub.example.test", process.env.HUB_TOKEN, "conformance", {
  otherToken: process.env.HUB_OTHER_TOKEN,     // a token of another project: checks 403
  otherProject: "conformance-other",
  publish: (kind, data) => appendEventForTests("conformance", kind, data),  // resolves to the new seq
  expire: () => dropOldEventsForTests("conformance"),                       // resolves to an expired cursor
  putTask: (task, raisedBy) => putTaskForTests("conformance", task, raisedBy), // resolves to the new seq
  moveTask: (id, to, text) => moveTaskForTests("conformance", id, to, text), // resolves to the new seq
});
```

Parts: `hello` (calls 1 and 2, `401`, `403`, `404`), `snapshot` (a first whole snapshot, the same again unchanged,
a delta, a delta on a stale base, a digest mismatch, an oversized and an invalid body, an idempotent repeat, a
reused key, a whole snapshot and a delta with fields the hub does not know), `events` (the stream and its heartbeat, resuming with `Last-Event-ID`, long polling on an event and on
time-out, acknowledgements only moving forward, `410` for an expired cursor), `tasks` (each open task once on a
fresh start, a ground answer moving a task and its echo, `409 move_refused`, a ground event posted twice stored once,
a ground event with a field the hub does not know stored, `422 unknown_task`, the author's answer and a withdrawal
arriving as `task` events), `trace` (skipped unless `hello` lists the feature: every answer names its request, a
well-formed `Pal-Request-Id` adopted and a malformed one not echoed, one `trace.corr` on every copy of a task and on
the echo of an answer, a further task taking a `needs` event's `trace.starts`; `putTask(task, raisedBy)` writes that
further task for the event with id `raisedBy`). The `tasks` part needs
`putTask: (task) => ...` (creates or replaces a task on the hub, resolves to the new seq) and
`moveTask: (id, to, text) => ...` (the author's move, resolves to the new seq); `sampleTask(overrides)` from
`@pal-lang/hub-http/testing` gives a valid task. What needs `publish`, `expire`, `otherToken`, `putTask` or
`moveTask` is skipped without them. Use a project kept for tests: the
`snapshot` part replaces its snapshot.
