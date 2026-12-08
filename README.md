# @pal-lang/hub-http

The PAL hub plugin over HTTPS. A hub is an outside service that keeps a project's decisions (its stories, features
and the intents that serve them) and talks back to the project. `pal-cli` has no network code of its own: it builds
the snapshot, keeps every file and decides when to sync and when to reconnect. This plugin carries that over the
wire:

- to the hub: the snapshot (the whole of it gzip-compressed, or only what changed) and the project's own events;
- from the hub: its events, read from a server-sent event stream, or by long polling when the stream is buffered on
  the way.

It uses Node's global `fetch` and `node:zlib` only, contacts nothing until `pal-cli hub` asks it to, and writes no
file. The protocol a hub must speak is [docs/protocol.md](docs/protocol.md).

## Settings

In `pal-hub.toml` (committed):

```toml
schema = 1
use = "http"
url = "https://hub.example.test"
project = "acme"

[options]
timeout_ms = 10000   # how long one request may take; default 10000
stream = "auto"      # "auto" (default): the event stream, long polling as the fallback; "poll": long polling only
```

The token goes in `.pal/hub.toml` (never committed) or in `PAL_HUB_TOKEN`. It is sent only in the `Authorization`
header. The project approves the hub's address once, with `pal-cli plugin trust`.

Every request also carries `Pal-Request-Id` (new per request) and `Pal-Correlation-Id` (the flow on the ground it
belongs to): random labels that name no person and no file, so a hub's own log joins the project's local log by one
id. The plugin tells `pal-cli` what each request did (its status, retry, the hub's request id); `pal-cli` writes
that to `.pal/hub/log/` on the machine. A hub that keeps the ids lists the feature `trace` (protocol section 1).

## Behind a company proxy

Run `pal-cli` with `NODE_USE_ENV_PROXY=1`. Node 24 then makes `fetch` honour `HTTPS_PROXY`, `HTTP_PROXY` and
`NO_PROXY`. If the proxy buffers the event stream, the plugin notices that no heartbeat arrives and switches to
long polling on its own; `stream = "poll"` skips the stream from the start.

## Checking a hub: the conformance kit

`@pal-lang/hub-http/testing` exports `runHubConformance(baseUrl, token, project, options)`. It registers
`node:test` tests that drive any hub through the protocol with plain requests, so a hub's own repository can run
the same checks this plugin is built against:

```js
import { runHubConformance } from "@pal-lang/hub-http/testing";

runHubConformance("https://hub.example.test", process.env.HUB_TOKEN, "conformance", {
  parts: ["hello", "snapshot", "events"],
  otherToken: process.env.HUB_OTHER_TOKEN,
  publish: (kind, data) => appendEventForTests(kind, data),   // resolves to the event's seq
  expire: () => dropOldEventsForTests(),                      // resolves to an expired cursor
});
```

Without `publish`, `expire` or `otherToken`, the checks that need them are skipped; the `trace` part is skipped
unless the hub lists the feature `trace`. Point it at a project kept for tests: the `snapshot` part replaces that
project's snapshot.

The plugin's own tests run the kit against `test/fake-hub.js`, an in-memory hub on `127.0.0.1`. It also runs as a
script for trying the plugin by hand:

```sh
node test/fake-hub.js --port 4400 --project acme --token t0k   # add --trace for a hub that keeps the ids
```

## Licence

Apache-2.0
