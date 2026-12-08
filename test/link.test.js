// The plugin's link against the fake hub: check, sync, send, open (live, poll, drain), errors and closing.
import { test, after, before } from "node:test";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { fileURLToPath } from "node:url";
import { deltaOf, isHubError, itemDigests, itemsOf, ulid } from "@pal-lang/sdk/hub";
import plugin, { VERSION } from "../index.js";
import { sampleSnapshot, sampleTask } from "../testing.js";
import { startFakeHub } from "./fake-hub.js";

const HEARTBEAT_MS = 200;
const host = { cliVersion: "9.9.9", clientId: ulid(), now: () => new Date() };
/** @type {Awaited<ReturnType<typeof startFakeHub>>} */
let hub;

before(async () => {
  hub = await startFakeHub({
    heartbeatMs: HEARTBEAT_MS,
    longPollSeconds: 2,
    projects: [
      { name: "acme", title: "Acme", token: "t0k" },
      { name: "beta", token: "t1k" },
      { name: "gamma", token: "t2k" },
      { name: "delta", token: "t3k" },
    ],
  });
});
after(() => hub.close());

const settings = (/** @type {Record<string, unknown>} */ over = {}) => ({ url: hub.url, project: "acme", token: "t0k", options: {}, ...over });
const linkOf = (over = {}, ownHost = host) => plugin.link(/** @type {any} */ (settings(over)), ownHost);
const sleep = (/** @type {number} */ ms) => new Promise((resolve) => setTimeout(resolve, ms));
const within = (/** @type {Promise<any>} */ promise, /** @type {number} */ ms, /** @type {string} */ what) => Promise.race([
  promise,
  new Promise((_, reject) => { const timer = setTimeout(() => reject(new Error(`${what}: nothing within ${ms} ms`)), ms); timer.unref(); }),
]);
/** Waits until `check` holds. */
async function until(/** @type {() => boolean} */ check, /** @type {number} */ ms, /** @type {string} */ what) {
  const end = Date.now() + ms;
  while (!check()) {
    if (Date.now() > end) throw new Error(`${what}: not within ${ms} ms`);
    await sleep(20);
  }
}
const requestsSince = (/** @type {number} */ mark) => hub.requests.slice(mark);
async function rejectsWith(/** @type {Promise<unknown>} */ promise, /** @type {string} */ kind) {
  try {
    await promise;
  } catch (error) {
    assert.ok(isHubError(error), `a HubError, got ${error}`);
    assert.equal(error.kind, kind, error.message);
    assert.ok(typeof error.fix === "string" && error.fix.length > 10 && error.fix.endsWith("."), `a fix sentence: ${error.fix}`);
    return error;
  }
  assert.fail(`expected a HubError ${kind}`);
}

test("describe and link contact nothing; describe names the address and what is sent", () => {
  const mark = hub.requests.length;
  const target = plugin.describe(/** @type {any} */ (settings()));
  assert.equal(target.address, hub.url);
  assert.ok(target.sends.length >= 1 && target.sends.every((one) => typeof one === "string" && one.endsWith(".")));
  linkOf();
  assert.equal(hub.requests.length, mark);
  assert.equal(plugin.id, "http");
  assert.match(plugin.topic ?? "", /NODE_USE_ENV_PROXY=1/);
});

test("link refuses options it cannot read", () => {
  assert.throws(() => linkOf({ options: { stream: "sometimes" } }), (error) => isHubError(error) && error.kind === "invalid");
  assert.throws(() => linkOf({ options: { timeout_ms: -1 } }), (error) => isHubError(error) && error.kind === "invalid");
});

test("the fake hub's default heartbeat is 15 s by configuration", async () => {
  const plain = await startFakeHub();
  try {
    const info = await plugin.link(/** @type {any} */ ({ url: plain.url, project: "acme", token: "t0k", options: {} }), host).check();
    assert.equal(info.capabilities.limits.heartbeatSeconds, 15);
    assert.equal(info.capabilities.limits.longPollSeconds, 30);
  } finally {
    await plain.close();
  }
});

test("check: the project, its snapshot, the acknowledged seq and the capabilities; headers carry token and client", async () => {
  const mark = hub.requests.length;
  const info = await linkOf().check();
  assert.deepEqual(info.project, { name: "acme", title: "Acme" });
  assert.equal(info.acked, null);
  assert.deepEqual(info.capabilities.versions, [1]);
  assert.ok(info.capabilities.features.includes("events.stream"));
  assert.ok(info.capabilities.reserved.includes("query"));
  assert.equal(info.capabilities.limits.heartbeatSeconds, HEARTBEAT_MS / 1000);
  const sent = requestsSince(mark);
  assert.deepEqual(sent.map((one) => `${one.method} ${one.path}`), ["GET /v1/hello", "GET /v1/projects/acme"]);
  for (const one of sent) {
    assert.equal(one.headers.authorization, "Bearer t0k");
    assert.equal(one.headers["pal-client"], `pal-cli/9.9.9 @pal-lang/hub-http/${VERSION}`);
    assert.equal(one.headers["pal-client-id"], host.clientId);
  }
});

test("check maps 401, 403, 404 and an unreachable address to HubErrors with a fix", async () => {
  const bad = await rejectsWith(linkOf({ token: "nope" }).check(), "unauthorised");
  assert.match(bad.fix, /PAL_HUB_TOKEN/);
  await rejectsWith(linkOf({ token: null }).check(), "unauthorised");
  await rejectsWith(linkOf({ token: "t1k" }).check(), "forbidden");
  await rejectsWith(linkOf({ project: "nobody" }).check(), "unknown project");
  const closedPort = await startFakeHub();
  const url = closedPort.url;
  await closedPort.close();
  const down = await rejectsWith(plugin.link(/** @type {any} */ ({ url, project: "acme", token: "t0k", options: {} }), host).check(), "unreachable");
  assert.match(down.fix, /NODE_USE_ENV_PROXY=1/);
});

test("a request that breaks off after the hub answered this link says so: answered, then broke off; no proxy advice", async () => {
  const link = linkOf();
  await link.check();
  hub.fail({ reset: true, method: "GET", path: "/v1/projects/acme" });
  const broke = await rejectsWith(link.check(), "unreachable");
  assert.match(broke.message, /^The hub at http:\/\/127\.0\.0\.1:\d+ answered earlier \(last at (\d{4}-\d\d-\d\d )?\d\d:\d\d:\d\d\), then GET \/v1\/projects\/acme broke off: .+\.$/);
  assert.doesNotMatch(`${broke.message} ${broke.fix}`, /could not be reached|proxy/);
  // A link the hub never answered: unreachable, with the address and network advice as before.
  hub.fail({ reset: true, method: "GET", path: "/v1/hello" });
  const fresh = await rejectsWith(linkOf().check(), "unreachable");
  assert.match(fresh.message, /could not be reached/);
});

test("check retries 503 with Retry-After, then succeeds", async () => {
  hub.fail({ status: 503, retryAfter: 0, path: "/v1/hello", count: 2 });
  const mark = hub.requests.length;
  const info = await linkOf().check();
  assert.equal(info.project.name, "acme");
  assert.equal(requestsSince(mark).filter((one) => one.path === "/v1/hello").length, 3);
});

test("a 429 that lasts becomes unreachable with retryAfterMs", async () => {
  hub.fail({ status: 429, retryAfter: 0, path: "/v1/hello", count: 4 });
  const error = await rejectsWith(linkOf().check(), "unreachable");
  assert.equal(error.retryAfterMs, 0);
});

test("a redirect to another host is not followed", async () => {
  hub.redirect("/v1/projects/gamma", "http://localhost:1/v1/projects/gamma");
  const mark = hub.requests.length;
  await rejectsWith(linkOf({ project: "gamma", token: "t2k" }).check(), "refused");
  assert.equal(requestsSince(mark).length, 2, "hello and the redirected call only");
});

test("sync: whole, the same again, a delta, and a stale delta falling back to the whole", async () => {
  const link = linkOf({ project: "beta", token: "t1k" });
  const a = sampleSnapshot("beta", { count: 2, extra: "a" });
  const b = sampleSnapshot("beta", { count: 3, extra: "a" });
  const c = sampleSnapshot("beta", { count: 1, extra: "c" });
  const baseOf = (one) => ({ digest: one.digest, items: itemDigests(itemsOf(one)) });

  const first = await link.sync({ snapshot: a, delta: null });
  assert.deepEqual(first, { version: 1, digest: a.digest, unchanged: false, sent: "whole", url: null });
  const same = await link.sync({ snapshot: a, delta: null });
  assert.deepEqual(same, { version: 1, digest: a.digest, unchanged: true, sent: "nothing", url: null });

  let mark = hub.requests.length;
  const viaDelta = await link.sync({ snapshot: b, delta: deltaOf(baseOf(a), b) });
  assert.deepEqual(viaDelta, { version: 2, digest: b.digest, unchanged: false, sent: "delta", url: null });
  const deltaRequest = requestsSince(mark)[0];
  assert.equal(deltaRequest.path, "/v1/projects/beta/snapshot/delta");
  assert.match(String(deltaRequest.headers["idempotency-key"]), /^[0-9A-HJKMNP-TV-Z]{26}$/);

  mark = hub.requests.length;
  const stale = await link.sync({ snapshot: c, delta: deltaOf(baseOf(a), c) });
  assert.deepEqual(stale, { version: 3, digest: c.digest, unchanged: false, sent: "whole", url: null });
  const sent = requestsSince(mark);
  assert.deepEqual(sent.map((one) => `${one.method} ${one.path}`), ["POST /v1/projects/beta/snapshot/delta", "PUT /v1/projects/beta/snapshot"]);
  assert.equal(sent[1].headers["content-encoding"], "gzip");
  assert.equal(sent[1].headers["pal-digest"], c.digest);
  assert.deepEqual(hub.snapshot("beta"), { version: 3, digest: c.digest });
});

test("sync retries a 503 with the same Idempotency-Key, and a 413 is too large", async () => {
  const link = linkOf({ project: "beta", token: "t1k" });
  const held = hub.snapshot("beta");
  const now = sampleSnapshot("beta", { count: 4, extra: "c" });
  const before = sampleSnapshot("beta", { count: 1, extra: "c" });
  assert.equal(held.digest, before.digest);
  hub.fail({ status: 503, retryAfter: 0, path: "/v1/projects/beta/snapshot/delta" });
  const mark = hub.requests.length;
  const result = await link.sync({ snapshot: now, delta: deltaOf({ digest: before.digest, items: itemDigests(itemsOf(before)) }, now) });
  assert.equal(result.sent, "delta");
  const keys = requestsSince(mark).map((one) => one.headers["idempotency-key"]);
  assert.equal(keys.length, 2);
  assert.equal(keys[0], keys[1], "a retry of one attempt keeps its key");

  const small = await startFakeHub({ limits: { snapshotBytes: 2000 } });
  try {
    const big = sampleSnapshot("acme", { count: 1, extra: "x".repeat(5000) });
    await rejectsWith(plugin.link(/** @type {any} */ ({ url: small.url, project: "acme", token: "t0k", options: {} }), host).sync({ snapshot: big, delta: null }), "too large");
  } finally {
    await small.close();
  }
});

test("send: a ground event, then the same again is a duplicate stored once, each answered with the task's state", async () => {
  const link = linkOf({ project: "beta", token: "t1k" });
  const task = sampleTask({ id: `send-${ulid()}` });
  hub.putTask("beta", task);
  const event = { v: 1, id: ulid(), seq: null, kind: "task.event", ts: new Date().toISOString(), data: { task: task.id, who: "ground agent", event: { type: "received" } } };
  assert.deepEqual(await link.send(event), { duplicate: false, state: "received" });
  assert.deepEqual(await link.send(event), { duplicate: true, state: "received" });
  assert.equal(hub.received("beta").filter((one) => one.id === event.id).length, 1);
  await rejectsWith(link.send({ ...event, data: { ...event.data, who: "another" } }), "invalid");
});

test("send: a move the task's state does not allow is a conflict naming the state and the allowed moves", async () => {
  const link = linkOf({ project: "beta", token: "t1k" });
  const task = sampleTask({ id: `refuse-${ulid()}` });
  hub.putTask("beta", task);
  const event = { v: 1, id: ulid(), seq: null, kind: "task.event", ts: new Date().toISOString(), data: { task: task.id, who: "ground agent", event: { type: "start" } } };
  const error = await link.send(event).then(() => null, (thrown) => thrown);
  assert.equal(error?.kind, "conflict");
  assert.match(error.message, /409, move_refused/);
  assert.match(error.message, /is sent: start is not a move from there; allowed: received/);
  assert.equal(hub.task("beta", task.id).state, "sent", "nothing changed on the hub");
});

test("open live: events arrive in seq order, one at a time, and are acknowledged only after onEvent resolved", async () => {
  const link = linkOf();
  /** @type {number[]} */
  const got = [];
  let busy = false;
  let resolvedMax = 0;
  let ackAboveResolved = false;
  const watch = setInterval(() => {
    const acked = hub.acked("acme", host.clientId);
    if (acked !== null && acked > resolvedMax) ackAboveResolved = true;
  }, 5);
  const connection = link.open({ after: null, mode: "live" }, async (event) => {
    assert.equal(busy, false, "one event at a time");
    busy = true;
    await sleep(event.data.n === 2 ? 300 : 10);
    got.push(event.seq);
    busy = false;
    resolvedMax = event.seq;
  });
  await until(() => hub.streams("acme") === 1, 2000, "the stream opened");
  const seqs = [1, 2, 3].map((n) => hub.publish("acme", "task", { n }).seq);
  await until(() => got.length === 3, 3000, "three events");
  assert.deepEqual(got, seqs);
  await until(() => hub.acked("acme", host.clientId) === seqs[2], 3000, "the acknowledgement");
  clearInterval(watch);
  assert.equal(ackAboveResolved, false, "no acknowledgement ran ahead of onEvent");
  connection.close();
  connection.close();
  assert.deepEqual(await within(connection.closed, 3000, "closed"), { kind: "closed" });
  await until(() => hub.streams("acme") === 0, 2000, "the stream is released");
});

test("open: acknowledgements are batched at most one second apart", async () => {
  const link = linkOf();
  const start = hub.publish("acme", "task", { n: 0 }).seq;
  const mark = hub.requests.length;
  const connection = link.open({ after: start, mode: "live" }, async () => {});
  await until(() => hub.streams("acme") === 1, 2000, "the stream opened");
  for (let n = 0; n < 5; n++) {
    hub.publish("acme", "task", { n });
    await sleep(100);
  }
  await sleep(1200);
  connection.close();
  await connection.closed;
  const acks = requestsSince(mark).filter((one) => one.path === "/v1/projects/acme/acks");
  assert.ok(acks.length >= 1 && acks.length <= 2, `${acks.length} acknowledgements for 5 events in 0.5 s`);
  assert.equal(acks[acks.length - 1].body.seq, start + 5, "the highest seq handed over");
});

test("open: the stream resumes with Last-Event-ID and after; a broken stream closes as lost; the next open resumes", async () => {
  const link = linkOf();
  const first = hub.publish("acme", "task", { n: "a" }).seq;
  const mark = hub.requests.length;
  /** @type {number[]} */
  const got = [];
  const connection = link.open({ after: first - 1, mode: "live" }, async (event) => { got.push(event.seq); });
  await until(() => got.length === 1, 2000, "the waiting event");
  const streamRequest = requestsSince(mark).find((one) => one.path === "/v1/projects/acme/events");
  assert.equal(streamRequest.headers["last-event-id"], String(first - 1));
  assert.equal(streamRequest.search, `?after=${first - 1}`);
  await hub.stop();
  const reason = await within(connection.closed, 5000, "lost");
  assert.equal(reason.kind, "lost");
  assert.equal(typeof reason.detail, "string");
  await hub.restart();
  const second = hub.publish("acme", "task", { n: "b" }).seq;
  const again = link.open({ after: got[got.length - 1], mode: "live" }, async (event) => { got.push(event.seq); });
  await until(() => got.length === 2, 3000, "the event after reconnecting");
  assert.deepEqual(got, [first, second]);
  again.close();
  await again.closed;
});

test("open: a 503 on the events call closes as lost with retryAfterMs", async () => {
  hub.fail({ status: 503, retryAfter: 7, path: "/v1/projects/acme/events" });
  const connection = linkOf().open({ after: null, mode: "live" }, async () => {});
  const reason = await within(connection.closed, 3000, "lost");
  assert.deepEqual(reason, { kind: "lost", detail: reason.detail, retryAfterMs: 7000 });
});

test("open: a stream that yields no byte falls back to long polling", async () => {
  const link = linkOf();
  const start = hub.publish("acme", "task", { n: "before" }).seq;
  hub.buffer(true);
  const mark = hub.requests.length;
  /** @type {number[]} */
  const got = [];
  const connection = link.open({ after: start, mode: "live" }, async (event) => { got.push(event.seq); });
  await until(() => requestsSince(mark).some((one) => one.path.endsWith("/events") && one.headers.accept === "application/json"), 3000, "a long poll");
  const next = hub.publish("acme", "task", { n: "polled" }).seq;
  await until(() => got.length === 1, 3000, "the event by long poll");
  assert.deepEqual(got, [next]);
  hub.buffer(false);
  // The same link does not try the stream again on an open soon after.
  const mark2 = hub.requests.length;
  connection.close();
  await connection.closed;
  const again = link.open({ after: next, mode: "live" }, async () => {});
  await until(() => requestsSince(mark2).some((one) => one.path.endsWith("/events")), 2000, "a request");
  assert.ok(requestsSince(mark2).filter((one) => one.path.endsWith("/events")).every((one) => one.headers.accept === "application/json"));
  again.close();
  await again.closed;
});

test("open: stream = \"poll\" never tries the stream", async () => {
  const link = linkOf({ options: { stream: "poll" } });
  const start = hub.publish("acme", "task", {}).seq;
  const mark = hub.requests.length;
  /** @type {number[]} */
  const got = [];
  const connection = link.open({ after: start, mode: "live" }, async (event) => { got.push(event.seq); });
  await sleep(100);
  const next = hub.publish("acme", "task", {}).seq;
  await until(() => got.length === 1, 3000, "the polled event");
  assert.deepEqual(got, [next]);
  connection.close();
  await connection.closed;
  const asked = requestsSince(mark).filter((one) => one.path.endsWith("/events"));
  assert.ok(asked.length >= 1 && asked.every((one) => one.headers.accept === "application/json"));
});

test("open: `opened` resolves once the hub answers, by stream or by poll; a hub that is down closes it as lost first", async () => {
  for (const stream of ["auto", "poll"]) {
    const connection = linkOf({ options: { stream } }).open({ after: null, mode: "live" }, async () => {});
    await within(connection.opened, 3000, `opened (${stream})`);
    connection.close();
    await connection.closed;
  }
  const closedPort = await startFakeHub();
  const url = closedPort.url;
  await closedPort.close();
  const down = plugin.link(/** @type {any} */ ({ url, project: "acme", token: "t0k", options: {} }), host).open({ after: null, mode: "live" }, async () => {});
  let opened = false;
  void down.opened.then(() => { opened = true; });
  const reason = await within(down.closed, 3000, "closed");
  await sleep(50);
  assert.equal(reason.kind, "lost");
  assert.equal(opened, false);
});

test("open drain: delivers what waits, acknowledges it, then closes", async () => {
  const link = linkOf({ project: "delta", token: "t3k" });
  const seqs = [1, 2, 3].map((n) => hub.publish("delta", "task", { n }).seq);
  /** @type {number[]} */
  const got = [];
  const mark = hub.requests.length;
  const connection = link.open({ after: 0, mode: "drain" }, async (event) => { got.push(event.seq); });
  assert.deepEqual(await within(connection.closed, 3000, "drain"), { kind: "closed" });
  assert.deepEqual(got, seqs);
  assert.ok(requestsSince(mark).filter((one) => one.path.endsWith("/events")).every((one) => one.search.includes("wait=0")));
  assert.equal(hub.acked("delta", host.clientId), seqs[2], "the last acknowledgement is sent before closed settles");
});

test("open: a cursor older than the hub keeps closes as cursor expired, stream and drain", async () => {
  const link = linkOf({ project: "gamma", token: "t2k" });
  const a = hub.publish("gamma", "task", {}).seq;
  hub.publish("gamma", "task", {});
  const oldest = hub.trim("gamma", a + 0);
  for (const mode of ["live", "drain"]) {
    const connection = link.open({ after: a - 1, mode }, async () => {});
    assert.deepEqual(await within(connection.closed, 3000, mode), { kind: "cursor expired", oldest });
  }
});

test("open: a bad token or a forbidden project closes as refused with the HubError", async () => {
  for (const [over, kind] of [[{ token: "nope" }, "unauthorised"], [{ token: "t1k" }, "forbidden"], [{ project: "nobody" }, "unknown project"]]) {
    const connection = linkOf(over).open({ after: null, mode: "live" }, async () => {});
    const reason = await within(connection.closed, 3000, kind);
    assert.equal(reason.kind, "refused");
    assert.equal(reason.error.kind, kind);
    assert.ok(reason.error.fix.length > 0);
  }
});

test("open: a failing onEvent closes as lost and the event is not acknowledged", async () => {
  const link = linkOf({ project: "delta", token: "t3k" });
  const before = hub.acked("delta", host.clientId);
  const seq = hub.publish("delta", "task", { n: "fails" }).seq;
  const connection = link.open({ after: seq - 1, mode: "live" }, async () => { throw new Error("disk full"); });
  const reason = await within(connection.closed, 3000, "lost");
  assert.equal(reason.kind, "lost");
  assert.match(reason.detail, /disk full/);
  assert.equal(hub.acked("delta", host.clientId), before);
});

test("open: unknown kinds and fields are handed over as they come", async () => {
  const link = linkOf({ project: "delta", token: "t3k" });
  const seq = hub.publish("delta", "future.kind", { extra: [1, 2] }).seq;
  /** @type {any[]} */
  const got = [];
  const connection = link.open({ after: seq - 1, mode: "drain" }, async (event) => { got.push(event); });
  await connection.closed;
  assert.equal(got.length, 1);
  assert.equal(got[0].kind, "future.kind");
  assert.deepEqual(got[0].data, { extra: [1, 2] });
});

test("close() leaves no socket or timer: a process that opened and closed exits by itself", async () => {
  const child = fileURLToPath(new URL("./fixtures/open-and-close.js", import.meta.url));
  hub.publish("acme", "task", { n: "child" });
  const task = sampleTask({ id: `child-${ulid()}` });
  hub.putTask("acme", task);
  const run = spawn(process.execPath, [child, hub.url, "acme", "t0k", task.id], { stdio: ["ignore", "pipe", "pipe"] });
  let out = "";
  run.stdout.on("data", (chunk) => { out += chunk; });
  run.stderr.on("data", (chunk) => { out += chunk; });
  const code = await within(new Promise((resolve) => run.on("exit", resolve)), 8000, "the child to exit").catch((error) => {
    run.kill("SIGKILL");
    throw error;
  });
  assert.equal(code, 0, out);
  assert.match(out, /closed: closed/);
  assert.match(out, /events: [1-9]/);
});

test("open: after a fallback to long polling, the stream is tried again on an open 30 minutes later", async () => {
  let offset = 0;
  const clock = { ...host, now: () => new Date(Date.now() + offset) };
  const link = linkOf({}, clock);
  const start = hub.publish("acme", "task", {}).seq;
  hub.buffer(true);
  let mark = hub.requests.length;
  const first = link.open({ after: start, mode: "live" }, async () => {});
  await until(() => requestsSince(mark).some((one) => one.path.endsWith("/events") && one.headers.accept === "application/json"), 3000, "a long poll");
  first.close();
  await first.closed;
  hub.buffer(false);
  offset = 31 * 60 * 1000;
  mark = hub.requests.length;
  const second = link.open({ after: start, mode: "live" }, async () => {});
  await until(() => hub.streams("acme") >= 1, 3000, "the stream again");
  assert.equal(requestsSince(mark).filter((one) => one.path.endsWith("/events"))[0].headers.accept, "text/event-stream");
  second.close();
  await second.closed;
});

// ---- Request and correlation ids, and the reports to core ------------------------------------------------------------

/** A `HubCall` whose reports are kept. */
function traceCall(corr = ulid()) {
  /** @type {import("@pal-lang/sdk/hub").HubExchange[]} */
  const reports = [];
  return { call: { rid: ulid(), corr, report: (/** @type {any} */ one) => { reports.push(one); } }, reports, corr };
}
const ID = /^[0-9A-Za-z_-]{8,64}$/;

test("ids: with a HubCall every request of every call and the acknowledgement carries a new Pal-Request-Id and the call's Pal-Correlation-Id; each exchange is reported once", async () => {
  const traced = await startFakeHub({ trace: true, heartbeatMs: HEARTBEAT_MS, longPollSeconds: 1 });
  try {
    const link = plugin.link(/** @type {any} */ ({ url: traced.url, project: "acme", token: "t0k", options: {} }), host);
    const { call, reports, corr } = traceCall();
    await link.check(call);
    const a = sampleSnapshot("acme", { count: 2, extra: "ids" });
    await link.sync({ snapshot: a, delta: null }, call);
    const b = sampleSnapshot("acme", { count: 3, extra: "ids" });
    await link.sync({ snapshot: b, delta: deltaOf({ digest: a.digest, items: itemDigests(itemsOf(a)) }, b) }, call);
    traced.putTask("acme", sampleTask({ id: "ids-task" }));
    await link.send({ v: 1, id: ulid(), seq: null, kind: "task.event", ts: new Date().toISOString(), data: { task: "ids-task", who: "t", event: { type: "received" } } }, call);
    // The stream (3), then a drain by long poll (4), each acknowledged (5).
    const live = link.open({ after: null, mode: "live" }, async () => {}, call);
    await within(live.opened, 3000, "the stream opened");
    await until(() => traced.requests.some((one) => one.path.endsWith("/acks")), 4000, "an acknowledgement");
    live.close();
    await live.closed;
    const drain = link.open({ after: 0, mode: "drain" }, async () => {}, call);
    await within(drain.closed, 4000, "the drain");
    const asked = traced.requests.map((one) => `${one.method} ${one.path}${one.headers.accept === "text/event-stream" ? " (stream)" : ""}`);
    for (const one of ["GET /v1/hello", "GET /v1/projects/acme", "PUT /v1/projects/acme/snapshot", "POST /v1/projects/acme/snapshot/delta", "POST /v1/projects/acme/events",
      "GET /v1/projects/acme/events (stream)", "GET /v1/projects/acme/events", "POST /v1/projects/acme/acks"]) assert.ok(asked.includes(one), `${one} in ${asked.join(", ")}`);
    const rids = traced.requests.map((one) => one.headers["pal-request-id"]);
    assert.ok(rids.every((rid) => typeof rid === "string" && ID.test(rid)), "every request has a request id");
    assert.equal(new Set(rids).size, rids.length, "a new request id per request");
    assert.ok(traced.requests.every((one) => one.headers["pal-correlation-id"] === corr), "every request carries the call's correlation id");
    // One report per exchange; the stream twice under one id (when the hub answered, when it ended).
    const byRid = new Map();
    for (const one of reports) byRid.set(one.rid, [...(byRid.get(one.rid) ?? []), one]);
    assert.deepEqual([...byRid.keys()].sort(), [...rids].sort(), "every exchange reported, under the id it sent");
    for (const [rid, list] of byRid) {
      const stream = list[0].note === "stream open";
      assert.equal(list.length, stream ? 2 : 1, `${list[0].what}: ${JSON.stringify(list)}`);
      if (stream) assert.equal(list[1].note, "closed");
      assert.equal(list[0].hubRid, rid, "the hub adopted the id");
      assert.ok(list[0].hubAt === null || !Number.isNaN(Date.parse(list[0].hubAt)), list[0].hubAt);
      assert.equal(list[0].attempt, 1);
    }
    const what = reports.map((one) => `${one.what} ${one.outcome}`);
    assert.ok(what.includes("PUT /v1/projects/acme/snapshot 201") && what.includes("POST /v1/projects/acme/events 201") && what.includes("POST /v1/projects/acme/acks 204"), what.join("; "));
    assert.ok(reports.every((one) => typeof one.ms === "number" && !Number.isNaN(Date.parse(one.at))));
    assert.equal(reports.find((one) => one.what.startsWith("PUT"))?.sentBytes !== null, true);
    // Nothing secret: no token, header value or body.
    const text = JSON.stringify(reports);
    for (const secret of ["t0k", "Bearer", "Authorization", "pal-cli/9.9.9", "Customers keep", "received\""]) assert.ok(!text.includes(secret), `no ${secret} in a report`);
  } finally {
    await traced.close();
  }
});

test("ids: a retry is a new exchange with a new id and the same correlation; 429 then 201 and base_mismatch then the whole are reported with attempt and code", async () => {
  const link = linkOf({ project: "delta", token: "t3k" });
  const { call, reports, corr } = traceCall();
  hub.fail({ status: 429, retryAfter: 0, method: "PUT", path: "/v1/projects/delta/snapshot" });
  const mark = hub.requests.length;
  const a = sampleSnapshot("delta", { count: 2, extra: "retry" });
  await link.sync({ snapshot: a, delta: null }, call);
  const puts = requestsSince(mark).filter((one) => one.method === "PUT");
  assert.equal(puts.length, 2);
  assert.notEqual(puts[0].headers["pal-request-id"], puts[1].headers["pal-request-id"], "a new id for the retry");
  assert.ok(puts.every((one) => one.headers["pal-correlation-id"] === corr), "the same correlation");
  assert.deepEqual(reports.map((one) => [one.outcome, one.attempt, one.note]), [["429", 1, "injected"], ["201", 2, null]]);
  assert.equal(reports[0].hubRid, null, "a hub that keeps no ids answers with none");
  // A delta on a base the hub does not hold: 409 base_mismatch, then the whole.
  reports.length = 0;
  const b = sampleSnapshot("delta", { count: 3, extra: "retry" });
  await link.sync({ snapshot: b, delta: deltaOf({ digest: "f".repeat(64), items: itemDigests(itemsOf(a)) }, b) }, call);
  assert.deepEqual(reports.map((one) => [one.what.split(" ")[0], one.outcome, one.note]), [["POST", "409", "base_mismatch"], ["PUT", "201", null]]);
});

test("the fake hub's faults: a status with its own code and message; an answer without Pal-Request-Id, once", async () => {
  const traced = await startFakeHub({ trace: true, heartbeatMs: HEARTBEAT_MS, longPollSeconds: 1 });
  try {
    const link = plugin.link(/** @type {any} */ ({ url: traced.url, project: "acme", token: "t0k", options: {} }), host);
    const { call, reports } = traceCall();
    const task = sampleTask({ id: `fault-${ulid()}` });
    traced.putTask("acme", task);
    traced.fail({ status: 409, code: "move_refused", message: "Not a move from there.", method: "POST", path: "/v1/projects/acme/events" });
    const event = { v: 1, id: ulid(), seq: null, kind: "task.event", ts: new Date().toISOString(), data: { task: task.id, who: "t", event: { type: "received" } } };
    const error = await link.send(event, call).then(() => null, (thrown) => thrown);
    assert.equal(error?.kind, "conflict");
    assert.match(error.message, /409, move_refused/);
    assert.deepEqual(reports.map((one) => [one.outcome, one.note]), [["409", "move_refused"]]);
    assert.equal(traced.task("acme", task.id).state, "sent", "nothing changed on the hub");
    reports.length = 0;
    traced.fail({ noRequestId: true, method: "POST", path: "/v1/projects/acme/events" });
    assert.deepEqual(await link.send(event, call), { duplicate: false, state: "received" });
    assert.deepEqual(await link.send({ ...event, id: ulid(), data: { ...event.data, event: { type: "accept", note: null } } }, call), { duplicate: false, state: "accepted" });
    assert.deepEqual(reports.map((one) => [one.outcome, one.hubRid === null]), [["201", true], ["201", false]], "the header left out once, then back");
  } finally {
    await traced.close();
  }
});

test("ids: a time-out, the event stream ending and the fall back to polling are reported in the transport's words", async () => {
  // A server that never answers: the request times out.
  const silent = (await import("node:http")).createServer(() => {});
  await new Promise((done) => silent.listen(0, "127.0.0.1", () => done(undefined)));
  try {
    const port = /** @type {import("node:net").AddressInfo} */ (silent.address()).port;
    const quiet = plugin.link(/** @type {any} */ ({ url: `http://127.0.0.1:${port}`, project: "acme", token: "t0k", options: { timeout_ms: 150 } }), host);
    const { call, reports } = traceCall();
    await rejectsWith(quiet.check(call), "unreachable");
    assert.deepEqual(reports.map((one) => [one.what, one.outcome, one.receivedBytes]), [["GET /v1/hello", "timeout", null]]);
  } finally {
    silent.closeAllConnections();
    await new Promise((done) => silent.close(() => done(undefined)));
  }
  // The stream: open, then ended by the hub.
  const { call, reports } = traceCall();
  const connection = linkOf().open({ after: null, mode: "live" }, async () => {}, call);
  await within(connection.opened, 3000, "the stream opened");
  hub.dropStreams();
  await within(connection.closed, 3000, "lost");
  const stream = reports.filter((one) => one.note === "stream open");
  assert.equal(stream.length, 1);
  const end = reports.filter((one) => one.rid === stream[0].rid);
  assert.equal(end.length, 2, JSON.stringify(reports));
  assert.match(end[1].note, /the hub ended the event stream|the event stream broke/);
  assert.ok(end[1].receivedBytes > 0 && end[1].ms >= end[0].ms);
  // A buffered stream: the plugin falls back to polling, and says so.
  const buffered = traceCall();
  const start = hub.publish("acme", "task", { n: "buffered" }).seq;
  hub.buffer(true);
  const fell = linkOf().open({ after: start, mode: "live" }, async () => {}, buffered.call);
  await until(() => buffered.reports.some((one) => one.note === "fell back to polling"), 3000, "the fall back reported");
  await until(() => buffered.reports.some((one) => one.what.includes("wait=")), 4000, "a long poll reported");
  hub.buffer(false);
  fell.close();
  await fell.closed;
  assert.deepEqual(buffered.reports.find((one) => one.note === "fell back to polling")?.outcome, "aborted");
});

test("ids: without a HubCall no id header is sent and nothing is reported, as before", async () => {
  // Its own project: a request the previous test's link wrote before its close() may reach the hub after `mark`
  // (the hub logs a request when it arrives; close() aborts it, but cannot take back what was written).
  const mark = hub.requests.length;
  const link = linkOf({ project: "delta", token: "t3k" });
  await link.check();
  await link.send({ v: 1, id: ulid(), seq: null, kind: "task.event", ts: new Date().toISOString(), data: { task: "none", who: "t", event: { type: "received" } } }).catch(() => {});
  const drain = link.open({ after: 0, mode: "drain" }, async () => {});
  await within(drain.closed, 4000, "the drain");
  const sent = requestsSince(mark).filter((one) => one.path === "/v1/hello" || one.path.startsWith("/v1/projects/delta"));
  assert.ok(sent.length >= 4);
  const withIds = sent.filter((one) => one.headers["pal-request-id"] !== undefined || one.headers["pal-correlation-id"] !== undefined);
  assert.deepEqual(withIds.map((one) => `${one.method} ${one.path} ${one.headers["pal-request-id"]} ${one.headers["pal-correlation-id"]}`), [], "no request carries an id");
  // A sink that throws changes nothing.
  const throwing = { rid: ulid(), corr: ulid(), report: () => { throw new Error("sink"); } };
  assert.equal((await link.check(throwing)).project.name, "delta");
});

test("describe names the ids in one sentence for plugin trust and the dry run", () => {
  const sends = plugin.describe(/** @type {any} */ (settings())).sends;
  assert.ok(sends.includes("Sends a request id and a correlation id with every request (random labels; they name no person and no file)."), sends.join("\n"));
});
