// @ts-check
/**
 * `@pal-lang/hub-http/testing`: the conformance kit. `runHubConformance` registers `node:test` tests that drive any hub
 * through protocol version 1 (`docs/protocol.md`) with plain `fetch`, not through the plugin, so a hub is checked on the
 * wire itself. Run it against a project kept for tests: the `snapshot` part replaces that project's snapshot.
 */
import { suite, test } from "node:test";
import assert from "node:assert/strict";
import { gzipSync } from "node:zlib";
import { randomBytes } from "node:crypto";
import { SNAPSHOT_SCHEMA, TASK_SCHEMA, allowedTaskEvents, deltaOf, itemDigests, itemsOf, snapshotDigest, ulid } from "@pal-lang/sdk/hub";

/** @typedef {import("@pal-lang/sdk/hub").Snapshot} Snapshot */
/** @typedef {import("@pal-lang/sdk/hub").Task} Task */

const PARTS = ["hello", "snapshot", "events", "tasks", "trace"];
/** A request or correlation id as the protocol takes it (section 1). */
const ID = /^[0-9A-Za-z_-]{8,64}$/;

/**
 * A valid task for tests (`pal-hub-task/1`, state `sent`), with `overrides` applied.
 * @param {Partial<Task>} [overrides]
 * @returns {Task}
 */
export function sampleTask(overrides = {}) {
  const id = overrides.id ?? `task-${ulid()}`;
  const now = new Date().toISOString();
  return {
    schema: /** @type {typeof TASK_SCHEMA} */ (TASK_SCHEMA), id, number: `T-${id.slice(-4)}`, kind: "change", title: "A conformance task",
    brief: "Customers keep the cart for a day.", author: { name: "Conformance", role: null }, domains: [], createdAt: now, sentAt: now,
    basedOn: { version: 1, digest: "0".repeat(64) }, attached: [], reword: null, agreed: [], examples: [], hints: [], answers: [],
    state: "sent", thread: [], ...overrides,
  };
}

/**
 * A small, valid snapshot for tests: `count` decisions under one story, and `extra` as the words of one note so that two
 * runs never send the same digest.
 * @param {string} project
 * @param {{ count?: number, extra?: string }} [options]
 * @returns {Snapshot}
 */
export function sampleSnapshot(project, { count = 2, extra = "" } = {}) {
  const rollup = { decisions: count, tested: 0, agreed: 0, proposed: count, openHuman: 0, openAgent: 0, needsReview: 0, unmarked: count, doubts: 0, alarms: 0 };
  /** @param {string} slug @param {string} words @param {"story" | "feature" | "decision"} level @param {string[]} serves @param {string[]} parts */
  const intent = (slug, words, level, serves, parts) => ({
    slug, words, storyLevel: level, inStory: true, stories: level === "story" ? [] : ["checkout"], standing: /** @type {const} */ ("proposed"),
    agreement: { digest: slug.padEnd(16, "0").slice(0, 16), waiting: true }, states: ["proposed"], rollup: level === "decision" ? null : rollup,
    serves, parts, categories: [], through: [], domains: [], entities: [], cases: [], open: { human: 0, agent: 0 },
    enforced: { markers: 0, tests: 0 }, notes: [], reopens: [],
  });
  const decisions = Array.from({ length: count }, (_, at) => intent(`decision-${at + 1}`, `Decision ${at + 1} of the checkout.`, "decision", ["checkout"], []));
  const body = {
    schema: /** @type {typeof SNAPSHOT_SCHEMA} */ (SNAPSHOT_SCHEMA),
    project: { name: project, agreement: false },
    health: { errors: 0, warnings: 0 },
    glossary: { domains: [], categories: [], entities: [] },
    intents: [intent("checkout", "A customer pays for the cart.", "story", [], decisions.map((one) => one.slug)), ...decisions],
    notes: [{ tags: ["test"], categories: [], entities: [], words: `Conformance run ${extra}` }],
    bridges: [],
    entries: [],
  };
  return { ...body, digest: snapshotDigest(body), meta: { generator: { cli: "conformance", contract: 1 }, source: { commit: null, branch: null, dirty: null } } };
}

/**
 * Registers the conformance tests of a hub.
 * @param {string} baseUrl The hub's address, without `/v1`.
 * @param {string} token A token of `project`.
 * @param {string} project A project kept for tests.
 * @param {{ parts?: string[], otherToken?: string, otherProject?: string,
 *   publish?: (kind: string, data: unknown) => Promise<number | { seq: number }> | number | { seq: number },
 *   expire?: () => Promise<number> | number, clientId?: string,
 *   putTask?: (task: Task, raisedBy?: string) => unknown, moveTask?: (id: string, to: string, text: string | null) => unknown }} [options]
 */
export function runHubConformance(baseUrl, token, project, options = {}) {
  const parts = options.parts ?? PARTS;
  for (const part of parts) if (!PARTS.includes(part)) throw new Error(`runHubConformance: no part named ${part}; the parts are ${PARTS.join(", ")}`);
  const base = `${baseUrl.replace(/\/+$/, "")}/v1`;
  const projectPath = `/projects/${encodeURIComponent(project)}`;
  const clientId = options.clientId ?? ulid();

  /**
   * @param {string} method
   * @param {string} path
   * @param {{ token?: string | null, headers?: Record<string, string>, body?: string | Uint8Array, signal?: AbortSignal }} [init]
   */
  async function call(method, path, init = {}) {
    const bearer = init.token === undefined ? token : init.token;
    /** @type {Record<string, string>} */
    const headers = { Accept: "application/json", "Pal-Client": "pal-hub-conformance/1", "Pal-Client-Id": clientId, ...init.headers };
    if (bearer !== null) headers.Authorization = `Bearer ${bearer}`;
    const response = await fetch(`${base}${path}`, { method, headers, body: /** @type {BodyInit | undefined} */ (init.body), redirect: "manual", signal: init.signal ?? AbortSignal.timeout(30_000) });
    const text = await response.text();
    let json = null;
    try {
      json = text ? JSON.parse(text) : null;
    } catch {
      json = null;
    }
    return { status: response.status, headers: response.headers, json, text };
  }
  const errorCode = (/** @type {any} */ json) => json?.error?.code;
  const expectError = (/** @type {{ status: number, json: any }} */ answer, /** @type {number} */ status, /** @type {string} */ what) => {
    assert.equal(answer.status, status, `${what}: expected ${status}, got ${answer.status} ${JSON.stringify(answer.json)}`);
    assert.equal(typeof errorCode(answer.json), "string", `${what}: the body is { error: { code, message } }`);
  };
  const put = (/** @type {Snapshot | unknown} */ snapshot, /** @type {string} */ digest, /** @type {Record<string, string>} */ headers = {}) => call("PUT", `${projectPath}/snapshot`, {
    headers: { "Content-Type": "application/json", "Content-Encoding": "gzip", "Pal-Digest": digest, ...headers },
    body: gzipSync(Buffer.from(JSON.stringify(snapshot), "utf8")),
  });
  const postDelta = (/** @type {unknown} */ delta, /** @type {string} */ key) => call("POST", `${projectPath}/snapshot/delta`, {
    headers: { "Content-Type": "application/json", "Idempotency-Key": key },
    body: JSON.stringify(delta),
  });
  const held = async () => {
    const snapshot = (await call("GET", projectPath)).json?.snapshot ?? null;
    return snapshot === null ? null : { version: snapshot.version, digest: snapshot.digest };
  };

  /** @type {Promise<any> | null} */
  let helloAnswer = null;
  const hello = () => (helloAnswer ??= call("GET", "/hello").then((answer) => answer.json));
  const publish = options.publish;
  const seqOf = async (/** @type {string} */ kind, /** @type {unknown} */ data) => {
    const value = await /** @type {NonNullable<typeof publish>} */ (publish)(kind, data);
    return typeof value === "number" ? value : value.seq;
  };

  /**
   * Opens the event stream and reads it until `until` says enough or `ms` passes.
   * @param {{ after?: number | null, lastEventId?: number | null, ms: number, until: (seen: { comments: string[], events: { id: string | null, event: string | null, data: any }[], retry: number | null }) => boolean }} how
   */
  async function readStream(how) {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), how.ms);
    /** @type {{ comments: string[], events: { id: string | null, event: string | null, data: any }[], retry: number | null, retryBeforeEvent: boolean, status: number, headers: Headers | null, json: any }} */
    const seen = { comments: [], events: [], retry: null, retryBeforeEvent: false, status: 0, headers: null, json: null };
    try {
      /** @type {Record<string, string>} */
      const headers = { Accept: "text/event-stream", Authorization: `Bearer ${token}`, "Pal-Client-Id": clientId };
      if (how.lastEventId !== undefined && how.lastEventId !== null) headers["Last-Event-ID"] = String(how.lastEventId);
      const query = how.after === undefined || how.after === null ? "" : `?after=${how.after}`;
      const response = await fetch(`${base}${projectPath}/events${query}`, { headers, signal: controller.signal });
      seen.status = response.status;
      seen.headers = response.headers;
      if (!response.ok || !response.body) {
        const text = await response.text();
        try {
          seen.json = JSON.parse(text);
        } catch {
          seen.json = null;
        }
        return seen;
      }
      const reader = response.body.pipeThrough(new TextDecoderStream()).getReader();
      let buffer = "";
      let id = /** @type {string | null} */ (null);
      let event = /** @type {string | null} */ (null);
      let data = /** @type {string[]} */ ([]);
      for (;;) {
        const { done, value } = await reader.read();
        if (done) break;
        buffer += value;
        let at;
        while ((at = buffer.search(/\r\n|\n|\r/)) !== -1) {
          const line = buffer.slice(0, at);
          buffer = buffer.slice(at + (buffer.startsWith("\r\n", at) ? 2 : 1));
          if (line === "") {
            if (data.length > 0) {
              let parsed = null;
              try {
                parsed = JSON.parse(data.join("\n"));
              } catch {
                parsed = data.join("\n");
              }
              seen.events.push({ id, event, data: parsed });
            }
            data = [];
            event = null;
          } else if (line.startsWith(":")) {
            seen.comments.push(line.slice(1).trim());
          } else {
            const colon = line.indexOf(":");
            const field = colon === -1 ? line : line.slice(0, colon);
            const text = colon === -1 ? "" : line.slice(colon + 1).replace(/^ /, "");
            if (field === "data") data.push(text);
            else if (field === "id") id = text;
            else if (field === "event") event = text;
            else if (field === "retry") {
              seen.retry = Number(text);
              if (seen.events.length === 0) seen.retryBeforeEvent = true;
            }
          }
        }
        if (how.until(seen)) break;
      }
      await reader.cancel().catch(() => {});
    } catch (error) {
      if (!controller.signal.aborted) throw error;
    } finally {
      clearTimeout(timer);
      controller.abort();
    }
    return seen;
  }

  if (parts.includes("hello")) {
    suite("hub conformance: hello", () => {
      test("1: GET /v1/hello names the protocol, versions, kinds, features and limits", async () => {
        const answer = await call("GET", "/hello");
        assert.equal(answer.status, 200, JSON.stringify(answer.json));
        const body = answer.json;
        assert.equal(body.protocol, "pal-hub");
        assert.ok(Array.isArray(body.versions) && body.versions.includes(1), "versions holds 1");
        for (const key of ["down", "up", "reserved"]) assert.ok(Array.isArray(body.kinds?.[key]), `kinds.${key} is a list`);
        assert.ok(body.kinds.reserved.includes("query"), "query is reserved");
        assert.ok(Array.isArray(body.features), "features is a list");
        for (const key of ["snapshotBytes", "deltaItems", "eventBytes", "heartbeatSeconds", "longPollSeconds", "logDays"]) {
          assert.equal(typeof body.limits?.[key], "number", `limits.${key} is a number`);
        }
      });
      test("1: the heartbeat is at most 15 s and long polling at most 30 s", async () => {
        const body = await hello();
        assert.ok(body.limits.heartbeatSeconds > 0 && body.limits.heartbeatSeconds <= 15, `heartbeatSeconds is ${body.limits.heartbeatSeconds}`);
        assert.ok(body.limits.longPollSeconds > 0 && body.limits.longPollSeconds <= 30, `longPollSeconds is ${body.limits.longPollSeconds}`);
      });
      test("2: GET /v1/projects/{p} names the project, its snapshot and the acknowledged seq", async () => {
        const answer = await call("GET", projectPath);
        assert.equal(answer.status, 200, JSON.stringify(answer.json));
        const body = answer.json;
        assert.equal(body.project?.name, project);
        assert.equal(typeof body.project?.title, "string");
        assert.ok(body.snapshot === null || (typeof body.snapshot.version === "number" && typeof body.snapshot.digest === "string"), "snapshot is null or { version, digest }");
        assert.ok(body.acked === null || typeof body.acked === "number", "acked is null or a number");
      });
      test("401 for a token the hub does not know, or none", async () => {
        const bad = `conformance-${randomBytes(12).toString("hex")}`;
        expectError(await call("GET", "/hello", { token: bad }), 401, "hello with an unknown token");
        expectError(await call("GET", projectPath, { token: bad }), 401, "project with an unknown token");
        expectError(await call("GET", projectPath, { token: null }), 401, "project with no token");
      });
      test("403 for the token of another project", async (t) => {
        if (!options.otherToken) return t.skip("needs otherToken: a token of another project on the same hub");
        expectError(await call("GET", projectPath, { token: options.otherToken }), 403, "this project with another project's token");
        if (options.otherProject) {
          expectError(await call("GET", `/projects/${encodeURIComponent(options.otherProject)}`), 403, "another project with this token");
        }
      });
      test("404 for an unknown project", async () => {
        expectError(await call("GET", `/projects/conformance-${randomBytes(8).toString("hex")}`), 404, "an unknown project");
      });
      test("404 for the reserved replies call", async () => {
        expectError(await call("POST", `${projectPath}/replies/${ulid()}`, { headers: { "Content-Type": "application/json" }, body: "{}" }), 404, "replies");
      });
    });
  }

  if (parts.includes("snapshot")) {
    suite("hub conformance: snapshot", () => {
      const run = randomBytes(8).toString("hex");
      const a = sampleSnapshot(project, { count: 2, extra: `${run} a` });
      const b = sampleSnapshot(project, { count: 3, extra: `${run} a` });
      const c = sampleSnapshot(project, { count: 1, extra: `${run} c` });
      const baseOf = (/** @type {Snapshot} */ one) => ({ digest: one.digest, items: itemDigests(itemsOf(one)) });
      /** @type {number} */
      let versionA = 0;
      /** @type {{ status: number, json: any }} */
      let firstDelta = { status: 0, json: null };
      const deltaKey = ulid();

      test("6: a first whole snapshot is stored (201, its digest)", async () => {
        const answer = await put(a, a.digest);
        assert.equal(answer.status, 201, JSON.stringify(answer.json));
        assert.equal(answer.json.digest, a.digest);
        assert.equal(typeof answer.json.version, "number");
        versionA = answer.json.version;
      });
      test("6: the same snapshot again is unchanged (200, unchanged: true, same version)", async () => {
        const answer = await put(a, a.digest);
        assert.equal(answer.status, 200, JSON.stringify(answer.json));
        assert.equal(answer.json.unchanged, true);
        assert.equal(answer.json.version, versionA);
        assert.deepEqual(await held(), { version: versionA, digest: a.digest });
      });
      test("7: a delta is applied (201, a higher version, the new digest)", async () => {
        firstDelta = await postDelta(deltaOf(baseOf(a), b), deltaKey);
        assert.equal(firstDelta.status, 201, JSON.stringify(firstDelta.json));
        assert.equal(firstDelta.json.digest, b.digest);
        assert.ok(firstDelta.json.version > versionA, "the version increases");
        assert.equal((await held())?.digest, b.digest);
      });
      test("7: the same delta with the same key returns the first answer and stores nothing new", async () => {
        const again = await postDelta(deltaOf(baseOf(a), b), deltaKey);
        assert.equal(again.status, firstDelta.status);
        assert.deepEqual(again.json, firstDelta.json);
        assert.deepEqual(await held(), { version: firstDelta.json.version, digest: b.digest });
      });
      test("7: the same key with another body is refused (422 idempotency_key_reused)", async () => {
        const answer = await postDelta(deltaOf(baseOf(b), c), deltaKey);
        expectError(answer, 422, "a reused key");
        assert.equal(errorCode(answer.json), "idempotency_key_reused");
        assert.equal((await held())?.digest, b.digest);
      });
      test("7: a delta on a stale base is refused (409 base_mismatch, current) and nothing is stored", async () => {
        const answer = await postDelta(deltaOf(baseOf(a), c), ulid());
        expectError(answer, 409, "a stale base");
        assert.equal(errorCode(answer.json), "base_mismatch");
        assert.equal(answer.json.error.current, b.digest);
        assert.deepEqual(await held(), { version: firstDelta.json.version, digest: b.digest });
      });
      test("7: a delta whose result is not its digest is refused (409 digest_mismatch) and nothing is stored", async () => {
        const wrong = { ...deltaOf(baseOf(b), c), digest: "0".repeat(64) };
        const answer = await postDelta(wrong, ulid());
        expectError(answer, 409, "a digest mismatch");
        assert.equal(errorCode(answer.json), "digest_mismatch");
        assert.equal((await held())?.digest, b.digest);
      });
      test("6: a whole snapshot whose Pal-Digest is not its digest is refused (422) and nothing is stored", async () => {
        expectError(await put(c, "0".repeat(64)), 422, "a whole snapshot with a wrong Pal-Digest");
        const tampered = { ...c, intents: c.intents.slice(1) };
        expectError(await put(tampered, c.digest), 422, "a whole snapshot whose content does not give its digest");
        assert.equal((await held())?.digest, b.digest);
      });
      test("6, 7: an invalid body is refused (422)", async () => {
        expectError(await call("PUT", `${projectPath}/snapshot`, { headers: { "Content-Type": "application/json", "Pal-Digest": c.digest }, body: "not json" }), 422, "a body that is not JSON");
        const other = { ...c, schema: "some-other-schema/9" };
        expectError(await put(other, c.digest), 422, "another schema");
        expectError(await postDelta({ base: b.digest }, ulid()), 422, "a delta with fields missing");
        assert.equal((await held())?.digest, b.digest);
      });
      test("6: a snapshot larger than limits.snapshotBytes is refused (413)", async (t) => {
        const limit = (await hello()).limits.snapshotBytes;
        if (!(limit > 0) || limit > 32 * 1024 * 1024) return t.skip(`limits.snapshotBytes is ${limit}; the kit sends at most 32 MB`);
        // Random text: gzip cannot shrink it much, so the body is over the limit both compressed and not.
        const big = sampleSnapshot(project, { count: 1, extra: randomBytes(Math.ceil(limit * 0.8)).toString("base64") });
        expectError(await put(big, big.digest), 413, "an oversized snapshot");
        assert.equal((await held())?.digest, b.digest);
      });
      test("7, 11: a field the hub does not know is stored and hashed: a whole snapshot and a delta with one are taken, at the digest sent", async () => {
        // A note written in a PAL file with its domains, and a property no version of the schema defines (a later addition).
        const unknown = (/** @type {Snapshot} */ one, /** @type {"loose" | "pinned"} */ where) => {
          const note = { tags: ["open-question"], categories: ["payments"], entities: [], words: `Not decided yet ${run} ${where}`, written: "pal", domains: ["money"], addedLater: { kept: true } };
          const body = where === "loose"
            ? { ...one, notes: [...one.notes, note] }
            : { ...one, intents: one.intents.map((intent) => (intent.storyLevel === "story" ? { ...intent, notes: [note] } : intent)) };
          const { digest: _digest, meta, ...rest } = body;
          return /** @type {Snapshot} */ ({ ...rest, digest: snapshotDigest(rest), meta });
        };
        const d = unknown(sampleSnapshot(project, { count: 2, extra: `${run} d` }), "loose");
        const whole = await put(d, d.digest);
        assert.equal(whole.status, 201, `a whole snapshot with fields the hub does not know: ${JSON.stringify(whole.json)}`);
        assert.equal(whole.json.digest, d.digest, "the hub answers the digest sent");
        const e = unknown(d, "pinned");
        const delta = await postDelta(deltaOf(baseOf(d), e), ulid());
        assert.equal(delta.status, 201, `a delta with fields the hub does not know: ${JSON.stringify(delta.json)}`);
        assert.equal(delta.json.digest, e.digest, "the hub answers the digest sent");
        assert.equal((await held())?.digest, e.digest);
      });
    });
  }

  if (parts.includes("events")) {
    suite("hub conformance: events", () => {
      /** @type {number[]} */
      const seqs = [];
      test("3: the stream answers as text/event-stream, sets retry and sends a heartbeat inside 15 s", async () => {
        const heartbeat = Math.min(15, (await hello()).limits.heartbeatSeconds);
        const seen = await readStream({ ms: (heartbeat + 1) * 1000, until: (got) => got.comments.length > 0 });
        assert.equal(seen.status, 200, JSON.stringify(seen.json));
        assert.match(seen.headers?.get("content-type") ?? "", /^text\/event-stream/);
        assert.equal(seen.headers?.get("cache-control"), "no-cache");
        assert.equal(seen.headers?.get("x-accel-buffering"), "no");
        assert.ok(seen.retryBeforeEvent, "the stream starts with a retry field");
        assert.ok(seen.comments.length > 0, `a comment line (heartbeat) arrived within ${heartbeat + 1} s`);
      });
      test("3: an event is id: seq, event: kind, data: the envelope; Last-Event-ID wins over after", async (t) => {
        if (!publish) return t.skip("needs publish(kind, data): a way to append an event to the hub's log");
        seqs.push(await seqOf("conformance.one", { n: 1 }));
        seqs.push(await seqOf("conformance.two", { n: 2 }));
        const [first, second] = /** @type {[number, number]} */ (seqs);
        assert.ok(second > first, "seq increases");
        const seen = await readStream({ after: 0, lastEventId: first, ms: 10_000, until: (got) => got.events.length > 0 });
        assert.equal(seen.status, 200, JSON.stringify(seen.json));
        const event = seen.events[0];
        assert.ok(event, "an event arrived");
        assert.equal(event.id, String(second), "the first event is the one after Last-Event-ID");
        assert.equal(event.event, "conformance.two");
        assert.equal(event.data.v, 1);
        assert.equal(event.data.seq, second);
        assert.equal(event.data.kind, "conformance.two");
        assert.equal(typeof event.data.id, "string");
        assert.equal(typeof event.data.ts, "string");
        assert.deepEqual(event.data.data, { n: 2 });
      });
      test("4: a long poll returns as soon as an event comes", async (t) => {
        if (!publish) return t.skip("needs publish(kind, data)");
        const after = /** @type {number} */ (seqs[seqs.length - 1]);
        const started = Date.now();
        const pending = call("GET", `${projectPath}/events?after=${after}&wait=10`);
        await new Promise((resolve) => setTimeout(resolve, 300));
        const third = await seqOf("conformance.three", { n: 3 });
        seqs.push(third);
        const answer = await pending;
        assert.equal(answer.status, 200, JSON.stringify(answer.json));
        assert.ok(Date.now() - started < 9000, "it answered before wait ended");
        assert.deepEqual(answer.json.events.map((/** @type {any} */ one) => one.seq), [third]);
        assert.equal(answer.json.cursor, third);
      });
      test("4: a long poll with nothing new answers an empty list when wait ends; wait=0 answers at once", async (t) => {
        if (!publish) return t.skip("needs publish(kind, data)");
        const last = /** @type {number} */ (seqs[seqs.length - 1]);
        const started = Date.now();
        const answer = await call("GET", `${projectPath}/events?after=${last}&wait=1`);
        assert.equal(answer.status, 200, JSON.stringify(answer.json));
        assert.deepEqual(answer.json.events, []);
        assert.equal(answer.json.cursor, last);
        assert.ok(Date.now() - started >= 900, "it waited about 1 s");
        const drain = await call("GET", `${projectPath}/events?after=${seqs[0]}&wait=0`);
        assert.equal(drain.status, 200);
        assert.deepEqual(drain.json.events.map((/** @type {any} */ one) => one.seq), seqs.slice(1));
      });
      test("5: acknowledgements only move forward", async (t) => {
        if (!publish) return t.skip("needs publish(kind, data)");
        const ack = (/** @type {number} */ seq) => call("POST", `${projectPath}/acks`, { headers: { "Content-Type": "application/json" }, body: JSON.stringify({ seq }) });
        const high = /** @type {number} */ (seqs[seqs.length - 1]);
        assert.equal((await ack(high)).status, 204);
        assert.equal((await call("GET", projectPath)).json.acked, high);
        const low = await ack(/** @type {number} */ (seqs[0]));
        assert.ok(low.status === 204 || low.status === 200, `an older ack is accepted and ignored (got ${low.status})`);
        assert.equal((await call("GET", projectPath)).json.acked, high, "the acknowledged seq did not move back");
      });
      test("410 cursor_expired, with oldest, for a cursor older than the log keeps", async (t) => {
        if (!options.expire) return t.skip("needs expire(): a way to make the hub drop old events, giving a cursor older than its oldest");
        const cursor = await options.expire();
        const poll = await call("GET", `${projectPath}/events?after=${cursor}&wait=0`);
        expectError(poll, 410, "a long poll from an expired cursor");
        assert.equal(errorCode(poll.json), "cursor_expired");
        assert.ok("oldest" in poll.json.error, "the error names oldest");
        const stream = await readStream({ after: cursor, ms: 5000, until: () => true });
        assert.equal(stream.status, 410, "the stream from an expired cursor");
        assert.equal(errorCode(stream.json), "cursor_expired");
      });
    });
  }

  if (parts.includes("tasks")) {
    suite("hub conformance: tasks", () => {
      const putTask = options.putTask;
      const moveTask = options.moveTask;
      const ground = (/** @type {string} */ task, /** @type {Record<string, unknown>} */ event, id = ulid()) => ({
        v: 1, id, seq: null, kind: "task.event", ts: new Date().toISOString(), data: { task, who: "conformance", event } });
      const post = (/** @type {any} */ body) => call("POST", `${projectPath}/events`, {
        headers: { "Content-Type": "application/json", "Idempotency-Key": body.id }, body: JSON.stringify(body) });
      /** Every event after `after` (wait=0, page by page), or the current state when `after` is null. */
      const drain = async (/** @type {number | null} */ after) => {
        /** @type {any[]} */
        const out = [];
        let cursor = after;
        for (let page = 0; page < 50; page++) {
          const answer = await call("GET", `${projectPath}/events?${cursor === null ? "" : `after=${cursor}&`}wait=0`);
          assert.equal(answer.status, 200, JSON.stringify(answer.json));
          out.push(...answer.json.events);
          if (answer.json.events.length === 0 || cursor === answer.json.cursor) break;
          cursor = answer.json.cursor;
        }
        return out;
      };
      const tasksIn = (/** @type {any[]} */ events) => events.filter((one) => one.kind === "task").map((one) => one.data.task);
      const run = randomBytes(4).toString("hex");
      const open = sampleTask({ id: `conf-open-${run}`, number: `C-${run}-1` });
      const other = sampleTask({ id: `conf-other-${run}`, number: `C-${run}-2`, kind: "reword", reword: { slug: "checkout", from: "A customer pays for the cart.", to: "A customer pays for the whole cart." } });

      test("tasks: with no cursor, the hub sends every open task once, as it is now", async (t) => {
        if (!putTask) return t.skip("needs putTask(task): a way to hold a task and send it to the ground");
        await putTask(open);
        await putTask(other);
        await putTask({ ...open, title: "A conformance task, retitled" });
        const now = tasksIn(await drain(null)).filter((one) => one.id === open.id || one.id === other.id);
        assert.deepEqual(now.map((one) => one.id).sort(), [open.id, other.id].sort(), "each open task once");
        assert.equal(now.find((one) => one.id === open.id).title, "A conformance task, retitled", "the task as it is now");
        for (const one of now) assert.equal(one.schema, TASK_SCHEMA);
      });
      test("8, tasks: each event moves the task's state, and the answer names the new state", async (t) => {
        if (!putTask) return t.skip("needs putTask(task)");
        for (const [event, state] of /** @type {[Record<string, unknown>, string][]} */ ([[{ type: "received" }, "received"], [{ type: "accept", note: null }, "accepted"],
          [{ type: "needs", title: "A new worker", brief: "Reminders need a worker." }, "accepted"], [{ type: "start" }, "in progress"],
          [{ type: "done", summary: "Carts are kept a day.", snapshot: { version: 1, digest: "0".repeat(64) } }, "done"]])) {
          const answer = await post(ground(open.id, event));
          assert.equal(answer.status, 201, `${event.type}: ${JSON.stringify(answer.json)}`);
          assert.equal(answer.json.state, state, `${event.type} gives ${state}`);
        }
      });
      test("8, tasks: a move the state does not allow is refused (409 move_refused, state, allowed) and changes nothing", async (t) => {
        if (!putTask) return t.skip("needs putTask(task)");
        const refused = await post(ground(other.id, { type: "accept", note: null }));
        expectError(refused, 409, "accept on a task that was only sent");
        assert.equal(errorCode(refused.json), "move_refused");
        assert.equal(refused.json.error.state, "sent");
        assert.deepEqual(refused.json.error.allowed, allowedTaskEvents("sent"));
        const received = await post(ground(other.id, { type: "received" }));
        assert.equal(received.status, 201, "the state was unchanged: received is still a move from sent");
      });
      test("8, tasks: a ground event posted twice is stored once (201, then 200 duplicate with the same seq)", async (t) => {
        if (!putTask) return t.skip("needs putTask(task)");
        const event = ground(other.id, { type: "ask", question: "Which carts?" });
        const first = await post(event);
        assert.equal(first.status, 201, JSON.stringify(first.json));
        assert.equal(typeof first.json.seq, "number");
        const again = await post(event);
        assert.equal(again.status, 200, JSON.stringify(again.json));
        assert.equal(again.json.duplicate, true);
        assert.equal(again.json.seq, first.json.seq, "stored once: the same seq");
        const reused = await post({ ...event, data: { ...event.data, event: { type: "ask", question: "Another?" } } });
        expectError(reused, 422, "the same id with another body");
        assert.equal(errorCode(reused.json), "idempotency_key_reused");
      });
      test("8, 11, tasks: a ground event with a field the hub does not know is stored, and is the same event when posted again", async (t) => {
        if (!putTask) return t.skip("needs putTask(task)");
        const task = sampleTask({ id: `conf-unknown-${run}`, number: `C-${run}-3` });
        await putTask(task);
        const event = { ...ground(task.id, { type: "received", conformance: "a field of the event" }), conformance: { added: "by a later client" } };
        const first = await post(event);
        assert.equal(first.status, 201, `an envelope with a field the hub does not know is stored: ${JSON.stringify(first.json)}`);
        const again = await post(event);
        assert.equal(again.status, 200, JSON.stringify(again.json));
        assert.equal(again.json.seq, first.json.seq, "the same body is the same event: the unknown field is part of it");
      });
      test("8, tasks: an event about a task the hub does not hold is refused (422 unknown_task)", async () => {
        const answer = await post(ground(`conformance-none-${run}`, { type: "received" }));
        expectError(answer, 422, "an unknown task");
        assert.equal(errorCode(answer.json), "unknown_task");
      });
      test("tasks: the author's answer and a withdrawal reach the ground as task events", async (t) => {
        if (!putTask || !moveTask) return t.skip("needs putTask(task) and moveTask(id, to, text): the hub's own moves");
        const before = await drain(null);
        const cursor = Math.max(0, ...before.map((one) => one.seq));
        await moveTask(other.id, "sent", "All carts, signed in or not.");
        await moveTask(other.id, "withdrawn", null);
        const after = tasksIn(await drain(cursor)).filter((one) => one.id === other.id);
        assert.deepEqual(after.map((one) => one.state), ["sent", "withdrawn"]);
        assert.ok(after[0].thread.some((/** @type {any} */ entry) => entry.from === "hub" && entry.text === "All carts, signed in or not."), "the answer is in the thread");
        assert.ok(!tasksIn(await drain(null)).some((one) => one.id === other.id), "a withdrawn task is not in the current state");
      });
    });
  }

  if (parts.includes("trace")) {
    suite("hub conformance: trace", () => {
      const putTask = options.putTask;
      const run = randomBytes(4).toString("hex");
      /** Skips unless the hub lists the feature `trace` in hello. */
      const traced = async (/** @type {import("node:test").TestContext} */ t) => {
        const features = (await hello())?.features;
        if (!Array.isArray(features) || !features.includes("trace")) {
          t.skip("the hub does not list the feature trace");
          return false;
        }
        return true;
      };
      const ground = (/** @type {string} */ task, /** @type {Record<string, unknown>} */ event, /** @type {Record<string, string>} */ trace) => ({
        v: 1, id: ulid(), seq: null, kind: "task.event", ts: new Date().toISOString(), data: { task, who: "conformance", event }, trace });
      const post = (/** @type {any} */ body) => call("POST", `${projectPath}/events`, {
        headers: { "Content-Type": "application/json", "Idempotency-Key": body.id }, body: JSON.stringify(body) });
      /** The `task` envelopes of one task after `after` (wait=0), or in the current state when `after` is null. */
      const copies = async (/** @type {string} */ id, /** @type {number | null} */ after) => {
        /** @type {any[]} */
        const out = [];
        let cursor = after;
        for (let page = 0; page < 50; page++) {
          const answer = await call("GET", `${projectPath}/events?${cursor === null ? "" : `after=${cursor}&`}wait=0`);
          assert.equal(answer.status, 200, JSON.stringify(answer.json));
          out.push(...answer.json.events);
          if (answer.json.events.length === 0 || cursor === answer.json.cursor) break;
          cursor = answer.json.cursor;
        }
        return out.filter((one) => one.kind === "task" && one.data?.task?.id === id);
      };
      const latestSeq = async () => {
        const answer = await call("GET", `${projectPath}/events?wait=0`);
        return Math.max(0, answer.json?.cursor ?? 0, ...(answer.json?.events ?? []).map((/** @type {any} */ one) => one.seq));
      };

      test("1, trace: every answer carries Pal-Request-Id; a well-formed one sent is adopted", async (t) => {
        if (!(await traced(t))) return;
        const id = ulid();
        const adopted = await call("GET", "/hello", { headers: { "Pal-Request-Id": id, "Pal-Correlation-Id": ulid() } });
        assert.equal(adopted.headers.get("pal-request-id"), id, "the request's own id comes back");
        for (const [what, answer] of /** @type {const} */ ([["a request without one", await call("GET", projectPath)], ["a refused request", await call("GET", projectPath, { token: null })]])) {
          const given = answer.headers.get("pal-request-id");
          assert.ok(given !== null && ID.test(given), `${what} is answered with a request id the hub made: ${given}`);
        }
      });
      test("1, trace: a malformed request id is not echoed; the hub answers with one it made", async (t) => {
        if (!(await traced(t))) return;
        for (const bad of ["short", "has space in it", "x".repeat(65)]) {
          const answer = await call("GET", "/hello", { headers: { "Pal-Request-Id": bad } });
          const given = answer.headers.get("pal-request-id");
          assert.ok(given !== null && given !== bad && ID.test(given), `for ${JSON.stringify(bad)} the hub answers ${given}`);
        }
      });
      test("3, 8.1, trace: a task carries one correlation id on every copy sent down", async (t) => {
        if (!(await traced(t))) return;
        if (!putTask) return t.skip("needs putTask(task)");
        const task = sampleTask({ id: `conf-trace-${run}`, number: `C-${run}-T` });
        const before = await latestSeq();
        await putTask(task);
        await putTask({ ...task, title: "A conformance task, retitled" });
        const sent = await copies(task.id, before);
        assert.equal(sent.length, 2, "both copies came down");
        const corr = sent[0].trace?.corr;
        assert.ok(typeof corr === "string" && ID.test(corr), `trace.corr on the task's envelope: ${JSON.stringify(sent[0].trace)}`);
        for (const one of [...sent, ...(await copies(task.id, null))]) assert.equal(one.trace?.corr, corr, "the same correlation id on every copy");
      });
      test("8.1, trace: the echo of a ground answer carries the task's correlation id", async (t) => {
        if (!(await traced(t))) return;
        if (!putTask) return t.skip("needs putTask(task)");
        const task = sampleTask({ id: `conf-echo-${run}`, number: `C-${run}-E` });
        const before = await latestSeq();
        await putTask(task);
        const corr = (await copies(task.id, before))[0]?.trace?.corr;
        assert.ok(typeof corr === "string", "the task came down with a correlation id");
        const mark = await latestSeq();
        const answer = await post(ground(task.id, { type: "received" }, { rid: ulid(), corr }));
        assert.equal(answer.status, 201, JSON.stringify(answer.json));
        const echo = await copies(task.id, mark);
        assert.ok(echo.length > 0, "the hub sent the task down again after the answer");
        assert.equal(echo.at(-1).trace?.corr, corr, "the echo carries the task's correlation id");
      });
      test("8.1, trace: a further task raised by needs takes the event's trace.starts as its correlation id", async (t) => {
        if (!(await traced(t))) return;
        if (!putTask) return t.skip("needs putTask(task, raisedBy): a way to write the further task a needs event asks for");
        const task = sampleTask({ id: `conf-needs-${run}`, number: `C-${run}-N` });
        await putTask(task);
        for (const type of ["received", "accept"]) assert.equal((await post(ground(task.id, type === "accept" ? { type, note: null } : { type }, { rid: ulid() }))).status, 201);
        const starts = ulid();
        const needs = ground(task.id, { type: "needs", title: "A further worker", brief: "Reminders need a worker." }, { rid: starts, starts });
        assert.equal((await post(needs)).status, 201);
        const further = sampleTask({ id: `conf-further-${run}`, number: `C-${run}-F` });
        const before = await latestSeq();
        await putTask(further, needs.id);
        const sent = await copies(further.id, before);
        assert.equal(sent[0]?.trace?.corr, starts, "the further task's correlation id is the needs event's starts");
      });
    });
  }
}
