// @ts-check
/**
 * An in-memory hub speaking protocol version 1 of `docs/protocol.md`, on `node:http`, bound to 127.0.0.1. A test file of
 * this plugin, never part of `pal-cli`. Also a script:
 *
 *   node test/fake-hub.js --port 4400 --project acme --token t0k [--project other --token t1k] [--heartbeat-ms 15000] [--trace]
 *
 * prints its address and runs until killed. With `trace` it serves the feature `trace` (protocol sections 1, 3, 8.1):
 * every answer carries `Pal-Request-Id`, each task keeps a correlation id on every copy sent down, and a further task
 * raised by a `needs` event takes that event's `trace.starts`. Without it, it knows nothing of ids.
 */
import http from "node:http";
import { createHash } from "node:crypto";
import { gunzip } from "node:zlib";
import { promisify } from "node:util";
import { pathToFileURL } from "node:url";
import { DOWN_KINDS, RESERVED_KINDS, SNAPSHOT_SCHEMA, TASK_MOVES, UP_KINDS, allowedTaskEvents, applyDelta, itemsOf, snapshotDigest, taskMove, ulid } from "@pal-lang/sdk/hub";

const gunzipAsync = promisify(gunzip);
/** A request or correlation id as the protocol takes it (section 1). */
const wellFormed = (/** @type {unknown} */ id) => typeof id === "string" && /^[0-9A-Za-z_-]{8,64}$/.test(id);
const sha256 = (/** @type {string | Buffer} */ text) => createHash("sha256").update(text).digest("hex");

/**
 * @typedef {{ name: string, title?: string, token: string }} ProjectOption
 * @typedef {{ v: 1, id: string, seq: number, kind: string, ts: string, data: unknown }} Stored
 * @typedef {{ status?: number, code?: string, message?: string, noRequestId?: boolean, reset?: boolean, retryAfter?: number, method?: string, path?: string | RegExp, count?: number }} Fault
 *   A fault with a `status` answers with it (error `code` and `message`, by default `injected`); one with
 *   `noRequestId` and no `status` is answered as usual but without the `Pal-Request-Id` header; one with `reset` closes
 *   the connection without a byte of answer, as a hub that stops mid-request.
 * @typedef {{ method: string, path: string, search: string, headers: http.IncomingHttpHeaders, body?: unknown, rid?: string }} Logged
 */

/**
 * Starts a fake hub.
 * @param {{ port?: number, projects?: ProjectOption[], heartbeatMs?: number, longPollSeconds?: number,
 *   limits?: Partial<{ snapshotBytes: number, deltaItems: number, eventBytes: number, logDays: number }>, pageSize?: number, trace?: boolean }} [options]
 */
export async function startFakeHub(options = {}) {
  const trace = options.trace === true;
  const heartbeatMs = options.heartbeatMs ?? 15_000;
  const longPollSeconds = options.longPollSeconds ?? 30;
  const limits = { snapshotBytes: 5_000_000, deltaItems: 10_000, eventBytes: 65_536, logDays: 30, ...options.limits };
  const pageSize = options.pageSize ?? 500;

  /** Per project: tokens, snapshot, the event log, acknowledgements, idempotency keys, open streams and waiting polls. */
  const projects = new Map();
  /** @type {Map<string, string>} token -> project name */
  const tokens = new Map();
  for (const one of options.projects ?? [{ name: "acme", title: "Acme", token: "t0k" }]) addProject(one);

  /** @param {ProjectOption} one */
  function addProject(one) {
    projects.set(one.name, {
      name: one.name,
      title: one.title ?? one.name,
      seq: 0,
      /** @type {{ envelope: Stored, state: boolean }[]} */
      log: [],
      /** The highest seq dropped from the log. */
      dropped: 0,
      /** @type {{ version: number, digest: string, items: import("@pal-lang/sdk/hub").SnapshotItem[] } | null} */
      snapshot: null,
      version: 0,
      /** @type {Map<string, number>} client id -> acknowledged seq */
      acks: new Map(),
      /** @type {Map<string, { hash: string, status: number, body: unknown }>} */
      keys: new Map(),
      /** @type {Map<string, { hash: string, seq: number, envelope: unknown }>} ground events by id */
      received: new Map(),
      /** @type {Set<http.ServerResponse>} */
      streams: new Set(),
      /** @type {Set<() => void>} */
      waiters: new Set(),
      /** @type {Map<string, any>} the tasks as the hub holds them now, by id */
      tasks: new Map(),
      /** @type {Map<string, string>} with `trace`: each task's correlation id, made when it is first written */
      corrs: new Map(),
    });
    tokens.set(one.token, one.name);
  }

  /** @type {Logged[]} */
  const requests = [];
  /** @type {Fault[]} */
  const faults = [];
  /** @type {Map<string, string>} */
  const redirects = new Map();
  let buffering = false;
  /** @type {Set<http.ServerResponse>} */
  const held = new Set();

  const send = (/** @type {http.ServerResponse} */ res, /** @type {number} */ status, /** @type {unknown} */ body, /** @type {Record<string, string>} */ headers = {}) => {
    if (res.headersSent) return;
    if (status === 204 || body === undefined) {
      res.writeHead(status, headers);
      res.end();
      return;
    }
    const text = JSON.stringify(body);
    res.writeHead(status, { "Content-Type": "application/json", "Content-Length": Buffer.byteLength(text), ...headers });
    res.end(text);
  };
  const fail = (/** @type {http.ServerResponse} */ res, /** @type {number} */ status, /** @type {string} */ code, /** @type {string} */ message, extra = {}) =>
    send(res, status, { error: { code, message, ...extra } });

  /** Reads a request body up to `limit` bytes (after gzip, too). `null`: too large (413 already sent). */
  async function readBody(/** @type {http.IncomingMessage} */ req, /** @type {http.ServerResponse} */ res, /** @type {number} */ limit) {
    /** @type {Buffer[]} */
    const chunks = [];
    let size = 0;
    let over = false;
    for await (const chunk of req) {
      size += chunk.length;
      if (size > limit) over = true;
      else chunks.push(chunk);
    }
    if (over) {
      fail(res, 413, "too_large", `The body is larger than ${limit} bytes.`);
      return null;
    }
    let raw = Buffer.concat(chunks);
    if ((req.headers["content-encoding"] ?? "").toLowerCase() === "gzip") {
      try {
        raw = await gunzipAsync(raw, { maxOutputLength: limit + 1 });
      } catch (error) {
        if (/** @type {{ code?: string }} */ (error).code === "ERR_BUFFER_TOO_LARGE" || error instanceof RangeError) {
          fail(res, 413, "too_large", `The body is larger than ${limit} bytes.`);
        } else {
          fail(res, 422, "invalid", "The body is not valid gzip.");
        }
        return null;
      }
      if (raw.length > limit) {
        fail(res, 413, "too_large", `The body is larger than ${limit} bytes.`);
        return null;
      }
    }
    return raw;
  }

  const parse = (/** @type {Buffer} */ raw) => {
    try {
      return { ok: true, value: JSON.parse(raw.toString("utf8")) };
    } catch {
      return { ok: false, value: undefined };
    }
  };

  const frame = (/** @type {Stored} */ envelope) => `id: ${envelope.seq}\nevent: ${envelope.kind}\ndata: ${JSON.stringify(envelope)}\n\n`;

  /** The events after `after`, or the current state when `after` is null. */
  const eventsAfter = (/** @type {any} */ project, /** @type {number | null} */ after) => (after === null
    ? project.log.filter((/** @type {any} */ one) => one.state).map((/** @type {any} */ one) => one.envelope)
    : project.log.filter((/** @type {any} */ one) => one.envelope.seq > after).map((/** @type {any} */ one) => one.envelope));

  /** Whether a cursor is older than what the log keeps, or newer than any seq given. */
  const expired = (/** @type {any} */ project, /** @type {number | null} */ after) => after !== null && (after < project.dropped || after > project.seq);
  const oldestOf = (/** @type {any} */ project) => project.log[0]?.envelope.seq ?? null;

  /** The text a ground event adds to a task's thread; `null` for one that adds none. */
  const threadText = (/** @type {any} */ event) => event.type === "accept" ? event.note ?? null
    : event.type === "reject" ? event.reason : event.type === "amend" ? event.proposal : event.type === "ask" ? event.question
    : event.type === "needs" ? `needs: ${event.title}: ${event.brief}` : event.type === "done" ? event.summary : null;

  /** Closed tasks are not sent to a client that opens with no cursor. */
  const CLOSED = new Set(["rejected", "confirmed", "withdrawn"]);

  /**
   * Holds a task as it is now and appends a `task` event carrying it: the hub's current state for a client that opens
   * with no cursor is the latest event of each open task, once.
   */
  function putTask(/** @type {any} */ project, /** @type {any} */ task, /** @type {{ rid?: string, corr?: string | null }} */ ids = {}) {
    project.tasks.set(task.id, task);
    for (const one of project.log) if (one.envelope.kind === "task" && /** @type {any} */ (one.envelope.data)?.task?.id === task.id) one.state = false;
    if (!trace) return appendEvent(project, "task", { task }, !CLOSED.has(task.state));
    // The hub is where a task's flow starts: its correlation id is made once and kept on every copy.
    if (!project.corrs.has(task.id)) project.corrs.set(task.id, ids.corr && wellFormed(ids.corr) ? ids.corr : ulid());
    return appendEvent(project, "task", { task }, !CLOSED.has(task.state), { rid: ids.rid ?? ulid(), corr: project.corrs.get(task.id) });
  }

  function appendEvent(/** @type {any} */ project, /** @type {string} */ kind, /** @type {unknown} */ data, /** @type {boolean} */ state, /** @type {{ rid: string, corr?: string } | null} */ ids = null) {
    /** @type {Stored} */
    const envelope = { v: 1, id: ulid(), seq: ++project.seq, kind, ts: new Date().toISOString(), data, ...(ids ? { trace: ids } : {}) };
    project.log.push({ envelope, state });
    for (const res of project.streams) res.write(frame(envelope));
    for (const wake of [...project.waiters]) wake();
    return envelope;
  }

  async function handle(/** @type {http.IncomingMessage} */ req, /** @type {http.ServerResponse} */ res) {
    const url = new URL(req.url ?? "/", "http://127.0.0.1");
    /** @type {Logged} */
    const logged = { method: req.method ?? "GET", path: url.pathname, search: url.search, headers: req.headers };
    requests.push(logged);
    // With `trace`, every answer names its request: the client's id when well formed, else one made here.
    if (trace) {
      const asked = req.headers["pal-request-id"];
      logged.rid = typeof asked === "string" && wellFormed(asked) ? asked : ulid();
      res.setHeader("Pal-Request-Id", logged.rid);
    }

    const fault = faults.find((one) => (!one.method || one.method === req.method)
      && (!one.path || (typeof one.path === "string" ? one.path === url.pathname : one.path.test(url.pathname))));
    if (fault) {
      fault.count = (fault.count ?? 1) - 1;
      if (fault.count <= 0) faults.splice(faults.indexOf(fault), 1);
      if (fault.noRequestId) res.removeHeader("Pal-Request-Id");
    }
    if (fault?.reset) {
      req.socket.destroy();
      return;
    }
    if (fault?.status !== undefined) {
      req.resume();
      return send(res, fault.status, { error: { code: fault.code ?? "injected", message: fault.message ?? `Injected ${fault.status}.` } },
        fault.retryAfter !== undefined ? { "Retry-After": String(fault.retryAfter) } : {});
    }
    const redirect = redirects.get(url.pathname);
    if (redirect) {
      req.resume();
      res.writeHead(307, { Location: redirect });
      return res.end();
    }

    const auth = req.headers.authorization ?? "";
    const token = auth.startsWith("Bearer ") ? auth.slice(7) : null;
    const tokenProject = token === null ? undefined : tokens.get(token);
    if (tokenProject === undefined) {
      req.resume();
      return fail(res, 401, "unauthorised", "The token is unknown or revoked.");
    }
    const clientId = String(req.headers["pal-client-id"] ?? "");

    if (url.pathname === "/v1/hello" && req.method === "GET") {
      return send(res, 200, {
        protocol: "pal-hub",
        versions: [1],
        kinds: { down: [...DOWN_KINDS], up: [...UP_KINDS], reserved: [...RESERVED_KINDS] },
        features: ["events.stream", "events.poll", "snapshot.delta", ...(trace ? ["trace"] : [])],
        limits: { ...limits, heartbeatSeconds: heartbeatMs / 1000, longPollSeconds },
      });
    }

    const match = /^\/v1\/projects\/([^/]+)(\/.*)?$/.exec(url.pathname);
    if (!match) {
      req.resume();
      return fail(res, 404, "not_found", `Nothing is at ${url.pathname}.`);
    }
    const name = decodeURIComponent(match[1] ?? "");
    const rest = match[2] ?? "";
    const project = projects.get(name);
    if (!project) {
      req.resume();
      return fail(res, 404, "unknown_project", `No project is named ${name}.`);
    }
    if (tokenProject !== name) {
      req.resume();
      return fail(res, 403, "forbidden", "The token belongs to another project.");
    }

    if (rest === "" && req.method === "GET") {
      return send(res, 200, {
        project: { name: project.name, title: project.title },
        snapshot: project.snapshot ? { version: project.snapshot.version, digest: project.snapshot.digest } : null,
        acked: project.acks.get(clientId) ?? null,
      });
    }

    if (rest === "/events" && req.method === "GET") return events(req, res, url, project);

    if (rest === "/events" && req.method === "POST") {
      const raw = await readBody(req, res, limits.eventBytes);
      if (raw === null) return;
      const { ok, value } = parse(raw);
      logged.body = value;
      const env = /** @type {any} */ (value);
      if (!ok || !env || typeof env !== "object" || env.v !== 1 || typeof env.id !== "string" || env.id === "" || typeof env.kind !== "string"
        || typeof env.ts !== "string" || env.seq !== null || !("data" in env)) {
        return fail(res, 422, "invalid", "The body is not a ground event envelope (v 1, id, seq null, kind, ts, data).");
      }
      if (!UP_KINDS.includes(env.kind)) return fail(res, 422, "unknown_kind", `This hub does not take events of kind ${env.kind}.`);
      const key = String(req.headers["idempotency-key"] ?? env.id);
      if (key !== env.id) return fail(res, 422, "invalid", "The Idempotency-Key of an event is its id.");
      const hash = sha256(raw);
      const seen = project.received.get(env.id);
      if (seen) {
        if (seen.hash !== hash) return fail(res, 422, "idempotency_key_reused", `The event ${env.id} was sent before with another body.`);
        const about = /** @type {any} */ (seen.envelope).data?.task;
        return send(res, 200, { seq: seen.seq, state: project.tasks.get(about)?.state ?? null, duplicate: true });
      }
      // A task event names a task the hub holds and a move the task's state allows (TASK_MOVES).
      const data = env.data;
      if (!data || typeof data !== "object" || typeof data.task !== "string" || typeof data.who !== "string" || !data.event || typeof data.event.type !== "string") {
        return fail(res, 422, "invalid", "A task.event carries { task, who, event: { type, ... } }.");
      }
      const task = project.tasks.get(data.task);
      if (!task) return fail(res, 422, "unknown_task", `No task has the id ${data.task}.`);
      const next = taskMove(task.state, data.event.type);
      if (next === null) {
        const allowed = allowedTaskEvents(task.state);
        return fail(res, 409, "move_refused", `The task ${task.number} is ${task.state}: ${data.event.type} is not a move from there; allowed: ${allowed.join(", ") || "none"}.`, { state: task.state, allowed });
      }
      const seq = ++project.seq;
      project.received.set(env.id, { hash, seq, envelope: { ...env, seq } });
      const said = threadText(data.event);
      putTask(project, { ...task, state: next, thread: said ? [...task.thread, { at: env.ts, from: "ground", who: data.who, text: said }] : task.thread }, { rid: logged.rid });
      return send(res, 201, { seq, state: next });
    }

    if (rest === "/acks" && req.method === "POST") {
      const raw = await readBody(req, res, 4096);
      if (raw === null) return;
      const { ok, value } = parse(raw);
      logged.body = value;
      const seq = /** @type {any} */ (value)?.seq;
      if (!ok || !Number.isInteger(seq) || seq < 0) return fail(res, 422, "invalid", "The body is not { seq } with a whole number.");
      if (seq > project.seq) return fail(res, 422, "unknown_seq", `No event has seq ${seq} yet.`);
      const before = project.acks.get(clientId) ?? -1;
      if (seq > before) project.acks.set(clientId, seq);
      return send(res, 204, undefined);
    }

    if (rest === "/snapshot" && req.method === "PUT") {
      const raw = await readBody(req, res, limits.snapshotBytes);
      if (raw === null) return;
      const { ok, value } = parse(raw);
      const snapshot = /** @type {any} */ (value);
      if (!ok || !snapshot || typeof snapshot !== "object" || Array.isArray(snapshot)) return fail(res, 422, "invalid", "The body is not a JSON object.");
      if (snapshot.schema !== SNAPSHOT_SCHEMA) return fail(res, 422, "schema", `This hub takes snapshots of schema ${SNAPSHOT_SCHEMA}.`);
      let items;
      let digest;
      try {
        items = itemsOf(snapshot);
        digest = snapshotDigest(snapshot);
      } catch (error) {
        return fail(res, 422, "invalid", `The snapshot is not well formed: ${/** @type {Error} */ (error).message}.`);
      }
      const claimed = req.headers["pal-digest"];
      if (typeof claimed !== "string" || claimed !== digest || snapshot.digest !== digest) {
        return fail(res, 422, "digest_mismatch", "The snapshot's digest is not the one computed from its content.", { computed: digest });
      }
      if (project.snapshot?.digest === digest) {
        return send(res, 200, { version: project.snapshot.version, digest, unchanged: true });
      }
      project.snapshot = { version: ++project.version, digest, items };
      return send(res, 201, { version: project.snapshot.version, digest });
    }

    if (rest === "/snapshot/delta" && req.method === "POST") {
      const raw = await readBody(req, res, limits.snapshotBytes);
      if (raw === null) return;
      const key = req.headers["idempotency-key"];
      if (typeof key !== "string" || key === "") return fail(res, 422, "invalid", "A delta needs an Idempotency-Key header.");
      const hash = sha256(raw);
      const kept = project.keys.get(key);
      if (kept) {
        if (kept.hash !== hash) return fail(res, 422, "idempotency_key_reused", "This Idempotency-Key was used with another body.");
        return send(res, kept.status, kept.body);
      }
      const answer = delta(project, raw);
      project.keys.set(key, { hash, status: answer.status, body: answer.body });
      return send(res, answer.status, answer.body);
    }

    if (rest.startsWith("/replies/")) {
      req.resume();
      return fail(res, 404, "not_built", "Replies to a query are reserved and not built.");
    }
    req.resume();
    return fail(res, 404, "not_found", `Nothing is at ${url.pathname}.`);
  }

  /** Call 7 on the stored items. */
  function delta(/** @type {any} */ project, /** @type {Buffer} */ raw) {
    const { ok, value } = parse(raw);
    const body = /** @type {any} */ (value);
    const bad = (/** @type {string} */ message) => ({ status: 422, body: { error: { code: "invalid", message } } });
    if (!ok || !body || typeof body !== "object") return bad("The body is not a JSON object.");
    if (typeof body.base !== "string" || typeof body.digest !== "string" || !Array.isArray(body.upserts) || !Array.isArray(body.deletes)
      || !body.meta || typeof body.meta !== "object") return bad("A delta has base, digest, upserts, deletes and meta.");
    if (body.upserts.some((/** @type {any} */ one) => !one || typeof one.key !== "string" || !("value" in one))
      || body.deletes.some((/** @type {unknown} */ one) => typeof one !== "string")) return bad("Each upsert has key and value; each delete is a key.");
    if (body.upserts.length + body.deletes.length > limits.deltaItems) {
      return { status: 413, body: { error: { code: "too_large", message: `A delta holds at most ${limits.deltaItems} items.` } } };
    }
    if (!project.snapshot) return { status: 409, body: { error: { code: "base_mismatch", message: "The hub holds no snapshot.", current: null } } };
    let result;
    try {
      result = applyDelta(project.snapshot.items, body);
    } catch {
      result = { mismatch: "digest" };
    }
    if ("mismatch" in result) {
      return result.mismatch === "base"
        ? { status: 409, body: { error: { code: "base_mismatch", message: "The hub's snapshot is not the delta's base.", current: project.snapshot.digest } } }
        : { status: 409, body: { error: { code: "digest_mismatch", message: "After applying, the digest is not the delta's digest." } } };
    }
    if (result.snapshot.digest === project.snapshot.digest) {
      return { status: 200, body: { version: project.snapshot.version, digest: project.snapshot.digest, unchanged: true } };
    }
    project.snapshot = { version: ++project.version, digest: result.snapshot.digest, items: result.items };
    return { status: 201, body: { version: project.snapshot.version, digest: project.snapshot.digest } };
  }

  /** Calls 3 and 4. */
  function events(/** @type {http.IncomingMessage} */ req, /** @type {http.ServerResponse} */ res, /** @type {URL} */ url, /** @type {any} */ project) {
    const lastId = req.headers["last-event-id"];
    const afterText = typeof lastId === "string" && lastId !== "" ? lastId : url.searchParams.get("after");
    if (afterText !== null && !/^\d+$/.test(afterText)) return fail(res, 422, "invalid", "after is a whole number.");
    const after = afterText === null ? null : Number(afterText);
    if (expired(project, after)) {
      return fail(res, 410, "cursor_expired", "The hub no longer holds the events after this cursor.", { oldest: oldestOf(project) });
    }
    const wantsStream = (req.headers.accept ?? "").includes("text/event-stream");
    if (wantsStream) {
      if (buffering) {
        // Like a buffering proxy: nothing reaches the client, not even the headers.
        held.add(res);
        res.on("close", () => held.delete(res));
        return;
      }
      res.writeHead(200, { "Content-Type": "text/event-stream", "Cache-Control": "no-cache", "X-Accel-Buffering": "no", Connection: "keep-alive" });
      res.write("retry: 5000\n\n");
      for (const envelope of eventsAfter(project, after)) res.write(frame(envelope));
      project.streams.add(res);
      const beat = setInterval(() => res.write(": hb\n\n"), heartbeatMs);
      res.on("close", () => {
        clearInterval(beat);
        project.streams.delete(res);
      });
      return;
    }
    const waitText = url.searchParams.get("wait") ?? "0";
    if (!/^\d+$/.test(waitText)) return fail(res, 422, "invalid", "wait is a whole number of seconds.");
    const wait = Math.min(Number(waitText), longPollSeconds);
    const page = () => {
      const all = eventsAfter(project, after);
      const list = all.slice(0, pageSize);
      // The current state stands for the whole log so far: a client reading it whole goes on from the latest seq.
      const cursor = after === null && list.length === all.length ? project.seq : list.length > 0 ? list[list.length - 1].seq : (after ?? project.seq);
      return { events: list, cursor };
    };
    const first = page();
    if (first.events.length > 0 || wait === 0) return send(res, 200, first);
    const answer = () => {
      clearTimeout(timer);
      project.waiters.delete(wake);
      send(res, 200, page());
    };
    const wake = () => {
      if (eventsAfter(project, after).length > 0) answer();
    };
    const timer = setTimeout(answer, wait * 1000);
    project.waiters.add(wake);
    res.on("close", () => {
      clearTimeout(timer);
      project.waiters.delete(wake);
    });
  }

  const server = http.createServer((req, res) => {
    handle(req, res).catch((error) => {
      if (!res.headersSent) fail(res, 500, "internal", String(error?.message ?? error));
      else res.destroy();
    });
  });

  const listen = (/** @type {number} */ port) => new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(port, "127.0.0.1", () => {
      server.off("error", reject);
      resolve(undefined);
    });
  });
  await listen(options.port ?? 0);
  const port = /** @type {import("node:net").AddressInfo} */ (server.address()).port;
  const url = `http://127.0.0.1:${port}`;
  let running = true;

  const projectOf = (/** @type {string} */ name) => {
    const project = projects.get(name);
    if (!project) throw new Error(`the fake hub has no project ${name}`);
    return project;
  };

  /** Stops listening and drops every connection (streams end, polls fail). */
  async function stop() {
    if (!running) return;
    running = false;
    const done = new Promise((resolve) => server.close(() => resolve(undefined)));
    server.closeAllConnections();
    for (const res of held) res.destroy();
    await done;
  }

  return {
    url,
    port,
    /** Every request, in the order it came. */
    requests,
    /**
     * Appends one hub-to-ground event to a project's log and hands it to open streams and waiting polls.
     * `state: true`: part of the current state, sent first to a client that opens with no cursor.
     */
    publish(/** @type {string} */ name, /** @type {string} */ kind, /** @type {unknown} */ data, { state = false } = {}) {
      return appendEvent(projectOf(name), kind, data, state);
    },
    /**
     * Holds a task (a `pal-hub-task/1` object; `state` defaults to `sent`) and sends it down as a `task` event, as a hub
     * does when a task reaches the ground or changes. Returns the envelope.
     */
    putTask(/** @type {string} */ name, /** @type {any} */ task, /** @type {{ corr?: string, raisedBy?: string }} */ ids = {}) {
      const project = projectOf(name);
      // A further task raised by a ground `needs` event takes that event's `trace.starts` as its correlation id.
      const raised = ids.raisedBy ? /** @type {any} */ (project.received.get(ids.raisedBy)?.envelope)?.trace?.starts : undefined;
      return putTask(project, { state: "sent", thread: [], ...task }, { corr: ids.corr ?? (typeof raised === "string" ? raised : null) });
    },
    /** With `trace`: a task's correlation id, or `null`. */
    corr(/** @type {string} */ name, /** @type {string} */ id) {
      return projectOf(name).corrs.get(id) ?? null;
    },
    /**
     * A move the hub makes (TASK_MOVES with `by: "hub"`): the author answered (to `sent`, with `text` in the thread),
     * a withdrawal, a confirmation. Throws for a move the table does not allow. Returns the envelope sent down.
     */
    moveTask(/** @type {string} */ name, /** @type {string} */ id, /** @type {string} */ to, /** @type {string | null} */ text = null, who = "the author") {
      const project = projectOf(name);
      const task = project.tasks.get(id);
      if (!task) throw new Error(`the fake hub has no task ${id}`);
      if (!TASK_MOVES.some((one) => one.by === "hub" && one.from === task.state && one.to === to)) throw new Error(`the hub cannot move ${task.number} from ${task.state} to ${to}`);
      const thread = text ? [...task.thread, { at: new Date().toISOString(), from: "hub", who, text }] : task.thread;
      return putTask(project, { ...task, state: to, thread });
    },
    /** A task as the hub holds it now. */
    task(/** @type {string} */ name, /** @type {string} */ id) {
      return projectOf(name).tasks.get(id) ?? null;
    },
    /** Drops every event up to `seq` from the log; a cursor older than that then gets 410. Returns the oldest kept seq. */
    trim(/** @type {string} */ name, /** @type {number} */ seq) {
      const project = projectOf(name);
      project.log = project.log.filter((/** @type {any} */ one) => one.envelope.seq > seq);
      project.dropped = Math.max(project.dropped, seq);
      return oldestOf(project);
    },
    /** `true`: event streams get no byte, not even headers, as behind a buffering proxy. */
    buffer(/** @type {boolean} */ on) {
      buffering = on;
      if (!on) for (const res of held) res.destroy();
    },
    /** The next `count` requests matching `method` and `path` get `status` (or, with `noRequestId`, no `Pal-Request-Id`; with `reset`, a closed connection). */
    fail(/** @type {Fault} */ fault) {
      faults.push({ count: 1, ...fault });
    },
    /** A request to `path` is redirected (307) to `location`. */
    redirect(/** @type {string} */ path, /** @type {string} */ location) {
      redirects.set(path, location);
    },
    /** Ends every open event stream (the hub stays up). */
    dropStreams() {
      for (const project of projects.values()) for (const res of project.streams) res.destroy();
    },
    acked(/** @type {string} */ name, /** @type {string} */ clientId) {
      return projectOf(name).acks.get(clientId) ?? null;
    },
    snapshot(/** @type {string} */ name) {
      const held = projectOf(name).snapshot;
      return held ? { version: held.version, digest: held.digest } : null;
    },
    /** The ground events the project received, in seq order. */
    received(/** @type {string} */ name) {
      return [...projectOf(name).received.values()].sort((a, b) => a.seq - b.seq).map((one) => one.envelope);
    },
    /** How many event streams are open for a project. */
    streams(/** @type {string} */ name) {
      return projectOf(name).streams.size;
    },
    stop,
    /** Listens again on the same port, with the same state. */
    async restart() {
      if (running) return;
      await listen(port);
      running = true;
    },
    close: stop,
  };
}

/** @typedef {Awaited<ReturnType<typeof startFakeHub>>} FakeHub */

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const args = process.argv.slice(2);
  /** @type {ProjectOption[]} */
  const list = [];
  let port = 4400;
  let heartbeatMs = 15_000;
  let traced = false;
  for (let at = 0; at < args.length; at++) {
    const flag = args[at];
    const value = args[at + 1] ?? "";
    if (flag === "--trace") traced = true;
    else if (flag === "--port") port = Number(value), at++;
    else if (flag === "--heartbeat-ms") heartbeatMs = Number(value), at++;
    else if (flag === "--project") list.push({ name: value, token: "" }), at++;
    else if (flag === "--token" && list.length > 0) /** @type {ProjectOption} */ (list[list.length - 1]).token = value, at++;
    else {
      process.stderr.write(`unknown argument ${flag}\nusage: node test/fake-hub.js --port 4400 --project acme --token t0k [--project b --token t1k] [--heartbeat-ms 15000] [--trace]\n`);
      process.exit(2);
    }
  }
  if (list.length === 0) list.push({ name: "acme", token: "t0k" });
  if (list.some((one) => one.token === "")) {
    process.stderr.write("each --project needs a --token after it\n");
    process.exit(2);
  }
  const hub = await startFakeHub({ port, projects: list, heartbeatMs, trace: traced });
  process.stdout.write(`${hub.url}\n`);
  const stop = () => void hub.close().then(() => process.exit(0));
  process.on("SIGINT", stop);
  process.on("SIGTERM", stop);
}
