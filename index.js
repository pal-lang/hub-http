// @ts-check
/**
 * The http hub plugin (hub contract 1): speaks protocol version 1 of `docs/protocol.md` over HTTPS with global `fetch`.
 * Hub to ground: a server-sent event stream read from the fetch body, with long polling as the fallback. Ground to
 * hub: plain requests. It contacts nothing at import time, in `describe` or in `link`; it never writes a file; after
 * `close()` it holds no socket and no timer.
 */
import { gzip } from "node:zlib";
import { promisify } from "node:util";
import { HubError, isHubError, ulid } from "@pal-lang/sdk/hub";
import manifest from "./package.json" with { type: "json" };

/** @typedef {import("@pal-lang/sdk/hub").HubSpec} HubSpec */
/** @typedef {import("@pal-lang/sdk/hub").HubSettings} HubSettings */
/** @typedef {import("@pal-lang/sdk/hub").HubHost} HubHost */
/** @typedef {import("@pal-lang/sdk/hub").HubLink} HubLink */
/** @typedef {import("@pal-lang/sdk/hub").HubInfo} HubInfo */
/** @typedef {import("@pal-lang/sdk/hub").HubCapabilities} HubCapabilities */
/** @typedef {import("@pal-lang/sdk/hub").HubEvent} HubEvent */
/** @typedef {import("@pal-lang/sdk/hub").HubConnection} HubConnection */
/** @typedef {import("@pal-lang/sdk/hub").CloseReason} CloseReason */
/** @typedef {import("@pal-lang/sdk/hub").OpenFrom} OpenFrom */
/** @typedef {import("@pal-lang/sdk/hub").SnapshotSync} SnapshotSync */
/** @typedef {import("@pal-lang/sdk/hub").SyncResult} SyncResult */
/** @typedef {import("@pal-lang/sdk/hub").GroundEvent} GroundEvent */
/** @typedef {import("@pal-lang/sdk/hub").SendResult} SendResult */
/** @typedef {import("@pal-lang/sdk/hub").HubCall} HubCall */
/** @typedef {import("@pal-lang/sdk/hub").HubExchange} HubExchange */

const gzipAsync = promisify(gzip);

export const VERSION = manifest.version;
/** The largest answer body the plugin reads. */
export const MAX_BODY_BYTES = 5 * 1024 * 1024;
const DEFAULT_TIMEOUT_MS = 10_000;
/** Used until the hub's `hello` says otherwise. */
const DEFAULT_HEARTBEAT_SECONDS = 15;
const DEFAULT_LONG_POLL_SECONDS = 30;
/** After the stream fell back to long polling, an `open` tries the stream again only this much later. */
const STREAM_RETRY_AFTER_MS = 30 * 60 * 1000;
/** Acknowledgements are sent at most this far apart. */
const ACK_EVERY_MS = 1000;
/** The last acknowledgement on close waits at most this long. */
const FINAL_ACK_MS = 2000;
/** Retries of one request (429, 5xx, 409 in progress), with `Retry-After` or a jittered backoff from 1 s. */
const RETRIES = 3;
/** A `Retry-After` longer than this is not waited for inside one call: the error carries it instead. */
const LONGEST_WAIT_MS = 60_000;
const REDIRECTS = 3;

const PROXY_NOTE = "behind a company proxy, run with NODE_USE_ENV_PROXY=1";

const topic = `# hub/http

Keeps a project's decision snapshot on a hub over HTTPS and hears back from it.

- Ground to hub: plain requests (the whole snapshot gzip-compressed, or only what changed; one event per request).
- Hub to ground: a server-sent event stream, or long polling when the stream is buffered on the way.
- The protocol a hub must speak is \`docs/protocol.md\` of this package; \`@pal-lang/hub-http/testing\` checks a hub against it.

Settings in \`pal-hub.toml\`: \`use = "http"\`, \`url\` (the hub's address, \`https://\`), \`project\` (the hub's name for
this project). The token comes from \`.pal/hub.toml\` or \`PAL_HUB_TOKEN\` and travels only in the \`Authorization\` header.

Options (\`[options]\`):

- \`timeout_ms\` (default 10000): how long one request may take.
- \`stream\` (\`"auto"\`, default, or \`"poll"\`): \`"poll"\` never tries the event stream and uses long polling only.

Behind a company proxy run \`pal-cli\` with \`NODE_USE_ENV_PROXY=1\`: Node then honours \`HTTPS_PROXY\` and \`NO_PROXY\`.
`;

/** @param {HubSettings} settings */
function optionsOf(settings) {
  const options = settings.options ?? {};
  let timeoutMs = DEFAULT_TIMEOUT_MS;
  if (options.timeout_ms !== undefined) {
    const value = Number(options.timeout_ms);
    if (!Number.isFinite(value) || value <= 0) {
      throw new HubError("invalid", `The option timeout_ms is ${JSON.stringify(options.timeout_ms)}, not a positive number of milliseconds.`,
        "Set timeout_ms under [options] in pal-hub.toml to a positive number, such as 10000, or remove it.");
    }
    timeoutMs = value;
  }
  const stream = options.stream === undefined ? "auto" : String(options.stream);
  if (stream !== "auto" && stream !== "poll") {
    throw new HubError("invalid", `The option stream is ${JSON.stringify(options.stream)}, not "auto" or "poll".`,
      "Set stream under [options] in pal-hub.toml to \"auto\" or \"poll\", or remove it.");
  }
  return { timeoutMs, stream };
}

const sleep = (/** @type {number} */ ms) => new Promise((resolve) => setTimeout(resolve, ms));

/** `Retry-After` in milliseconds: seconds or an HTTP date; `null` when absent or unreadable. */
function retryAfterOf(/** @type {Headers} */ headers) {
  const value = headers.get("retry-after");
  if (value === null || value.trim() === "") return null;
  if (/^\d+(\.\d+)?$/.test(value.trim())) return Math.round(Number(value) * 1000);
  const at = Date.parse(value);
  return Number.isNaN(at) ? null : Math.max(0, at - Date.now());
}

/** The wait before retry `attempt` (0-based): between half and the whole of 1 s, 2 s, 4 s. */
const backoff = (/** @type {number} */ attempt) => {
  const step = 1000 * 2 ** attempt;
  return step / 2 + Math.random() * (step / 2);
};

/** The hub's `{ error: { code, message } }`, or an empty one. */
function errorOf(/** @type {unknown} */ body) {
  const error = body && typeof body === "object" ? /** @type {{ error?: unknown }} */ (body).error : undefined;
  if (!error || typeof error !== "object") return { code: "", message: "", raw: /** @type {Record<string, unknown>} */ ({}) };
  const raw = /** @type {Record<string, unknown>} */ (error);
  return { code: typeof raw.code === "string" ? raw.code : "", message: typeof raw.message === "string" ? raw.message : "", raw };
}

/** Reads a body up to `MAX_BODY_BYTES`; JSON when it parses, else `null`. */
async function readBody(/** @type {Response} */ response) {
  const length = Number(response.headers.get("content-length") ?? "0");
  if (length > MAX_BODY_BYTES) {
    await response.body?.cancel().catch(() => {});
    throw new HubError("invalid", `The hub answered with ${length} bytes, more than the 5 MB this plugin reads.`,
      "Check that the address in pal-hub.toml is a hub that speaks this protocol.");
  }
  if (!response.body) return { text: "", json: null };
  const reader = response.body.getReader();
  /** @type {Uint8Array[]} */
  const chunks = [];
  let size = 0;
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    size += value.byteLength;
    if (size > MAX_BODY_BYTES) {
      await reader.cancel().catch(() => {});
      throw new HubError("invalid", "The hub's answer is larger than the 5 MB this plugin reads.",
        "Check that the address in pal-hub.toml is a hub that speaks this protocol.");
    }
    chunks.push(value);
  }
  const text = Buffer.concat(chunks).toString("utf8");
  let json = null;
  try {
    json = text === "" ? null : JSON.parse(text);
  } catch {
    json = null;
  }
  return { text, json };
}

/**
 * The `HubError` for a refused answer. `where` names what was asked, for the message.
 * @param {number} status
 * @param {unknown} body
 * @param {{ project: string, url: string, where: string, retryAfterMs: number | null }} context
 */
function errorFor(status, body, context) {
  const { code, message } = errorOf(body);
  const said = message ? ` The hub says: ${message}` : "";
  const { project, url, where, retryAfterMs } = context;
  if (status === 401) {
    return new HubError("unauthorised", `The hub at ${url} refused the token (401).${said}`,
      "The token is unknown or revoked: put the project's current token in .pal/hub.toml or PAL_HUB_TOKEN.");
  }
  if (status === 403) {
    return new HubError("forbidden", `The token is not one of project ${project} on the hub at ${url} (403).${said}`,
      "The token belongs to another project: use this project's token, or correct project in pal-hub.toml.");
  }
  if (status === 404 && (code === "unknown_project" || where === "project")) {
    return new HubError("unknown project", `The hub at ${url} has no project named ${project} (404).${said}`,
      "Correct project in pal-hub.toml, or create the project on the hub first.");
  }
  if (status === 404) {
    return new HubError("refused", `The hub at ${url} does not know ${where} (404).${said}`,
      "Check that url in pal-hub.toml is the hub's address: it must answer GET /v1/hello.");
  }
  if (status === 409) {
    return new HubError("conflict", `The hub refused ${where} as it stands (409${code ? `, ${code}` : ""}).${said}`,
      "Read the hub's message, then sync again.");
  }
  if (status === 410) {
    const oldest = errorOf(body).raw.oldest;
    return new HubError("cursor expired", `The hub no longer holds the events after the stored cursor${typeof oldest === "number" ? ` (its oldest is ${oldest})` : ""}.${said}`,
      "Open again from the hub's current state.");
  }
  if (status === 413) {
    return new HubError("too large", `The hub refused ${where} as too large (413).${said}`,
      "Ask whoever runs the hub to raise its limit, or send less (fewer or shorter notes and decisions).");
  }
  if (status === 422 || status === 400) {
    return new HubError("invalid", `The hub refused ${where} as invalid (${status}${code ? `, ${code}` : ""}).${said}`,
      "Update pal-cli and this plugin, or the hub, so both speak the same version of the protocol.");
  }
  if (status === 429 || status >= 500) {
    return new HubError("unreachable", `The hub at ${url} is busy or failing (${status}).${said}`,
      "Try again later; if it lasts, ask whoever runs the hub.", retryAfterMs);
  }
  return new HubError("refused", `The hub refused ${where} (${status}${code ? `, ${code}` : ""}).${said}`,
    "Read the hub's message; if it is unclear, ask whoever runs the hub.");
}

const unreachable = (/** @type {string} */ url, /** @type {string} */ detail) => new HubError("unreachable",
  `The hub at ${url} could not be reached: ${detail}.`,
  `Check url in pal-hub.toml and the network (${PROXY_NOTE}), then try again.`);

/**
 * A request that failed after the hub had already answered this link (`answeredAt`, ISO): what is known, said as it is.
 * The hub was reached; this one request broke off. Still `unreachable`, so the caller keeps and retries as for any
 * network fault.
 */
const brokeOff = (/** @type {string} */ url, /** @type {string} */ request, /** @type {string} */ detail, /** @type {string} */ answeredAt, /** @type {Date} */ now) => new HubError("unreachable",
  `The hub at ${url} answered earlier (last at ${localTime(answeredAt, now)}), then ${request} broke off: ${detail}.`,
  "Try again; if it keeps breaking off, ask whoever runs the hub.");

/** A time as pal-cli shows one on the terminal: local `HH:MM:SS`, the local date before it only when not today. */
function localTime(/** @type {string} */ iso, /** @type {Date} */ now) {
  const at = new Date(iso);
  const pad = (/** @type {number} */ n) => String(n).padStart(2, "0");
  const day = (/** @type {Date} */ d) => `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}`;
  const time = `${pad(at.getHours())}:${pad(at.getMinutes())}:${pad(at.getSeconds())}`;
  return day(at) === day(now) ? time : `${day(at)} ${time}`;
}

/** A short reason from a failed fetch. */
function failureOf(/** @type {unknown} */ error) {
  if (!(error instanceof Error)) return String(error);
  const cause = /** @type {{ cause?: { code?: string, message?: string } }} */ (error).cause;
  // The code once: Node's message often holds it already ("connect ECONNREFUSED 127.0.0.1:4400").
  if (cause && (cause.code || cause.message)) return cause.code && cause.message?.includes(cause.code) ? cause.message : [cause.code, cause.message].filter(Boolean).join(" ");
  return error.message;
}

/** Whether a 409 means the hub still handles the first request with this key. */
const inProgress = (/** @type {number} */ status, /** @type {unknown} */ body) => status === 409 && errorOf(body).code === "in_progress";
const retryable = (/** @type {number} */ status) => status === 429 || status === 500 || status === 502 || status === 503 || status === 504;

/** A request id as the protocol takes it (section 1): 8 to 64 letters, digits, `_` or `-`. */
const wellFormedId = (/** @type {unknown} */ id) => typeof id === "string" && /^[0-9A-Za-z_-]{8,64}$/.test(id);

/** The size of a request body in bytes, 0 for none. */
const sizeOf = (/** @type {Uint8Array | string | undefined} */ body) => (body === undefined ? 0 : typeof body === "string" ? Buffer.byteLength(body) : body.byteLength);

/**
 * One exchange's ids and report: with a `HubCall`, a new request id sent as `Pal-Request-Id` beside the call's
 * `Pal-Correlation-Id`, and one report to core when the exchange ends. Without one, no header and no report.
 * @param {HubCall | undefined} call
 * @param {string} what the method and the path with its query
 * @param {number} attempt
 * @param {number | null} sentBytes
 */
function exchangeOf(call, what, attempt, sentBytes) {
  const rid = call ? ulid() : "";
  const at = new Date();
  const started = performance.now();
  /** @type {{ headers: Record<string, string>, failNote: () => string | null, report: (outcome: string, more?: { response?: Response | null, receivedBytes?: number | null, note?: string | null }) => void }} */
  const one = {
    headers: call && wellFormedId(call.corr) ? { "Pal-Request-Id": rid, "Pal-Correlation-Id": call.corr } : call ? { "Pal-Request-Id": rid } : {},
    failNote: () => null,
    report(outcome, more = {}) {
      if (!call || typeof call.report !== "function") return;
      const response = more.response ?? null;
      const hubRid = response?.headers.get("pal-request-id") ?? null;
      const date = response?.headers.get("date") ?? null;
      const hubAt = date !== null && !Number.isNaN(Date.parse(date)) ? new Date(Date.parse(date)).toISOString() : null;
      try {
        call.report({
          rid, what, at: at.toISOString(), ms: Math.round((performance.now() - started) * 10) / 10, outcome, attempt, sentBytes,
          receivedBytes: more.receivedBytes ?? null, hubRid: hubRid !== null && wellFormedId(hubRid) ? hubRid : null, hubAt, note: more.note ?? null,
        });
      } catch {
        // Core's sink never throws; a sink that does is not the wire's concern.
      }
    },
  };
  return one;
}

/** @type {HubSpec} */
const spec = {
  id: "http",
  topic,
  describe(settings) {
    return {
      address: settings.url,
      sends: [
        `The project's decision snapshot is sent to ${settings.url}${settings.url.startsWith("https:") ? " over HTTPS" : " over plain HTTP (only on this machine)"}, as project ${settings.project}, with the project's token.`,
        "Answers from the hub (its events, such as tasks) come back over the same address, and this project's replies are posted to it.",
        "Sends a request id and a correlation id with every request (random labels; they name no person and no file).",
      ],
    };
  },
  link(settings, host) {
    return makeLink(settings, host);
  },
};

export default spec;

/**
 * @param {HubSettings} settings
 * @param {HubHost} host
 * @returns {HubLink}
 */
function makeLink(settings, host) {
  const { timeoutMs, stream: streamOption } = optionsOf(settings);
  const base = `${settings.url}/v1`;
  const origin = new URL(settings.url).origin;
  const projectPath = `/projects/${encodeURIComponent(settings.project)}`;
  /** @type {HubCapabilities | null} */
  let capabilities = null;
  /** When the stream last fell back to long polling (host clock, ms). */
  let pollSince = Number.NEGATIVE_INFINITY;
  /** When the hub last answered a request of this link (ISO), whatever the status; `null` before its first answer. */
  /** @type {string | null} */
  let answeredAt = null;
  /** The error for a request that got no answer: `brokeOff` once the hub has answered this link, else unreachable. */
  const noAnswer = (/** @type {string} */ request, /** @type {string} */ detail) =>
    answeredAt === null ? unreachable(settings.url, detail) : brokeOff(settings.url, request, detail, answeredAt, host.now());

  /** @param {Record<string, string>} [extra] */
  const headersOf = (extra = {}) => {
    /** @type {Record<string, string>} */
    const headers = {
      "Pal-Client": `pal-cli/${host.cliVersion} @pal-lang/hub-http/${VERSION}`,
      "Pal-Client-Id": host.clientId,
      ...extra,
    };
    if (settings.token !== null && settings.token !== undefined && settings.token !== "") headers.Authorization = `Bearer ${settings.token}`;
    return headers;
  };

  /**
   * One HTTP exchange: follows a redirect only within the hub's own origin; times out after `limitMs`.
   * Returns the response with its headers; the body is still unread.
   * @param {string} method
   * @param {string} path
   * With `init.call`, the request carries the ids and the exchange is reported when it ends; the caller reports a
   * success itself (it reads the body), `exchange` a failure.
   * @param {{ headers?: Record<string, string>, body?: Uint8Array | string, limitMs?: number | null, signal?: AbortSignal, call?: HubCall, attempt?: number, failNote?: () => string | null }} [init]
   */
  async function exchange(method, path, init = {}) {
    let target = `${base}${path}`;
    const traced = exchangeOf(init.call, `${method} ${new URL(target).pathname}${new URL(target).search}`, init.attempt ?? 1, init.body === undefined ? 0 : sizeOf(init.body));
    if (init.failNote) traced.failNote = init.failNote;
    const controller = new AbortController();
    /** @type {NodeJS.Timeout | undefined} */
    let timer;
    const onAbort = () => controller.abort(init.signal?.reason);
    if (init.signal) {
      if (init.signal.aborted) controller.abort(init.signal.reason);
      else init.signal.addEventListener("abort", onAbort, { once: true });
    }
    if (init.limitMs !== null) timer = setTimeout(() => controller.abort(new Error("timed out")), init.limitMs ?? timeoutMs);
    const release = () => {
      clearTimeout(timer);
      init.signal?.removeEventListener("abort", onAbort);
    };
    try {
      for (let hop = 0; ; hop++) {
        const response = await fetch(target, {
          method,
          headers: headersOf({ ...init.headers, ...traced.headers }),
          body: /** @type {BodyInit | undefined} */ (init.body),
          redirect: "manual",
          signal: controller.signal,
        });
        answeredAt = host.now().toISOString();
        if (response.status >= 300 && response.status < 400 && response.headers.has("location")) {
          await response.body?.cancel().catch(() => {});
          const next = new URL(/** @type {string} */ (response.headers.get("location")), target);
          if (next.origin !== origin) {
            throw new HubError("refused", `The hub at ${settings.url} redirected to another host (${next.origin}); the token is not sent there.`,
              "Put the hub's real address in url of pal-hub.toml.");
          }
          const keepsMethod = response.status === 307 || response.status === 308;
          if (hop >= REDIRECTS || (!keepsMethod && method !== "GET")) {
            throw new HubError("refused", `The hub at ${settings.url} redirected ${method} ${path} (${response.status}).`,
              "Put the hub's real address in url of pal-hub.toml.");
          }
          target = next.href;
          continue;
        }
        return { response, release, controller, traced };
      }
    } catch (error) {
      release();
      const outcome = isHubError(error) ? "redirect refused" : init.signal?.aborted ? "aborted" : controller.signal.aborted ? "timeout" : "network";
      traced.report(outcome, { note: traced.failNote() });
      if (isHubError(error)) throw error;
      if (init.signal?.aborted) throw error;
      const reason = controller.signal.aborted ? `no answer within ${init.limitMs ?? timeoutMs} ms` : failureOf(error);
      throw noAnswer(`${method} /v1${path}`, reason);
    }
  }

  /** Reports an exchange whose answer was read: its status, the bytes read and the hub's error code when it gave one. */
  const reportRead = (/** @type {ReturnType<typeof exchangeOf>} */ traced, /** @type {Response} */ response, /** @type {{ text: string, json: unknown } | null} */ read, /** @type {string | null} */ note = null) =>
    traced.report(String(response.status), { response, receivedBytes: read ? Buffer.byteLength(read.text) : null, note: note ?? (response.ok ? null : errorOf(read?.json).code || null) });

  /**
   * A request and its whole answer, with retries of 429, 5xx and 409 in progress.
   * @param {string} method
   * @param {string} path
   * @param {{ headers?: Record<string, string>, body?: Uint8Array | string, where: string, ok?: (status: number, json: unknown) => boolean, call?: HubCall }} init
   */
  async function call(method, path, init) {
    for (let attempt = 0; ; attempt++) {
      const { response, release, traced } = await exchange(method, path, { headers: { Accept: "application/json", ...init.headers }, body: init.body, call: init.call, attempt: attempt + 1 });
      let read;
      try {
        read = await readBody(response);
      } catch (error) {
        reportRead(traced, response, null, isHubError(error) ? "answer too large" : "answer broke off");
        if (isHubError(error)) throw error;
        throw new HubError("unreachable", `The hub at ${settings.url} began its answer to ${method} /v1${path}, then the answer broke off: ${failureOf(error)}.`,
          "Try again; if it keeps breaking off, ask whoever runs the hub.");
      } finally {
        release();
      }
      reportRead(traced, response, read);
      const status = response.status;
      if (status >= 200 && status < 300) return { status, json: read.json };
      if (init.ok?.(status, read.json)) return { status, json: read.json };
      const retryAfterMs = retryAfterOf(response.headers);
      if ((retryable(status) || inProgress(status, read.json)) && attempt < RETRIES) {
        const wait = Math.max(retryAfterMs ?? 0, retryAfterMs === null ? backoff(attempt) : 0);
        if (wait <= LONGEST_WAIT_MS) {
          await sleep(wait);
          continue;
        }
      }
      throw errorFor(status, read.json, { project: settings.project, url: settings.url, where: init.where, retryAfterMs });
    }
  }

  const invalidAnswer = (/** @type {string} */ what) => new HubError("invalid", `The hub's answer to ${what} is not what protocol version 1 describes.`,
    "Check that url in pal-hub.toml is a hub that speaks protocol version 1 of @pal-lang/hub-http.");

  /** `GET /v1/hello` as `HubCapabilities`. */
  async function hello(/** @type {HubCall | undefined} */ traced) {
    const { json } = await call("GET", "/hello", { where: "/v1/hello", call: traced });
    const body = /** @type {any} */ (json);
    if (!body || typeof body !== "object" || body.protocol !== "pal-hub" || !Array.isArray(body.versions)) throw invalidAnswer("GET /v1/hello");
    if (!body.versions.includes(1)) {
      throw new HubError("refused", `The hub at ${settings.url} speaks protocol versions ${body.versions.join(", ")}, not 1.`,
        "Update pal-cli and this plugin, or ask whoever runs the hub for version 1.");
    }
    const kinds = body.kinds && typeof body.kinds === "object" ? body.kinds : {};
    const limits = body.limits && typeof body.limits === "object" ? body.limits : {};
    const num = (/** @type {unknown} */ value, /** @type {number} */ fallback) => (typeof value === "number" && Number.isFinite(value) && value >= 0 ? value : fallback);
    const list = (/** @type {unknown} */ value) => (Array.isArray(value) ? value.filter((one) => typeof one === "string") : []);
    /** @type {HubCapabilities} */
    const caps = {
      versions: body.versions.filter((/** @type {unknown} */ one) => typeof one === "number"),
      down: list(kinds.down),
      up: list(kinds.up),
      reserved: list(kinds.reserved),
      features: list(body.features),
      limits: {
        snapshotBytes: num(limits.snapshotBytes, 0),
        deltaItems: num(limits.deltaItems, 0),
        eventBytes: num(limits.eventBytes, 0),
        heartbeatSeconds: num(limits.heartbeatSeconds, DEFAULT_HEARTBEAT_SECONDS) || DEFAULT_HEARTBEAT_SECONDS,
        longPollSeconds: num(limits.longPollSeconds, DEFAULT_LONG_POLL_SECONDS),
        logDays: num(limits.logDays, 0),
      },
    };
    capabilities = caps;
    return caps;
  }

  /** @param {HubCall} [traced] @returns {Promise<HubInfo>} */
  async function check(traced) {
    const caps = await hello(traced);
    const { json } = await call("GET", projectPath, { where: "project", call: traced });
    const body = /** @type {any} */ (json);
    if (!body || typeof body !== "object" || !body.project || typeof body.project !== "object") throw invalidAnswer(`GET /v1${projectPath}`);
    const snapshot = body.snapshot && typeof body.snapshot === "object" && typeof body.snapshot.version === "number" && typeof body.snapshot.digest === "string"
      ? { version: body.snapshot.version, digest: body.snapshot.digest } : null;
    return {
      project: { name: String(body.project.name ?? settings.project), title: String(body.project.title ?? body.project.name ?? settings.project) },
      snapshot,
      acked: typeof body.acked === "number" ? body.acked : null,
      capabilities: caps,
    };
  }

  /** @param {any} json @param {"delta" | "whole"} how @param {number} status @returns {SyncResult} */
  function syncResultOf(json, how, status) {
    if (!json || typeof json.version !== "number" || typeof json.digest !== "string") throw invalidAnswer(how === "delta" ? "the snapshot delta" : "the snapshot");
    const unchanged = json.unchanged === true || (how === "whole" && status === 200);
    return {
      version: json.version,
      digest: json.digest,
      unchanged,
      sent: unchanged ? "nothing" : how,
      url: typeof json.url === "string" ? json.url : null,
    };
  }

  /** @param {SnapshotSync} change @param {HubCall} [traced] @returns {Promise<SyncResult>} */
  async function sync(change, traced) {
    if (change.delta) {
      const key = ulid(host.now().getTime());
      const { status, json } = await call("POST", `${projectPath}/snapshot/delta`, {
        headers: { "Content-Type": "application/json", "Idempotency-Key": key },
        body: JSON.stringify(change.delta),
        where: "the snapshot delta",
        ok: (code, body) => code === 409 && ["base_mismatch", "digest_mismatch"].includes(errorOf(body).code),
        call: traced,
      });
      if (status !== 409) return syncResultOf(json, "delta", status);
    }
    const body = await gzipAsync(Buffer.from(JSON.stringify(change.snapshot), "utf8"));
    const { status, json } = await call("PUT", `${projectPath}/snapshot`, {
      headers: { "Content-Type": "application/json", "Content-Encoding": "gzip", "Pal-Digest": change.snapshot.digest },
      body,
      where: "the snapshot",
      call: traced,
    });
    return syncResultOf(json, "whole", status);
  }

  /** @param {GroundEvent} event @param {HubCall} [traced] @returns {Promise<SendResult>} */
  async function send(event, traced) {
    const { status, json } = await call("POST", `${projectPath}/events`, {
      headers: { "Content-Type": "application/json", "Idempotency-Key": event.id },
      body: JSON.stringify(event),
      where: `the event ${event.id}`,
      call: traced,
    });
    const body = /** @type {any} */ (json) ?? {};
    return { duplicate: body.duplicate === true || status === 200, state: typeof body.state === "string" ? body.state : null };
  }

  /**
   * @param {OpenFrom} from
   * @param {(event: HubEvent) => Promise<void>} onEvent
   * @param {HubCall} [traced]
   * @returns {HubConnection}
   */
  function open(from, onEvent, traced) {
    /** @type {(reason: CloseReason) => void} */
    let resolveClosed = () => {};
    /** @type {Promise<CloseReason>} */
    const closed = new Promise((resolve) => { resolveClosed = resolve; });
    /** Resolves when the hub first answers the events request: the channel is up. */
    let markOpened = () => {};
    /** @type {Promise<void>} */
    const opened = new Promise((resolve) => { markOpened = () => resolve(); });
    let ending = false;
    let cursor = from.after;
    /** The current request; aborted on close. */
    let current = new AbortController();
    /** The highest seq handed over and resolved, and the highest the hub was told. */
    let resolvedSeq = /** @type {number | null} */ (null);
    let ackedSeq = /** @type {number | null} */ (from.after);
    let lastAckAt = 0;
    /** @type {NodeJS.Timeout | undefined} */
    let ackTimer;
    /** @type {Promise<void> | null} */
    let ackInFlight = null;

    async function postAck(/** @type {number} */ limitMs) {
      if (resolvedSeq === null || (ackedSeq !== null && resolvedSeq <= ackedSeq)) return;
      const seq = resolvedSeq;
      lastAckAt = Date.now();
      try {
        const { response, release, traced: one } = await exchange("POST", `${projectPath}/acks`, {
          headers: { "Content-Type": "application/json", Accept: "application/json" },
          body: JSON.stringify({ seq }),
          limitMs,
          call: traced,
        });
        await response.body?.cancel().catch(() => {});
        release();
        one.report(String(response.status), { response, receivedBytes: 0 });
        if (response.ok && (ackedSeq === null || seq > ackedSeq)) ackedSeq = seq;
      } catch {
        // The next acknowledgement carries a higher seq; a lost one costs a repeat delivery, which core skips.
      }
    }

    function scheduleAck() {
      if (ending || ackTimer || ackInFlight) return;
      const wait = Math.max(0, lastAckAt + ACK_EVERY_MS - Date.now());
      ackTimer = setTimeout(() => {
        ackTimer = undefined;
        if (ending) return;
        ackInFlight = postAck(timeoutMs).finally(() => {
          ackInFlight = null;
          if (resolvedSeq !== null && (ackedSeq === null || resolvedSeq > ackedSeq)) scheduleAck();
        });
      }, wait);
    }

    /** Ends the connection once: stops every timer and request, sends the last acknowledgement, settles `closed`. */
    async function finish(/** @type {CloseReason} */ reason) {
      if (ending) return;
      ending = true;
      clearTimeout(ackTimer);
      ackTimer = undefined;
      current.abort(new Error("closed"));
      if (ackInFlight) await ackInFlight;
      if (reason.kind !== "refused") await postAck(FINAL_ACK_MS);
      resolveClosed(reason);
    }

    /** Hands one event over, in seq order; skips one already handed over. */
    async function deliver(/** @type {any} */ envelope, /** @type {number | null} */ seqFromId) {
      if (!envelope || typeof envelope !== "object") return;
      const seq = typeof envelope.seq === "number" ? envelope.seq : seqFromId;
      if (seq === null || !Number.isFinite(seq)) return;
      if (cursor !== null && seq <= cursor) return;
      const event = /** @type {HubEvent} */ (envelope.seq === seq ? envelope : { ...envelope, seq });
      await onEvent(event);
      cursor = seq;
      resolvedSeq = seq;
      scheduleAck();
    }

    /** What ends a connection when a request fails. */
    function reasonOf(/** @type {unknown} */ error) {
      if (isHubError(error)) {
        if (error.kind === "unreachable" || error.kind === "conflict") return /** @type {CloseReason} */ ({ kind: "lost", detail: error.message, retryAfterMs: error.retryAfterMs });
        if (error.kind === "cursor expired") return /** @type {CloseReason} */ ({ kind: "cursor expired", oldest: null });
        return /** @type {CloseReason} */ ({ kind: "refused", error });
      }
      return /** @type {CloseReason} */ ({ kind: "lost", detail: failureOf(error), retryAfterMs: null });
    }

    /** The close reason for a refused events request, or `null` when it succeeded; a refusal is reported. */
    async function refusalOf(/** @type {Response} */ response, /** @type {ReturnType<typeof exchangeOf>} */ one) {
      if (response.ok) return null;
      let json = null;
      /** @type {{ text: string, json: unknown } | null} */
      let read = null;
      try {
        read = await readBody(response);
        json = read.json;
      } catch {
        json = null;
      }
      reportRead(one, response, read);
      if (response.status === 410) {
        const oldest = errorOf(json).raw.oldest;
        return /** @type {CloseReason} */ ({ kind: "cursor expired", oldest: typeof oldest === "number" ? oldest : null });
      }
      const error = errorFor(response.status, json, { project: settings.project, url: settings.url, where: "the events", retryAfterMs: retryAfterOf(response.headers) });
      return reasonOf(error);
    }

    const query = (/** @type {Record<string, string | number | null>} */ params) => {
      const search = new URLSearchParams();
      for (const [key, value] of Object.entries(params)) if (value !== null) search.set(key, String(value));
      const text = search.toString();
      return text ? `?${text}` : "";
    };

    /** Long polling (call 4) until closed; `drain`: `wait=0` until a page comes back empty. */
    async function poll(/** @type {HubCapabilities} */ caps) {
      const waitSeconds = from.mode === "drain" ? 0 : Math.max(0, Math.min(DEFAULT_LONG_POLL_SECONDS, Math.floor(caps.limits.longPollSeconds)));
      for (;;) {
        if (ending) return null;
        current = new AbortController();
        const { response, release, traced: one } = await exchange("GET", `${projectPath}/events${query({ after: cursor, wait: waitSeconds })}`, {
          headers: { Accept: "application/json" },
          limitMs: waitSeconds * 1000 + timeoutMs,
          signal: current.signal,
          call: traced,
        });
        let page;
        try {
          const refused = await refusalOf(response, one);
          if (refused) return refused;
          markOpened();
          let read = null;
          try {
            read = await readBody(response);
          } finally {
            reportRead(one, response, read, read ? null : "answer broke off");
          }
          page = read.json;
        } finally {
          release();
        }
        const body = /** @type {any} */ (page);
        if (!body || !Array.isArray(body.events)) throw invalidAnswer("GET events");
        const events = [...body.events].filter((one) => one && typeof one.seq === "number").sort((a, b) => a.seq - b.seq);
        for (const envelope of events) {
          if (ending) return null;
          await deliver(envelope, null);
        }
        if (!ending && typeof body.cursor === "number" && (cursor === null || body.cursor > cursor) && events.length === 0) cursor = body.cursor;
        if (events.length === 0 && from.mode === "drain") return /** @type {CloseReason} */ ({ kind: "closed" });
      }
    }

    /**
     * The event stream (call 3). Returns a close reason, or `"poll"` when no byte came within twice the heartbeat.
     * @returns {Promise<CloseReason | "poll" | null>}
     */
    async function stream(/** @type {HubCapabilities} */ caps) {
      const quietMs = 2 * caps.limits.heartbeatSeconds * 1000;
      current = new AbortController();
      const controller = current;
      let quiet = false;
      /** @type {NodeJS.Timeout | undefined} */
      let watchdog;
      const arm = () => {
        clearTimeout(watchdog);
        watchdog = setTimeout(() => { quiet = true; controller.abort(new Error("quiet")); }, quietMs);
      };
      const disarm = () => clearTimeout(watchdog);
      arm();
      /** @type {Record<string, string>} */
      const headers = { Accept: "text/event-stream", "Cache-Control": "no-cache" };
      if (cursor !== null) headers["Last-Event-ID"] = String(cursor);
      let retryMs = /** @type {number | null} */ (null);
      let release = () => {};
      /** The stream's exchange, reported when the hub answered and again when it ended (the same request id). */
      /** @type {{ one: ReturnType<typeof exchangeOf>, response: Response } | null} */
      let live = null;
      let received = 0;
      /** @param {string} note */
      const ended = (note) => {
        if (live) live.one.report(String(live.response.status), { response: live.response, receivedBytes: received, note });
        live = null;
      };
      try {
        const opened = await exchange("GET", `${projectPath}/events${query({ after: cursor })}`, { headers, limitMs: null, signal: controller.signal, call: traced,
          failNote: () => (quiet ? "fell back to polling" : null) });
        release = opened.release;
        const response = opened.response;
        const refused = await refusalOf(response, opened.traced);
        if (refused) return refused;
        if (!(response.headers.get("content-type") ?? "").startsWith("text/event-stream") || !response.body) {
          await response.body?.cancel().catch(() => {});
          reportRead(opened.traced, response, null, "fell back to polling");
          return "poll";
        }
        opened.traced.report(String(response.status), { response, receivedBytes: 0, note: "stream open" });
        live = { one: opened.traced, response };
        arm();
        markOpened();
        const reader = response.body.pipeThrough(new TextDecoderStream()).getReader();
        let buffer = "";
        /** One event being read: its fields. */
        let id = /** @type {string | null} */ (null);
        let data = /** @type {string[]} */ ([]);
        for (;;) {
          const { done, value } = await reader.read();
          if (done) break;
          arm();
          received += Buffer.byteLength(value);
          buffer += value;
          // Lines end with CRLF, LF or CR; a CR at the very end may be the first half of a CRLF, so it waits.
          for (;;) {
            const match = /\r\n|\n|\r(?!$)/.exec(buffer);
            if (!match) break;
            const line = buffer.slice(0, match.index);
            buffer = buffer.slice(match.index + match[0].length);
            if (line === "") {
              if (data.length > 0) {
                let envelope = null;
                try {
                  envelope = JSON.parse(data.join("\n"));
                } catch {
                  envelope = null;
                }
                const seqFromId = id !== null && /^\d+$/.test(id) ? Number(id) : null;
                data = [];
                disarm();
                await deliver(envelope, seqFromId);
                if (ending) {
                  ended("closed");
                  return null;
                }
                arm();
              }
              continue;
            }
            if (line.startsWith(":")) continue;
            const colon = line.indexOf(":");
            const field = colon === -1 ? line : line.slice(0, colon);
            let fieldValue = colon === -1 ? "" : line.slice(colon + 1);
            if (fieldValue.startsWith(" ")) fieldValue = fieldValue.slice(1);
            if (field === "data") data.push(fieldValue);
            else if (field === "id" && !fieldValue.includes("\0")) id = fieldValue;
            else if (field === "retry" && /^\d+$/.test(fieldValue)) retryMs = Number(fieldValue);
            // `event`: the kind is also in the envelope, which is what is handed over.
          }
        }
        if (ending) {
          ended("closed");
          return null;
        }
        ended("the hub ended the event stream");
        return { kind: "lost", detail: "the hub ended the event stream", retryAfterMs: retryMs };
      } catch (error) {
        if (ending) {
          ended("closed");
          return null;
        }
        if (quiet) {
          ended("fell back to polling");
          return "poll";
        }
        ended(`the event stream broke: ${failureOf(error)}`);
        if (isHubError(error)) return reasonOf(error);
        return { kind: "lost", detail: `the event stream broke: ${failureOf(error)}`, retryAfterMs: retryMs };
      } finally {
        disarm();
        release();
      }
    }

    async function run() {
      const caps = capabilities ?? await hello(traced);
      const useStream = from.mode === "live" && streamOption === "auto" && caps.features.includes("events.stream")
        && host.now().getTime() - pollSince >= STREAM_RETRY_AFTER_MS;
      if (useStream) {
        const outcome = await stream(caps);
        if (outcome !== "poll") return outcome;
        pollSince = host.now().getTime();
      }
      return poll(caps);
    }

    run().then(
      (reason) => finish(reason ?? { kind: "closed" }),
      (error) => finish(ending ? { kind: "closed" } : reasonOf(error)),
    );

    return {
      closed,
      opened,
      close() {
        void finish({ kind: "closed" });
      },
    };
  }

  return { check, sync, open, send };
}
