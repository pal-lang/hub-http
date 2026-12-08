// @ts-check
// The conformance kit's snapshot part against a hub that drops what it does not know: the fake hub of this package behind
// a proxy that keeps only the note properties of the first schema before the hub hashes them. Run by
// conformance-unknown.test.js with `node --test`; it is expected to fail the one case on unknown fields.
import { after } from "node:test";
import http from "node:http";
import { gunzipSync, gzipSync } from "node:zlib";
import { runHubConformance } from "../../testing.js";
import { startFakeHub } from "../fake-hub.js";

const hub = await startFakeHub({ projects: [{ name: "acme", token: "t0k" }] });
const KNOWN = ["tags", "categories", "entities", "words", "place"];
/** @param {any} note */
const known = (note) => Object.fromEntries(Object.entries(note).filter(([key]) => KNOWN.includes(key)));
/** @param {any} intent */
const intentKnown = (intent) => ({ ...intent, notes: (intent.notes ?? []).map(known) });

const proxy = http.createServer((req, res) => {
  /** @type {Buffer[]} */
  const chunks = [];
  req.on("data", (chunk) => chunks.push(chunk));
  req.on("end", () => {
    let body = Buffer.concat(chunks);
    const zipped = req.headers["content-encoding"] === "gzip";
    if (body.length && req.method !== "GET") {
      try {
        const value = JSON.parse((zipped ? gunzipSync(body) : body).toString("utf8"));
        if (Array.isArray(value.intents)) {
          value.intents = value.intents.map(intentKnown);
          value.notes = (value.notes ?? []).map(known);
        }
        if (Array.isArray(value.upserts)) {
          value.upserts = value.upserts.map((/** @type {any} */ one) => ({ ...one,
            value: one.key.startsWith("note:") ? known(one.value) : one.key.startsWith("intent:") ? intentKnown(one.value) : one.value }));
        }
        const text = Buffer.from(JSON.stringify(value), "utf8");
        body = zipped ? gzipSync(text) : text;
      } catch { /* not JSON: passed on as it came */ }
    }
    const headers = { ...req.headers, "content-length": String(body.length) };
    const forward = http.request(new URL(req.url ?? "/", hub.url), { method: req.method, headers }, (answer) => {
      res.writeHead(answer.statusCode ?? 502, answer.headers);
      answer.pipe(res);
    });
    forward.end(body);
  });
});
await new Promise((done) => proxy.listen(0, "127.0.0.1", () => done(undefined)));
const address = /** @type {import("node:net").AddressInfo} */ (proxy.address());
after(() => { proxy.close(); hub.close(); });

runHubConformance(`http://127.0.0.1:${address.port}`, "t0k", "acme", { parts: ["snapshot"] });
