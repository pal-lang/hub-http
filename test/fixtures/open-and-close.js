// Run by link.test.js: uses every method of a link, closes, and must then exit by itself (no process.exit).
import { ulid } from "@pal-lang/sdk/hub";
import plugin from "../../index.js";
import { sampleSnapshot } from "../../testing.js";

const [url, project, token, task] = process.argv.slice(2);
const link = plugin.link({ url, project, token, options: {} }, { cliVersion: "0.0.0", clientId: ulid(), now: () => new Date() });
await link.check();
await link.sync({ snapshot: sampleSnapshot(project, { extra: ulid() }), delta: null });
await link.send({ v: 1, id: ulid(), seq: null, kind: "task.event", ts: new Date().toISOString(), data: { task, who: "ground agent", event: { type: "received" } } });
let events = 0;
const connection = link.open({ after: 0, mode: "live" }, async () => { events += 1; });
await new Promise((resolve) => setTimeout(resolve, 600));
connection.close();
const reason = await connection.closed;
process.stdout.write(`events: ${events}\nclosed: ${reason.kind}\n`);
