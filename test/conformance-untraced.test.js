// The kit against the fake hub without the feature trace: the tasks part passes (an unknown field on a ground event is
// stored), and the trace part is skipped, not failed.
import { after } from "node:test";
import { runHubConformance } from "../testing.js";
import { startFakeHub } from "./fake-hub.js";

const hub = await startFakeHub({ heartbeatMs: 300, longPollSeconds: 5 });
after(() => hub.close());

runHubConformance(hub.url, "t0k", "acme", {
  parts: ["tasks", "trace"],
  putTask: (task, raisedBy) => hub.putTask("acme", task, { raisedBy }),
  moveTask: (id, to, text) => hub.moveTask("acme", id, to, text),
});
