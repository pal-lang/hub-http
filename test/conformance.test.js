// The conformance kit, every part, against the fake hub of this package with the feature trace on.
import { after } from "node:test";
import { runHubConformance } from "../testing.js";
import { startFakeHub } from "./fake-hub.js";

const hub = await startFakeHub({
  trace: true,
  heartbeatMs: 300,
  longPollSeconds: 5,
  projects: [{ name: "acme", title: "Acme", token: "t0k" }, { name: "other", token: "t1k" }],
});
after(() => hub.close());

runHubConformance(hub.url, "t0k", "acme", {
  parts: ["hello", "snapshot", "events", "tasks", "trace"],
  otherToken: "t1k",
  otherProject: "other",
  publish: (kind, data) => hub.publish("acme", kind, data),
  expire: () => {
    const last = hub.publish("acme", "conformance.old", {}).seq;
    hub.publish("acme", "conformance.kept", {});
    hub.trim("acme", last);
    return last - 1;
  },
  putTask: (task, raisedBy) => hub.putTask("acme", task, { raisedBy }),
  moveTask: (id, to, text) => hub.moveTask("acme", id, to, text),
});
