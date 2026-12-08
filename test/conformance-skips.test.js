// The kit without the optional hooks: what needs them is skipped, not failed.
import { after } from "node:test";
import { runHubConformance } from "../testing.js";
import { startFakeHub } from "./fake-hub.js";

const hub = await startFakeHub({ heartbeatMs: 300, longPollSeconds: 5 });
after(() => hub.close());

runHubConformance(hub.url, "t0k", "acme", { parts: ["hello", "events", "tasks"] });
