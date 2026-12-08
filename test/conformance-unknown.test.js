// The kit's case on unknown fields tests something: a hub that drops a field it does not know fails it, and only it.
import { test } from "node:test";
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";

test("a hub that drops fields it does not know fails the kit's case on them, with the digest mismatch, and passes the rest", () => {
  const script = fileURLToPath(new URL("./fixtures/drops-unknown.js", import.meta.url));
  // Its own test run: without the parent's test context, which would make node:test skip a nested run.
  const { NODE_TEST_CONTEXT: _context, ...env } = process.env;
  const run = spawnSync(process.execPath, ["--test-reporter=tap", script], { encoding: "utf8", timeout: 60_000, env });
  const out = `${run.stdout}${run.stderr}`;
  assert.notEqual(run.status, 0, out);
  const failed = [...out.matchAll(/^\s*not ok \d+ - (.+)$/gm)].map((match) => match[1]).filter((name) => !/^hub conformance/.test(name) && !/drops-unknown/.test(name));
  assert.deepEqual(failed, ["7, 11: a field the hub does not know is stored and hashed: a whole snapshot and a delta with one are taken, at the digest sent"], out);
  assert.match(out, /digest_mismatch/);
  assert.match(out, /# fail 1\b/);
});
