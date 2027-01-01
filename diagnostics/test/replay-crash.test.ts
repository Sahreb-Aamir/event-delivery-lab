import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";

const script = fileURLToPath(new URL("./replay-crash.js", import.meta.url));
const eventId = "8d326c14-cf1f-48c5-a476-8a3ef819126a";
const time = "2026-10-19T17:00:00Z";
const event = { eventId, sellerId: "shop", message: "private fixture text", occurredAt: time };
const receipt = { ...event, recordedAt: time };
const pending = { id: 7, eventId, startedAt: time, finishedAt: null, httpStatus: null, outcome: "PENDING", detail: null };
const success = { ...pending, id: 33, finishedAt: "2026-10-19T17:00:04Z", httpStatus: 200, outcome: "SUCCEEDED" };

test("crash replay compares sender history with separate receiver records and rejects inconsistent runs", async t => {
  const base = mkdtempSync(join(tmpdir(), "lab-replay-"));
  t.after(() => rmSync(base, { recursive: true, force: true }));
  const cwd = join(base, "diagnostics");
  const dir = join(base, "target", "crash-probe", "run-one");
  mkdirSync(cwd);
  mkdirSync(dir, { recursive: true });
  const save = (name: string, body: unknown) => writeFileSync(join(dir, name + ".json"), JSON.stringify(body));
  const run = (...args: string[]) => promisify(execFile)(process.execPath, [script, ...args], { cwd, timeout: 15_000 });
  async function rejects(file: RegExp, ...args: string[]) {
    await assert.rejects(run(...args), (error: { stdout: string; stderr: string }) => {
      assert.equal(error.stdout, "");
      assert.match(error.stderr, file);
      assert.doesNotMatch(error.stderr, /private fixture text/);
      return true;
    });
  }

  save("manifest", { eventId });
  save("result", { status: "PASSED", effectsAcrossReceiverLifetimes: 2 });
  save("before", { receipt, status: "DELIVERING", attempts: [pending] });
  save("after-restart", { receipt, status: "INTERRUPTED", attempts: [pending] });
  save("after-retry", { receipt, status: "DELIVERED", attempts: [pending, success] });
  const first = { ...event, receivedAt: time };
  const second = { ...event, receivedAt: success.finishedAt };
  const unrelated = { ...first, eventId: "3c30e34d-80c3-41ac-917a-ef7ef572dd6a" };
  save("receiver-before", { sideEffectCount: 2, receivedRequests: 2, deliveries: [unrelated, first] });
  save("receiver-restarted", { sideEffectCount: 0, receivedRequests: 0, deliveries: [] });
  save("receiver-after-retry", { sideEffectCount: 1, receivedRequests: 1, deliveries: [second] });

  const { stdout } = await run();
  assert.match(stdout, /INTERRUPTED \| PENDING \| 0/);
  assert.match(stdout, /DELIVERED \| PENDING, SUCCEEDED \| 1/);
  assert.match(stdout, /1 of 2 shown, history truncated/);
  assert.match(stdout, /across process lifetimes \| 2/);
  assert.doesNotMatch(stdout, /private fixture text/);

  mkdirSync(join(dir, "..", "run-two"));
  await rejects(/select a run/);
  save("receiver-restarted", { sideEffectCount: 0, receivedRequests: 1, deliveries: [] });
  await rejects(/receiver-restarted\.json/, dir);
  save("receiver-restarted", { sideEffectCount: 0, receivedRequests: 0, deliveries: [] });
  save("receiver-after-retry", { sideEffectCount: 1, receivedRequests: 1,
    deliveries: [{ ...second, sellerId: "other" }] });
  await rejects(/receiver-after-retry\.json/, dir);
  save("receiver-after-retry", { sideEffectCount: 1, receivedRequests: 1, deliveries: [first] });
  await rejects(/receiver-after-retry\.json/, dir);
  save("receiver-after-retry", { sideEffectCount: 1, receivedRequests: 1, deliveries: [second] });
  save("after-retry", { receipt, status: "DELIVERED", attempts: [{ ...pending, id: 8 }, success] });
  await rejects(/after-retry\.json/, dir);
  save("result", { status: "FAILED", failure: event.message });
  await rejects(/result\.json/, dir);
});
