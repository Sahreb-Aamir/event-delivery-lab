import { readFileSync, readdirSync, statSync } from "node:fs";
import { createServer } from "node:http";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { isDeepStrictEqual } from "node:util";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StdioClientTransport } from "@modelcontextprotocol/sdk/client/stdio.js";
import { z } from "zod";
import { MAX_RESPONSE_BYTES, output, uuid, type Lookup } from "../src/event-client.js";

// This local exercise reads probe files. The MCP server only sees the captured event responses.
const root = "../target/crash-probe";
function selectRun() {
  if (process.argv.length === 3) return process.argv[2]!;
  if (process.argv.length !== 2) throw new Error();
  const runs = readdirSync(root, { withFileTypes: true }).filter(d => d.isDirectory() && d.name.startsWith("run-"));
  if (runs.length !== 1) throw new Error();
  return join(root, runs[0]!.name);
}

const manifest = z.object({ eventId: uuid, crashCycles: z.union([z.literal(1), z.literal(2)]).default(1) });
const result = z.object({ status: z.literal("PASSED"), effectsAcrossReceiverLifetimes: z.number().int() });
const delivery = z.object({ eventId: uuid, sellerId: z.string(), message: z.string(),
  occurredAt: z.string(), receivedAt: z.string().datetime() });
const receiver = z.object({ deliveries: z.array(delivery), sideEffectCount: z.number().int(),
  receivedRequests: z.number().int() });
type Snapshot = NonNullable<Lookup["event"]>;

let stage = "select a run";
async function replay() {
  const directory = selectRun();
  function read(file: string) {
    stage = file;
    const path = join(directory, file);
    const stat = statSync(path);
    if (!stat.isFile() || stat.size > MAX_RESPONSE_BYTES) throw new Error();
    return readFileSync(path, "utf8");
  }
  const { eventId, crashCycles } = manifest.parse(JSON.parse(read("manifest.json")));
  const summary = result.parse(JSON.parse(read("result.json")));
  const lines = [`Event ${eventId}`, "Stage | MCP sender state | Attempt outcomes | Saved receiver records for this event"];
  const observations = new Set<string>();
  let payload = "";
  const peer = createServer((req, res) => {
    if (req.method !== "GET" || req.url !== `/api/events/${eventId}`) return res.writeHead(404).end();
    res.writeHead(200, { "Content-Type": "application/json" }).end(payload);
  });
  const client = new Client({ name: "crash-replay", version: "1.0.0" });
  stage = "connect to the local MCP server";
  try {
    await new Promise<void>((resolve, reject) => peer.once("error", reject).listen(0, "127.0.0.1", resolve));
    const address = peer.address();
    if (!address || typeof address === "string") throw new Error();
    await client.connect(new StdioClientTransport({ command: process.execPath,
      args: [fileURLToPath(new URL("../src/index.js", import.meta.url))],
      env: { LAB_PORT: String(address.port) }, stderr: "ignore" }));

    async function inspect(attemptLimit = 10) {
      const response = await client.callTool({ name: "inspect_event", arguments: { eventId, attemptLimit } });
      const data = output.parse(response.structuredContent);
      if (response.isError || data.lookup !== "found" || !data.event || data.event.receipt.eventId !== eventId) {
        throw new Error();
      }
      return data.event;
    }

    let previous: Snapshot | undefined;
    async function check(prefix: string, phase: string, status: Snapshot["status"], expected: string[]) {
      payload = read(`${prefix}${phase}.json`);
      const event = await inspect();
      const outcomes = event.attempts.map(a => a.outcome);
      if (event.status !== status || event.attemptsTruncated || event.totalAttempts !== expected.length
          || !isDeepStrictEqual(outcomes, expected)) throw new Error();
      if (previous && (!isDeepStrictEqual(previous.receipt, event.receipt)
          || !isDeepStrictEqual(previous.attempts, event.attempts.slice(0, previous.totalAttempts)))) throw new Error();
      previous = event;

      const reset = phase === "after-restart";
      const file = reset ? "receiver-restarted" : `receiver-${phase}`;
      const capture = read(`${prefix}${file}.json`);
      const { deliveries, sideEffectCount, receivedRequests } = receiver.parse(JSON.parse(capture));
      // The first process includes seed events. Each subsequent process starts with an empty receiver.
      const matches = deliveries.filter(d => d.eventId === eventId);
      const expectedMatches = reset ? 0 : 1;
      if (sideEffectCount !== deliveries.length || receivedRequests !== deliveries.length
          || matches.length !== expectedMatches || (observations.size > 0 && deliveries.length !== expectedMatches)) {
        throw new Error();
      }
      for (const row of matches) {
        const { sellerId, message, occurredAt } = event.receipt;
        if (row.sellerId !== sellerId || row.message !== message || row.occurredAt !== occurredAt
            || observations.has(row.receivedAt)) throw new Error();
        observations.add(row.receivedAt);
      }
      lines.push(`${prefix}${phase} | ${event.status} | ${outcomes.join(", ")} | ${matches.length}`);
      return event;
    }

    const pending: string[] = [];
    for (let cycle = 1; cycle <= crashCycles; cycle++) {
      const prefix = crashCycles === 1 ? "" : `cycle-${cycle}-`;
      pending.push("PENDING");
      await check(prefix, "before", "DELIVERING", pending);
      await check(prefix, "after-restart", "INTERRUPTED", pending);
    }
    const recovered = await check("", "after-retry", "DELIVERED", [...pending, "SUCCEEDED"]);
    stage = "result.json";
    if (observations.size !== summary.effectsAcrossReceiverLifetimes) throw new Error();
    stage = "one-attempt preview";
    const preview = await inspect(1);
    if (preview.status !== recovered.status || !preview.attemptsTruncated
        || preview.totalAttempts !== recovered.totalAttempts || !isDeepStrictEqual(preview.receipt, recovered.receipt)
        || !isDeepStrictEqual(preview.attempts, recovered.attempts.slice(-1))) throw new Error();
    lines.push(`\nLatest attempt only | ${preview.attempts[0]!.outcome} | 1 of ${preview.totalAttempts} shown, history truncated`,
      `Receiver effects for this event across process lifetimes | ${observations.size}`);
    console.log(lines.join("\n"));
  } finally {
    peer.close();
    await client.close();
  }
}

try {
  await replay();
} catch {
  console.error(`Crash replay failed at ${stage}. Use a complete, passing FullAppCrashRecoveryTest run.`);
  console.error("From diagnostics, run npm run replay-crash -- ../target/crash-probe/run-<id>");
  process.exitCode = 1;
}
