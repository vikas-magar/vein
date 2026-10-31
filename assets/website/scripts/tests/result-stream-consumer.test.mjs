import assert from "node:assert/strict";
import test from "node:test";
import { tableFromArrays, tableFromIPC, tableToIPC } from "apache-arrow";
import { EngineClient } from "../../components/workbench/engine/client.mjs";
import { ResultCollector } from "../../components/workbench/engine/result-collector.mjs";
import { assembleArrowTables } from "../../components/workbench/results/assemble.mjs";
import { ResultMemoryBudget } from "../../components/workbench/results/memory-budget.mjs";

test("stream consumers are awaited, retain no tables, and release packet reservations", async () => {
  const budget = new ResultMemoryBudget(1024 * 1024);
  let enter, resume;
  const entered = new Promise(resolve => { enter = resolve; });
  const gate = new Promise(resolve => { resume = resolve; });
  const seen = [];
  const ipc = tableToIPC(tableFromArrays({ value: [17] }));
  const buffer = ipc.buffer.slice(ipc.byteOffset, ipc.byteOffset + ipc.byteLength);
  const collector = new ResultCollector(async bytes => tableFromIPC(new Uint8Array(bytes)), assembleArrowTables, {
    budget, reservationId: 17, consumeBatch: async (table, metadata) => {
      seen.push({ table, metadata });
      enter();
      await gate;
    },
  });
  const append = collector.append({ sequence: 0, buffer });
  await entered;
  assert.equal(collector.tables.length, 0);
  assert.equal(budget.snapshot().activeBytes, buffer.byteLength);
  resume();
  await append;
  assert.equal(seen[0].metadata.byteLength, buffer.byteLength);
  assert.equal(seen[0].metadata.sequence, 0);
  assert.equal(budget.snapshot().activeBytes, 0);
  assert.equal(collector.finish({ packets: 1, byteLength: buffer.byteLength }).table, null);
  collector.release();
  assert.equal(budget.usedBytes, 0);
});

test("active packet bytes stay reserved until a pending decode settles after cancellation", async () => {
  const budget = new ResultMemoryBudget(64);
  let resume;
  const gate = new Promise(resolve => { resume = resolve; });
  const collector = new ResultCollector(async () => { await gate; return {}; }, assembleArrowTables,
    { budget, reservationId: "cancelled" });
  const append = collector.append({ sequence: 0, buffer: new ArrayBuffer(12) });
  await Promise.resolve();
  assert.equal(budget.snapshot().activeBytes, 12);
  collector.release();
  assert.equal(budget.snapshot().activeBytes, 12);
  resume();
  await append;
  assert.equal(budget.snapshot().usedBytes, 0);
});

test("stream cancellation holds packet bytes until the consumer returns", async () => {
  const budget = new ResultMemoryBudget(64);
  let entered, resume;
  const started = new Promise(resolve => { entered = resolve; });
  const gate = new Promise(resolve => { resume = resolve; });
  const collector = new ResultCollector(async () => ({}), assembleArrowTables, {
    budget, reservationId: "stream-cancel", consumeBatch: async () => { entered(); await gate; },
  });
  const buffer = new ArrayBuffer(12);
  const append = collector.append({ sequence: 0, buffer });
  await started;
  collector.release();
  assert.equal(budget.snapshot().activeBytes, 12);
  resume();
  await append;
  assert.equal(budget.snapshot().usedBytes, 0);
  assert.equal(collector.packets, 0);
});

test("an oversized result packet is rejected before Arrow decoding", async () => {
  const budget = new ResultMemoryBudget(4);
  let decoded = false;
  const collector = new ResultCollector(async () => { decoded = true; return {}; }, assembleArrowTables,
    { budget, reservationId: "large" });
  await assert.rejects(collector.append({ sequence: 0, buffer: new ArrayBuffer(5) }), /4 bytes browser collection limit/);
  assert.equal(decoded, false);
  assert.equal(budget.usedBytes, 0);
});

test("EngineClient streams batches and completes without collecting Arrow tables", async () => {
  const workers = [];
  const client = new EngineClient({ wasmModuleUrl: "/engine.js", decodeResult: async buffer => buffer,
    onChange: () => {}, workerFactory: () => {
      const worker = { messages: [], postMessage(message) { this.messages.push(message); },
        terminate() {}, emit(data) { return this.onmessage?.({ data }); } };
      workers.push(worker);
      return worker;
    } });
  const files = [{ name: "part.parquet", webkitRelativePath: "tpch/part/part.parquet" }];
  client.load(files);
  const worker = workers[0], loadId = client.requestId;
  await worker.emit({ type: "ready", requestId: loadId, directoryName: "tpch", fileCount: 1,
    totalBytes: 50, tableNames: ["part"] });
  const consumed = [];
  let completion;
  assert.equal(client.run("FROM part", { consumeBatch: async (table, metadata) => consumed.push({ table, metadata }),
    onComplete: metrics => { completion = metrics; } }), true);
  const requestId = client.requestId, executionId = "stream-1", buffer = new ArrayBuffer(32);
  await worker.emit({ type: "query-started", requestId, executionId });
  await worker.emit({ type: "result-batch", requestId, executionId, sequence: 0, buffer });
  assert.equal(consumed[0].table, buffer);
  assert.equal(consumed[0].metadata.byteLength, buffer.byteLength);
  assert.equal(worker.messages.at(-1).accepted, true);
  assert.equal(client.resultBudget.usedBytes, 0);
  await worker.emit({ type: "result", requestId, executionId,
    transport: { packets: 1, byteLength: buffer.byteLength }, engineMs: 3 });
  assert.equal(client.state.phase, "ready");
  assert.equal(client.state.result, null);
  assert.equal(client.state.message, "Query streamed");
  assert.equal(completion.byteLength, buffer.byteLength);
});
