import assert from "node:assert/strict";
import test from "node:test";
import { createEngineRuntime } from "../../public/worker/engine-runtime.mjs";
import { tableFiles } from "../../public/worker/table-files.mjs";

function fixture({ failRegister = false, failInit = false, panic = false, protocol = 2, autoAck = { value: true } } = {}) {
  const messages = [];
  const engines = [];
  let reportPanic;
  class Engine {
    constructor() { this.paths = []; this.freed = false; engines.push(this); }
    registerFile(path) { if (failRegister) throw new Error("File registration rejected"); this.paths.push(path); }
    loadStorageManifest(location, manifest) { this.manifest = {location, manifest}; }
    fileCount() { return this.manifest ? Object.values(JSON.parse(this.manifest.manifest).tables)
      .reduce((count, table) => count + table.files.length, 0) : this.paths.length; }
    storageConnections() { return ["tpch"]; }
    resultProtocol() { return protocol; }
    takeIoStatistics() { return { readCalls: 0, requestedBytes: 0, bytesRead: 0, maxReadBytes: 0 }; }
    free() { this.freed = true; }
    async startQuery(query, packetLimit) {
      if (panic) {
        reportPanic("checkpoint statistics: missing host runtime");
        throw new WebAssembly.RuntimeError("unreachable");
      }
      this.queryText = query; this.packetLimit = packetLimit;
      this.packets = [new Uint8Array([9, 1, 2, 8]).subarray(1, 3)];
      return "query-1";
    }
    async fetchQueryPacket(executionId) {
      assert.equal(executionId, "query-1");
      return this.packets.shift() ?? null;
    }
    cancelQuery(executionId) { this.cancelled = executionId; this.packets = []; }
    closeQuery(executionId) { this.closed = executionId; }
  }
  const receive = createEngineRuntime({
    loadModule: async () => ({ default: async () => { if (failInit) throw new Error("WASM startup failed"); },
      setPanicReporter: reporter => { reportPanic = reporter; }, BrowserEngine: Engine }),
    postMessage: (data, transfer) => {
      messages.push({ data, transfer });
      if (data.type === "result-batch" && autoAck.value) queueMicrotask(() => receive({ type: "result-ack",
        requestId: data.requestId, executionId: data.executionId, sequence: data.sequence, accepted: true }));
    },
  });
  const files = [{ name: "part.parquet", webkitRelativePath: "tpch/part/part.parquet", size: 3,
    arrayBuffer() { throw new Error("File payload must not be read during registration"); } }];
  return { receive, entries: tableFiles(files), messages, engines, autoAck };
}

test("Worker load and query messages preserve request IDs and exact Arrow byte ranges", async () => {
  const { receive, entries, messages, engines } = fixture();
  await receive({ type: "load", entries, directoryName: "tpch", wasmModuleUrl: "/wasm/engine.js", requestId: 1 });
  const ready = messages.at(-1).data;
  assert.deepEqual(engines[0].paths, ["part/part.parquet"]);
  assert.deepEqual(ready, { requestId: 1, type: "ready", fileCount: 1, totalBytes: 3, directoryName: "tpch", tableNames: ["part"],
    storageConnections: ["tpch"], secretNames: [],
    ioStatistics: { readCalls: 0, requestedBytes: 0, bytesRead: 0, maxReadBytes: 0 } });
  const registration = messages.find(({ data }) => data.progress?.stage === "registering");
  assert.deepEqual(registration.data.progress, { stage: "registering", completed: 1, total: 1 });
  await receive({ type: "query", query: "FROM part", requestId: 2 });
  const result = messages.find(({ data }) => data.type === "result-batch");
  assert.equal(result.data.requestId, 2);
  assert.deepEqual([...new Uint8Array(result.data.buffer)], [1, 2]);
  assert.equal(result.transfer[0], result.data.buffer);
  assert.equal(result.data.executionId, "query-1");
  assert.ok(messages.at(-1).data.engineMs >= 0);
  assert.equal(messages.at(-1).data.transport.maxPacketBytes, 2);
  assert.equal(messages.at(-1).data.executionId, "query-1");
  assert.deepEqual(messages.at(-1).data.storageConnections, ["tpch"]);
  assert.equal(engines[0].closed, "query-1");
  const execution = messages.find(({ data }) => data.requestId === 2 && data.type === "progress");
  assert.deepEqual(execution.data.progress, { stage: "executing" });
});

test("Worker passes a hosted storage manifest to the engine without listing a bucket", async () => {
  const {receive, messages, engines} = fixture();
  const manifest = {schema_version: 1, revision: 1, tables: {
    nation: {files: [{path: "nation/nation.1.parquet", size_bytes: 2670}]}
  }, location: "s3://public-bucket/tpch"};
  const location = "s3://public-bucket/tpch";
  await receive({type: "load", s3Sample: {manifest, name: "TPCH"}, requestId: 7});
  assert.deepEqual(engines[0].manifest, {location, manifest: JSON.stringify(manifest)});
  assert.deepEqual(messages.at(-1).data, {
    requestId: 7, type: "ready", fileCount: 1, totalBytes: 2670, directoryName: "TPCH",
    tableNames: ["nation"], storageConnections: ["tpch"], secretNames: [],
    ioStatistics: {readCalls: 0, requestedBytes: 0, bytesRead: 0, maxReadBytes: 0}
  });
});

test("Rust panic detail is preserved instead of overwritten by the WASM trap", async () => {
  const { receive, entries, messages } = fixture({ panic: true });
  await receive({ type: "load", entries, directoryName: "tpch", requestId: 1 });
  await receive({ type: "query", query: "FROM part", requestId: 2 });
  const errors = messages.filter(({ data }) => data.type === "error");
  assert.equal(errors.length, 1);
  assert.equal(errors[0].data.requestId, 2);
  assert.equal(errors[0].data.fatal, true);
  assert.match(errors[0].data.message, /checkpoint statistics: missing host runtime/);
});

test("a failed registration frees the partial engine and never announces readiness", async () => {
  const { receive, entries, messages, engines } = fixture({ failRegister: true });
  await receive({ type: "load", entries, directoryName: "tpch", requestId: 3 });
  assert.equal(engines[0].freed, true);
  assert.ok(messages.every(({ data }) => data.type !== "ready"));
  assert.match(messages.at(-1).data.message, /File registration rejected/);
  await receive({ type: "query", query: "FROM part", requestId: 4 });
  assert.match(messages.at(-1).data.message, /Open a data directory/);
});

test("WASM initialization failures identify the failed operation", async () => {
  const { receive, entries, messages } = fixture({ failInit: true });
  await receive({ type: "load", entries, directoryName: "tpch", requestId: 5 });
  assert.equal(messages.at(-1).data.operation, "load");
  assert.match(messages.at(-1).data.message, /Could not load the WebAssembly engine: WASM startup failed/);
});

test("an outdated WASM package is rejected and freed before announcing readiness", async () => {
  const { receive, entries, messages, engines } = fixture({ protocol: 0 });
  await receive({ type: "load", entries, requestId: 1 });
  assert.equal(engines[0].freed, true);
  assert.equal(messages.some(({ data }) => data.type === "ready"), false);
  assert.match(messages.at(-1).data.message, /outdated/);
});

test("ACK-gated cancellation closes only the query and keeps the browser session reusable", async () => {
  const { receive, entries, messages, engines, autoAck } = fixture({ autoAck: { value: false } });
  await receive({ type: "load", entries, directoryName: "tpch", requestId: 1 });
  const running = receive({ type: "query", query: "FROM part", requestId: 2 });
  while (!messages.some(({ data }) => data.type === "result-batch")) await new Promise(resolve => setImmediate(resolve));
  await receive({ type: "cancel-query", requestId: 2, executionId: "query-1" });
  await running;
  assert.equal(engines[0].cancelled, "query-1");
  assert.equal(engines[0].closed, "query-1");
  assert.equal(engines[0].freed, false);
  assert.equal(messages.at(-1).data.type, "cancelled");

  autoAck.value = true;
  await receive({ type: "query", query: "FROM part", requestId: 3 });
  assert.equal(messages.at(-1).data.type, "result");
  assert.equal(engines.length, 1);
});

test("an executing inspection serializes WASM access and gives the next query priority", async () => {
  const { receive, entries, messages, engines } = fixture();
  await receive({ type: "load", entries, directoryName: "tpch", requestId: 1 });
  let release;
  const gate = new Promise(resolve => { release = resolve; });
  engines[0].inspect = async () => {
    await gate;
    return JSON.stringify({ columns: [], functions: [], diagnostics: [] });
  };
  const inspecting = receive({ type: "inspect", query: "FROM part", prefix: "FROM part", requestId: "inspect:1" });
  await receive({ type: "query", query: "FROM part", requestId: 2 });
  await receive({ type: "inspect", query: "FROM part", requestId: "inspect:2" });
  assert.equal(messages.at(-1).data.unavailable, true);
  release(); await inspecting;
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(messages.filter(({ data }) => data.type === "result" && data.requestId === 2).length, 1);
  assert.equal(messages.filter(({ data }) => data.type === "error").length, 0);
});
