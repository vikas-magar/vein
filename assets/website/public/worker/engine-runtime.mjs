import { ResultDelivery } from "./result-delivery.mjs";
import { validateTableEntries } from "./table-files.mjs";

export function createEngineRuntime({ loadModule, postMessage, now = () => performance.now() }) {
  let modulePromise;
  let engine;
  let busy = false;
  let activeRequest;
  let panicReported = false;
  let pendingQuery;
  const delivery = new ResultDelivery(postMessage, now);

  function send(data, message) {
    postMessage({ requestId: data.requestId, ...message });
  }

  function isSecretChange(data) {
    return data.type === "set-secret" || data.type === "remove-secret";
  }

  function sendSecretError(data, cause, secretValue = data.value) {
    const message = String(cause?.message ?? cause);
    send(data, {type: "secret-error", secretRequestId: data.secretRequestId,
      message: secretValue ? message.replaceAll(secretValue, "[redacted]") : message});
  }

  function changeSecret(data) {
    if (!engine) throw new Error("Open a data source before managing session secrets.");
    if (data.type === "set-secret") engine.setSecret(data.name, data.value);
    else engine.removeSecret(data.name);
    return engine.secretNames();
  }

  async function load(data) {
    const sample = data.s3Sample;
    let sampleManifest;
    if (sample) {
      if (sample.manifest) sampleManifest = sample.manifest;
      else if (sample.manifestUrl) {
        const response = await fetch(sample.manifestUrl, {mode: "cors"});
        if (!response.ok) throw new Error(`Could not load sample manifest (${response.status})`);
        sampleManifest = await response.json();
      } else throw new Error("An S3 sample requires a manifest or manifest URL");
    }
    const entries = sample ? [] : validateTableEntries(data.entries);
    send(data, { type: "progress", message: "Starting WebAssembly engine", progress: { stage: "starting" } });
    modulePromise ??= loadModule(data.wasmModuleUrl).then(async module => {
      await module.default();
      return module;
    }).catch(cause => {
      modulePromise = undefined;
      throw new Error(`Could not load the WebAssembly engine: ${cause.message ?? cause}`);
    });
    const module = await modulePromise;
    module.setPanicReporter?.(message => {
      panicReported = true;
      if (activeRequest) send(activeRequest, { type: "error", operation: activeRequest.type,
        fatal: true, message: `Engine execution failed: ${String(message).slice(0, 2048)}` });
    });
    const candidate = new module.BrowserEngine();
    let totalBytes = 0;
    try {
      if (typeof candidate.registerFile !== "function" || typeof candidate.takeIoStatistics !== "function"
        || candidate.resultProtocol?.() !== 2) {
        throw new Error("The browser engine package is outdated. Rebuild the WASM package and reload this page.");
      }
      if (sample) {
        if (typeof candidate.loadStorageManifest !== "function") {
          throw new Error("The browser engine package does not support storage manifests. Rebuild the WASM package and reload this page.");
        }
        const location = sample.location ?? sampleManifest.location;
        if (typeof location !== "string" || !location.startsWith("s3://")) {
          throw new Error("The sample manifest must provide an S3 location");
        }
        candidate.loadStorageManifest(location, JSON.stringify(sampleManifest));
        totalBytes = Object.values(sampleManifest.tables ?? {}).flatMap(table => table.files ?? [])
          .reduce((total, file) => total + Number(file.size_bytes ?? 0), 0);
      }
      for (let index = 0; index < entries.length; index += 1) {
        const { file, path } = entries[index];
        candidate.registerFile(path, file);
        totalBytes += file.size;
        if (index === 0 || index === entries.length - 1 || Math.floor((index + 1) * 100 / entries.length) !== Math.floor(index * 100 / entries.length)) {
          send(data, { type: "progress", message: `Registering ${index + 1} of ${entries.length} files`,
            progress: { stage: "registering", completed: index + 1, total: entries.length } });
        }
      }
    } catch (cause) {
      candidate.free?.();
      throw cause;
    }
    engine?.free?.();
    engine = candidate;
    send(data, { type: "ready", fileCount: engine.fileCount(), totalBytes,
      storageConnections: engine.storageConnections?.() ?? [],
      secretNames: engine.secretNames?.() ?? [],
      ioStatistics: engine.takeIoStatistics(),
      directoryName: sample?.name ?? data.directoryName ?? "S3 sample",
      tableNames: sample ? Object.keys(sampleManifest.tables ?? {}).sort()
        : [...new Set(entries.map(({ path }) => path.split("/")[0]))].sort() });
  }

  async function query(data) {
    if (!engine) throw new Error("Open a data directory before running a query.");
    send(data, { type: "progress", message: "Running query…", progress: { stage: "executing" } });
    engine.takeIoStatistics();
    const metrics = await delivery.run(engine, data);
    send(data, {
      type: "result", ...metrics, ioStatistics: engine.takeIoStatistics(),
      storageConnections: engine.storageConnections?.() ?? []
    });
  }

  async function receive(data) {
    if (delivery.acknowledge(data)) return;
    if (data.type === "cancel-query") { delivery.cancel(data); return; }
    if (busy) {
      if (isSecretChange(data)) {
        if ("value" in data) data.value = "";
        sendSecretError(data, new Error("The engine is busy. Wait for the current operation to finish."));
        return;
      }
      if (data.type === "inspect") { send(data, { type: "inspection", unavailable: true }); return; }
      if (data.type === "query" && activeRequest?.type === "inspect" && !pendingQuery) {
        pendingQuery = data; return;
      }
      send(data, { type: "error", operation: data.type, message: "The engine is busy. Wait for the current operation to finish." });
      return;
    }
    busy = true;
    activeRequest = data;
    panicReported = false;
    try {
      if (data.type === "load") await load(data);
      else if (data.type === "query") await query(data);
      else if (isSecretChange(data)) {
        const secretNames = changeSecret(data);
        if ("value" in data) data.value = "";
        send(data, {type: "secret-updated", secretRequestId: data.secretRequestId, secretNames});
      }
      else if (data.type === "inspect") {
        if (!engine || typeof engine.inspect !== "function") send(data, { type: "inspection", unavailable: true });
        else send(data, { type: "inspection", inspection: JSON.parse(await engine.inspect(data.query, data.prefix)) });
      }
      else send(data, { type: "error", operation: data.type, message: `Unknown worker action: ${data.type}` });
    } catch (cause) {
      if (isSecretChange(data)) {
        const secretValue = data.value;
        if ("value" in data) data.value = "";
        sendSecretError(data, cause, secretValue);
        return;
      }
      const cancelled = data.type === "query" && delivery.takeCancelled(data.requestId);
      if (cancelled && !panicReported) send(data, { type: "cancelled" });
      else if (!panicReported) send(data, { type: "error", operation: data.type, message: cause.message ?? String(cause) });
    } finally {
      busy = false;
      activeRequest = undefined;
      if (pendingQuery) { const next = pendingQuery; pendingQuery = undefined; void receive(next); }
    }
  }
  return receive;
}
