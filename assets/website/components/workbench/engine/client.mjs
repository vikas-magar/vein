import {tableFiles} from "../../../public/worker/table-files.mjs";
import {InspectionClient} from "./inspection-client.mjs";
import {ResultCollector} from "./result-collector.mjs";
import {assembleArrowTables} from "../results/assemble.mjs";
import {ResultMemoryBudget} from "../results/memory-budget.mjs";
import {receiveEngineMessage} from "./client/receive.mjs";
import {ClientResultRetention} from "./client/result-retention.mjs";
import {initialEngineState} from "./client/state.mjs";
import {requestSecretChange} from "./client/secrets.mjs";
import {cancelEngineClient, stopEngineClient} from "./client/lifecycle.mjs";

// One owner for Worker lifetime, request identity, and query state.
export class EngineClient {
    constructor({
                    workerFactory, wasmModuleUrl, decodeResult, combineResults = assembleArrowTables, onChange,
                    resultBudget = new ResultMemoryBudget(), now = () => performance.now()
                }) {
        this.workerFactory = workerFactory;
        this.wasmModuleUrl = wasmModuleUrl;
        this.decodeResult = decodeResult;
        this.combineResults = combineResults;
        this.onChange = onChange;
        this.resultBudget = resultBudget;
        this.now = now;
        this.state = initialEngineState();
        this.resultRetention = new ClientResultRetention(this.resultBudget, result => {
            if (this.state.result !== result) return;
            this.update({result: null, message: "Result released to save memory"});
        });
        this.worker = null;
        this.requestId = 0;
        this.secretRequestSequence = 0;
        this.secretRequests = new Map();
        this.executionId = null;
        this.activeQueryRequestId = null;
        this.streamCompletion = null;
        this.cancelRequested = false;
        this.inspection = new InspectionClient(() => this.worker, () => this.state.phase === "ready");
    }

    update(changes) {
        this.state = {...this.state, ...changes};
        this.onChange(this.state);
    }

    load(files, sourceId) {
        this.stopWorker();
        this.update({
            ...initialEngineState(),
            phase: "loading",
            operation: "load",
            message: "Starting browser engine",
            progress: {stage: "starting"}
        });
        const requestId = ++this.requestId;
        this.executionId = null;
        this.cancelRequested = false;
        this.loadingSourceId = sourceId ?? `selection:${requestId}`;
        try {
            const payload = files?.s3Sample
                ? {s3Sample: files.s3Sample, directoryName: files.s3Sample.name ?? "S3 sample"}
                : (() => {
                    const entries = tableFiles(files);
                    return {entries, directoryName: entries[0].file.webkitRelativePath.split("/")[0]};
                })();
            const worker = this.workerFactory();
            this.worker = worker;
            worker.onmessage = ({data}) => this.receive(worker, data);
            worker.onerror = event => {
                if (this.worker !== worker) return;
                event.preventDefault?.();
                this.fail(`The browser engine stopped${event.message ? `: ${event.message}` : "."} Open the data directory again to reconnect.`, true);
            };
            worker.onmessageerror = () => {
                if (this.worker === worker) this.fail("The browser could not read an engine message. Open the data directory again.", true);
            };
            worker.postMessage({type: "load", ...payload, wasmModuleUrl: this.wasmModuleUrl, requestId});
            return true;
        } catch (cause) {
            this.fail(`Could not start the browser engine: ${cause.message ?? cause}`, true);
            return false;
        }
    }

    loadS3Sample(sample, sourceId) {
        return this.load({s3Sample: sample}, sourceId ?? `s3-sample:${sample.location}`);
    }

    setSecret(name, value) { return requestSecretChange(this, "set-secret", name, value); }
    removeSecret(name) { return requestSecretChange(this, "remove-secret", name); }

  /** `consumeBatch` is awaited before ACK; it must finish using the batch before returning. */
    run(query, {consumeBatch, onComplete} = {}) {
        if (this.state.phase !== "ready" || !this.worker || !query.trim()) return false;
        this.releaseRetainedResult();
        if (consumeBatch !== undefined && typeof consumeBatch !== "function") throw new TypeError("consumeBatch must be a function");
        if (onComplete !== undefined && typeof onComplete !== "function") throw new TypeError("onComplete must be a function");
        if (onComplete && !consumeBatch) throw new TypeError("onComplete requires a non-collecting consumeBatch callback");
        this.startedAt = this.now();
        this.runningQuery = query;
        this.runningSource = this.state.dataset;
        const requestId = ++this.requestId;
        this.activeQueryRequestId = requestId;
        this.streamCompletion = onComplete ?? null;
        try {
            this.collector = new ResultCollector(this.decodeResult, this.combineResults, {
                budget: this.resultBudget, reservationId: requestId, consumeBatch,
            });
        } catch (cause) {
            this.activeQueryRequestId = null;
            this.streamCompletion = null;
            this.fail(`Could not prepare result collection: ${cause.message ?? cause}`);
            return false;
        }
        this.update({
            phase: "running",
            operation: "query",
            message: "Executing query",
            error: "",
            result: null,
            progress: {stage: "executing"}
        });
        this.inspection.cancel();
        try {
            this.worker.postMessage({type: "query", query, requestId});
            return true;
        } catch (cause) {
            this.fail(`Could not send the query: ${cause.message ?? cause}`);
            return false;
        }
    }

    async receive(worker, data) {
        return receiveEngineMessage(this, worker, data);
    }

    fail(message, fatal = false) {
        this.collector?.release();
        this.collector = null;
        this.executionId = null;
        this.activeQueryRequestId = null;
        this.cancelRequested = false;
        this.streamCompletion = null;
        if (fatal) this.stopWorker();
        this.update({
            phase: fatal ? "error" : "ready", error: String(message), message: "Operation failed", progress: null,
            ...(fatal ? {dataset: null} : {})
        });
    }

    clearResult() {
        if (this.state.phase === "running" || this.state.phase === "loading") return;
        this.releaseRetainedResult();
        this.update({
            result: null,
            error: "",
            message: this.state.dataset ? "Ready" : "Open a data directory to begin"
        });
    }

    cancel(requestId = this.requestId) { return cancelEngineClient(this, requestId); }
    stopWorker() { stopEngineClient(this); }

    dispose() {
        this.stopWorker();
        this.onChange = () => {
        };
    }

    releaseRetainedResult() {
        this.resultRetention.release();
    }
}
