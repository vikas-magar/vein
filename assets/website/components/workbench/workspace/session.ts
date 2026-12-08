import {EngineClient} from "../engine/client.mjs";
import {assetUrl} from "../assets.mjs";
import {Documents} from "./documents";
import type {EngineSnapshot, HistoryEntry, ResultOrigin} from "./contracts";
import {captureResultOrigin} from "../results/origin";

export const DEFAULT_S3_SAMPLE = {
    manifestUrl: assetUrl("samples/tpch-manifest.json"),
    name: "TPC-H public sample",
};

/** Page-lifetime owner. React panels may mount/unmount without destroying this session. */
export class WorkspaceSession {
    readonly documents = new Documents();
    history: HistoryEntry[] = [];
    snapshot: EngineSnapshot = {
        phase: "idle", message: "Open a data directory to begin",
        error: "", dataset: null, result: null, secretNames: []
    };
    private listeners = new Set<() => void>();
    private client: EngineClient;
    private files: File[] = [];
    private s3Sample: {location?: string; manifestUrl: string; name?: string} | null = null;
    private sourceSequence = 0;
    private sourceId = "";
    private pending: { id: string; query: string; origin: ResultOrigin; requestId: number | null } | null = null;
    private awaitingLoad = false;

    constructor() {
        this.client = new EngineClient({
            workerFactory: () => new Worker(assetUrl("worker.js"), {type: "module"}),
            wasmModuleUrl: assetUrl("wasm/vein_wasm.js"),
            resultBudget: this.documents.resultMemoryBudget,
            decodeResult: async (buffer: ArrayBuffer) => {
                const {tableFromIPC} = await import("apache-arrow");
                return tableFromIPC(new Uint8Array(buffer));
            },
            onChange: (state: EngineSnapshot) => this.receive(state),
        });
    }

    getSnapshot = () => this.snapshot;
    inspect = (query: string, prefix = query) => this.client.inspection.inspect(query, prefix);
    setSecret = (name: string, value: string) => this.client.setSecret(name, value);
    removeSecret = (name: string) => this.client.removeSecret(name);
    subscribe = (listener: () => void) => {
        this.listeners.add(listener);
        return () => {
            this.listeners.delete(listener);
        };
    };
    load = (files: File[]) => {
        if (this.pending) this.documents.patch(this.pending.id, {
            execution: "stopped", error: "Execution stopped because the data directory changed.",
        });
        this.files = files;
        this.s3Sample = null;
        this.pending = null;
        this.awaitingLoad = false;
        this.sourceId = `selection:${++this.sourceSequence}`;
        this.client.load(files, this.sourceId);
    };
    loadS3Sample = (sample: {location?: string; manifestUrl: string; name?: string}) => {
        if (this.pending) this.documents.patch(this.pending.id, {
            execution: "stopped", error: "Execution stopped because the data source changed.",
        });
        this.files = [];
        this.s3Sample = sample;
        this.pending = null;
        this.awaitingLoad = false;
        this.sourceId = `s3-sample:${++this.sourceSequence}:${sample.manifestUrl}`;
        this.client.loadS3Sample(sample, this.sourceId);
    };
    run = (id: string, queryOverride?: string, statementNumber?: number) => {
        const document = this.documents.get(id);
        const query = queryOverride ?? document?.text;
        if (!document || !query?.trim() || ["running", "loading"].includes(this.snapshot.phase)) return false;
        if (!this.files.length && !this.s3Sample && !this.client.worker) return false;
        const pending = {
            id,
            query,
            origin: captureResultOrigin(document, query, statementNumber),
            requestId: null as number | null
        };
        this.pending = pending;
        this.documents.patch(id, {
            execution: "running", error: "", submitted: query,
            submittedStatementNumber: this.pending.origin.statementNumber
        });
        if (this.client.state.phase === "ready" && this.client.worker) {
            const started = this.client.run(query);
            if (started) pending.requestId = this.client.requestId;
            return started;
        }
        if (this.files.length || this.s3Sample) {
            this.awaitingLoad = true;
            const started = this.s3Sample
                ? this.client.loadS3Sample(this.s3Sample, this.sourceId)
                : this.client.load(this.files, this.sourceId);
            if (started) pending.requestId = this.client.requestId;
            return started;
        }
        this.pending = null;
        this.documents.patch(id, {execution: "idle"});
        return false;
    };
    stop = () => {
        if (this.pending) this.documents.patch(this.pending.id, {execution: "stopped", error: "Execution stopped."});
        const requestId = this.pending?.requestId ?? undefined;
        this.pending = null;
        this.awaitingLoad = false;
        this.client.cancel(requestId);
    };
    closeDocumentExecution = (id: string) => {
        const pending = this.pending;
        if (!pending || pending.id !== id) return;
        this.documents.patch(id, {execution: "stopped", error: "Execution stopped because its query tab was closed."});
        this.pending = null;
        this.awaitingLoad = false;
        this.client.cancel(pending.requestId ?? undefined);
    };
    releaseResult = (id: string) => this.documents.release(id, "manual");

    private receive(state: EngineSnapshot) {
        const pending = this.pending;
        if (pending && this.awaitingLoad && state.phase === "ready" && !state.error) {
            this.awaitingLoad = false;
            if (this.client.run(pending.query)) pending.requestId = this.client.requestId;
            return;
        }
        if (pending && state.result) {
            this.pending = null;
            this.documents.complete(pending.id, state.result, pending.origin, state.result.reservationId);
            this.history = [{
                id: `${Date.now()}`, name: this.documents.get(pending.id)?.name ?? "Closed query",
                query: pending.query, elapsedMs: state.result.elapsedMs, rows: state.result.table.numRows
            }, ...this.history].slice(0, 30);
            // Ownership moves to the document store; the transport must not retain a second result owner.
            this.client.clearResult();
            return;
        }
        if (pending && state.error) {
            this.pending = null;
            this.documents.patch(pending.id, {execution: "failed", error: state.error});
        }
        this.snapshot = state;
        this.listeners.forEach(listener => listener());
    }
}

let session: WorkspaceSession | undefined;

export function getWorkspaceSession() {
    return session ??= new WorkspaceSession();
}
