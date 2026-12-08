import {settleSecretChange} from "./secrets.mjs";

export async function receiveEngineMessage(client, worker, data) {
    if (client.worker !== worker) return;
    if (settleSecretChange(client, data)) return;
    if (client.inspection.receive(data)) {
        if (data.fatal) client.fail(data.message, true);
        return;
    }
    if (data.requestId !== client.requestId) return;
    if (data.type === "query-started" && client.state.phase === "running") {
        client.executionId = data.executionId;
        return;
    }
    if (data.type === "cancelled" && client.state.phase === "running") {
        client.collector?.release();
        client.collector = null;
        client.executionId = null;
        client.activeQueryRequestId = null;
        client.cancelRequested = false;
        client.streamCompletion = null;
        return client.update({
            phase: "ready",
            operation: null,
            message: "Query stopped",
            error: "",
            progress: null,
            result: null
        });
    }
    if (data.type === "progress") return client.update({message: data.message, progress: data.progress ?? null});
    if (data.type === "ready" && client.state.phase === "loading") {
        return client.update({
            phase: "ready", error: "", operation: null, message: "Ready", progress: null,
            dataset: Object.freeze({
                id: client.loadingSourceId, name: data.directoryName, files: data.fileCount,
                bytes: data.totalBytes, tables: Object.freeze(data.tableNames)
            }),
            storageConnections: Object.freeze(data.storageConnections ?? []),
            secretNames: Object.freeze(data.secretNames ?? [])
        });
    }
    if (data.type === "error") {
        client.executionId = null;
        client.cancelRequested = false;
        return client.fail(data.message, data.fatal === true || client.state.phase === "loading");
    }
    if (data.type === "result-batch" && client.state.phase === "running") {
        await receiveBatch(client, worker, data);
        return;
    }
    if (data.type !== "result" || client.state.phase !== "running"
        || !client.executionId || data.executionId !== client.executionId) return;
    await receiveCompletion(client, data);
}

async function receiveBatch(client, worker, data) {
    if (!client.executionId || data.executionId !== client.executionId) return;
    const collector = client.collector;
    if (client.cancelRequested) {
        collector?.release();
        client.collector = null;
        return;
    }
    try {
        if (client.state.progress?.stage !== "decoding") {
            client.update({message: "Processing query result", progress: {stage: "decoding"}});
        }
        if (!collector) throw new Error("Query result collector is unavailable");
        await collector.append(data);
        if (client.worker !== worker || data.requestId !== client.requestId || collector !== client.collector) {
            collector.release();
            return;
        }
        if (client.cancelRequested) {
            collector.release();
            client.collector = null;
            return;
        }
        worker.postMessage({
            type: "result-ack", requestId: data.requestId, executionId: data.executionId,
            sequence: data.sequence, accepted: true
        });
    } catch (cause) {
        if (client.worker !== worker || data.requestId !== client.requestId) return;
        worker.postMessage({
            type: "result-ack", requestId: data.requestId, executionId: data.executionId,
            sequence: data.sequence, accepted: false, message: cause.message ?? String(cause)
        });
        client.fail(`Could not process the query result: ${cause.message ?? cause}`);
    }
}

async function receiveCompletion(client, data) {
    const collector = client.collector;
    if (!collector) return client.fail("Query result collector is unavailable");
    if (client.cancelRequested) {
        collector.release();
        client.collector = null;
        client.executionId = null;
        client.activeQueryRequestId = null;
        client.cancelRequested = false;
        client.streamCompletion = null;
        return client.update({
            phase: "ready",
            operation: null,
            message: "Query stopped",
            error: "",
            progress: null,
            result: null
        });
    }
    try {
        const {table, byteLength} = collector.finish(data.transport);
        client.collector = null;
        client.executionId = null;
        client.activeQueryRequestId = null;
        client.cancelRequested = false;
        const completion = client.streamCompletion;
        client.streamCompletion = null;
        const metrics = {
            byteLength, transport: data.transport, query: client.runningQuery,
            source: client.runningSource, elapsedMs: client.now() - client.startedAt,
            engineMs: data.engineMs, ioStatistics: data.ioStatistics
        };
        if (table) {
            try {
        client.update({
            phase: "ready", message: "Query completed", error: "", progress: null,
            result: {...metrics, table, reservationId: data.requestId},
            storageConnections: Object.freeze(data.storageConnections ?? client.state.storageConnections ?? [])
        });
                client.resultRetention.retainUnclaimed(data.requestId, client.state.result);
            } finally {
                collector.release();
            }
        } else {
            collector.release();
            client.update({
                phase: "ready", message: "Query streamed", error: "", progress: null, result: null,
                storageConnections: Object.freeze(data.storageConnections ?? client.state.storageConnections ?? [])
            });
            await completion?.(metrics);
        }
    } catch (cause) {
        client.fail(`Could not process the query result: ${cause.message ?? cause}`);
    }
}
