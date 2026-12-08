import {initialEngineState} from "./state.mjs";
import {rejectSecretChanges} from "./secrets.mjs";

export function cancelEngineClient(client, requestId) {
    if (requestId !== client.requestId) return false;
    if (client.state.phase === "running" && client.worker) {
        if (requestId !== client.activeQueryRequestId) return false;
        if (client.cancelRequested) return true;
        client.cancelRequested = true;
        try {
            client.worker.postMessage({type: "cancel-query", requestId, executionId: client.executionId});
            client.update({message: "Stopping query…"});
        } catch (cause) {
            client.fail(`Could not cancel the query: ${cause.message ?? cause}`);
        }
        return true;
    }
    client.stopWorker();
    client.update({...initialEngineState(), message: "Stopped. Reopen the data directory to continue."});
    return true;
}

export function stopEngineClient(client) {
    rejectSecretChanges(client, new Error("Session secrets were cleared when the browser engine stopped."));
    client.releaseRetainedResult();
    client.collector?.release();
    client.collector = null;
    client.executionId = null;
    client.activeQueryRequestId = null;
    client.cancelRequested = false;
    client.streamCompletion = null;
    client.inspection.cancel();
    if (!client.worker) return;
    client.worker.onmessage = null;
    client.worker.onerror = null;
    client.worker.onmessageerror = null;
    client.worker.terminate();
    client.worker = null;
}
