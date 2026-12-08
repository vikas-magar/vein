export function requestSecretChange(client, type, name, value) {
    if (client.state.phase !== "ready" || !client.worker) {
        return Promise.reject(new Error("Load a data source before managing session secrets."));
    }
    const secretRequestId = ++client.secretRequestSequence;
    return new Promise((resolve, reject) => {
        client.secretRequests.set(secretRequestId, {resolve, reject});
        try {
            const message = {type, name, secretRequestId};
            if (type === "set-secret") message.value = value;
            client.worker.postMessage(message);
        } catch (cause) {
            client.secretRequests.delete(secretRequestId);
            reject(cause);
        }
    });
}

export function settleSecretChange(client, data) {
    if (data.type !== "secret-updated" && data.type !== "secret-error") return false;
    const pending = client.secretRequests.get(data.secretRequestId);
    if (!pending) return true;
    client.secretRequests.delete(data.secretRequestId);
    if (data.type === "secret-error") pending.reject(new Error(data.message));
    else {
        client.update({secretNames: Object.freeze(data.secretNames ?? [])});
        pending.resolve();
    }
    return true;
}

export function rejectSecretChanges(client, error) {
    for (const pending of client.secretRequests.values()) pending.reject(error);
    client.secretRequests.clear();
}
