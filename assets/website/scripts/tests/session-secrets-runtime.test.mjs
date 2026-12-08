import assert from "node:assert/strict";
import test from "node:test";
import {createEngineRuntime} from "../../public/worker/engine-runtime.mjs";

test("worker secret operations return names only and redact submitted values from errors", async () => {
    const messages = [];
    class Engine {
        secrets = new Map();
        resultProtocol() { return 2; }
        registerFile() {}
        loadStorageManifest() {}
        fileCount() { return 0; }
        storageConnections() { return []; }
        secretNames() { return [...this.secrets.keys()].sort(); }
        setSecret(name, value) {
            if (name === "bad") throw new Error("provider rejected " + value);
            this.secrets.set(name, value);
        }
        removeSecret(name) { this.secrets.delete(name); }
        takeIoStatistics() { return {}; }
        free() {}
    }
    let engine;
    const receive = createEngineRuntime({
        loadModule: async () => ({default: async () => {}, BrowserEngine: class extends Engine {
            constructor() { super(); engine = this; }
        }}),
        postMessage: message => messages.push(message),
    });
    await receive({
        type: "load", requestId: 1, s3Sample: {
            name: "public sample",
            manifest: {location: "s3://public-bucket/tpch", tables: {}}
        }
    });
    const secret = "secret-value-for-test";
    await receive({type: "set-secret", requestId: 2, secretRequestId: 1, name: "aws_key", value: secret});
    assert.equal(engine.secrets.get("aws_key"), secret);
    assert.deepEqual(messages.at(-1), {
        requestId: 2, type: "secret-updated", secretRequestId: 1, secretNames: ["aws_key"]
    });
    assert.equal(JSON.stringify(messages).includes(secret), false);
    await receive({type: "set-secret", requestId: 3, secretRequestId: 2, name: "bad", value: secret});
    assert.equal(messages.at(-1).type, "secret-error");
    assert.equal(messages.at(-1).message, "provider rejected [redacted]");
    assert.equal(JSON.stringify(messages).includes(secret), false);
    await receive({type: "remove-secret", requestId: 4, secretRequestId: 3, name: "aws_key"});
    assert.deepEqual(messages.at(-1).secretNames, []);
});
