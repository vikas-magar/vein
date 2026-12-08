import assert from "node:assert/strict";
import test from "node:test";
import {EngineClient} from "../../components/workbench/engine/client.mjs";

test("secret client messages retain values only in the worker and expose names only", async () => {
    const worker = {
        messages: [],
        postMessage(message) { this.messages.push(message); },
        terminate() { this.terminated = true; }
    };
    const client = new EngineClient({
        workerFactory: () => worker,
        wasmModuleUrl: "/wasm/vein_wasm.js",
        decodeResult: async value => value,
        onChange: () => {}
    });
    client.load([{name: "nation.parquet", webkitRelativePath: "tpch/nation/nation.parquet"}]);
    await worker.onmessage({data: {
        type: "ready", requestId: client.requestId, directoryName: "tpch",
        fileCount: 1, totalBytes: 10, tableNames: ["nation"], secretNames: []
    }});

    const value = "private-test-value";
    const saving = client.setSecret("aws_key", value);
    const setMessage = worker.messages.at(-1);
    assert.equal(setMessage.type, "set-secret");
    assert.equal(setMessage.name, "aws_key");
    assert.equal(setMessage.value, value);
    assert.equal(JSON.stringify(client.state).includes(value), false);
    await worker.onmessage({data: {
        type: "secret-updated", secretRequestId: setMessage.secretRequestId, secretNames: ["aws_key"]
    }});
    await saving;
    assert.deepEqual(client.state.secretNames, ["aws_key"]);
    assert.equal(JSON.stringify(client.state).includes(value), false);

    const removing = client.removeSecret("aws_key");
    const removeMessage = worker.messages.at(-1);
    assert.deepEqual(removeMessage.type, "remove-secret");
    assert.equal(Object.hasOwn(removeMessage, "value"), false);
    await worker.onmessage({data: {
        type: "secret-updated", secretRequestId: removeMessage.secretRequestId, secretNames: []
    }});
    await removing;
    assert.deepEqual(client.state.secretNames, []);
    client.dispose();
    assert.equal(worker.terminated, true);
});

test("stopping the worker rejects pending secret changes without retaining the value", async () => {
    const worker = {
        postMessage() {},
        terminate() { this.terminated = true; }
    };
    const client = new EngineClient({
        workerFactory: () => worker, wasmModuleUrl: "/", decodeResult: async value => value, onChange: () => {}
    });
    client.load([{name: "nation.parquet", webkitRelativePath: "tpch/nation/nation.parquet"}]);
    await worker.onmessage({data: {
        type: "ready", requestId: client.requestId, directoryName: "tpch",
        fileCount: 1, totalBytes: 10, tableNames: ["nation"]
    }});
    const pending = client.setSecret("token", "temporary-value");
    client.stopWorker();
    await assert.rejects(pending, /cleared when the browser engine stopped/);
    assert.equal(worker.terminated, true);
});
