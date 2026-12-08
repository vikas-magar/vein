import { exactArrayBuffer } from "./arrow-buffer.mjs";

/** One transferred packet awaits acknowledgement; no result-wide IPC buffer is retained here. */
export class ResultDelivery {
  constructor(postMessage, now, packetBytes = 1024 * 1024) {
    this.postMessage = postMessage; this.now = now; this.packetBytes = packetBytes;
    this.pending = null; this.active = null; this.cancelledRequests = new Set();
  }
  acknowledge(data) {
    if (data.type !== "result-ack") return false;
    const pending = this.pending;
    if (pending && data.requestId === pending.requestId && data.executionId === pending.executionId
      && data.sequence === pending.sequence) {
      clearTimeout(pending.timer); this.pending = null;
      if (data.accepted) pending.resolve();
      else pending.reject(new Error(data.message || "Result consumer rejected a packet"));
    }
    return true;
  }
  cancel(data) {
    const active = this.active;
    if (data.type !== "cancel-query" || !active || data.requestId !== active.requestId) return false;
    active.cancelled = true;
    this.cancelledRequests.add(data.requestId);
    if (active.executionId && active.engine) {
      try { active.engine.cancelQuery(active.executionId); } catch { /* The query may have completed already. */ }
    }
    const pending = this.pending;
    if (pending?.requestId === data.requestId) {
      clearTimeout(pending.timer); this.pending = null;
      pending.reject(new Error("Query cancelled"));
    }
    return true;
  }
  takeCancelled(requestId) { return this.cancelledRequests.delete(requestId); }
  async run(engine, data) {
    let packets = 0, byteLength = 0, maxPacketBytes = 0, acknowledgementMs = 0;
    const started = this.now();
    const active = { requestId: data.requestId, executionId: null, engine: null, cancelled: false };
    this.active = active;
    let executionId;
    try {
      executionId = await engine.startQuery(data.query, this.packetBytes);
      if (typeof executionId !== "string" || executionId.length === 0) throw new Error("Engine returned no query execution id");
      active.executionId = executionId; active.engine = engine;
      this.postMessage({ type: "query-started", requestId: data.requestId, executionId });
      if (active.cancelled) engine.cancelQuery(executionId);
      while (true) {
        if (active.cancelled) throw new Error("Query cancelled");
        const ipc = await engine.fetchQueryPacket(executionId);
        if (active.cancelled) throw new Error("Query cancelled");
        if (ipc === null) break;
        const buffer = exactArrayBuffer(ipc);
        if (buffer.byteLength > this.packetBytes) throw new Error("Engine exceeded its IPC packet limit");
        const sequence = packets++;
        byteLength += buffer.byteLength; maxPacketBytes = Math.max(maxPacketBytes, buffer.byteLength);
        const waitStarted = this.now();
        await new Promise((resolve, reject) => {
          const timer = setTimeout(() => {
            this.pending = null; reject(new Error("Result acknowledgement timed out"));
          }, 30_000);
          this.pending = { resolve, reject, timer, requestId: data.requestId, executionId, sequence };
          this.postMessage({ type: "result-batch", requestId: data.requestId, executionId, sequence, buffer }, [buffer]);
        });
        acknowledgementMs += this.now() - waitStarted;
      }
      return { executionId, engineMs: Math.max(0, this.now() - started - acknowledgementMs),
        transport: { packets, byteLength, maxPacketBytes, acknowledgementMs } };
    } finally {
      if (this.pending) { clearTimeout(this.pending.timer); this.pending = null; }
      if (executionId) {
        try { await engine.closeQuery(executionId); } catch { /* Preserve the original query outcome. */ }
      }
      if (this.active === active) this.active = null;
    }
  }
}
