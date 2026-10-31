export const DEFAULT_RESULT_BUDGET = 64 * 1024 * 1024;

export function describeResultBudget(bytes) {
    const mib = bytes / (1024 * 1024);
    return Number.isInteger(mib) ? `${mib} MiB` : `${bytes.toLocaleString()} bytes`;
}

export function resultBudgetExceeded(bytes) {
  return `This query result exceeds the ${describeResultBudget(bytes)} browser collection limit. Use a streaming batch consumer or narrow the query.`;
}

/** One byte ledger for in-flight packet buffers and completed Arrow results. */
export class ResultMemoryBudget {
    /** @param {number} limitBytes @param {(resultId: string | symbol) => void} evictResult */
    constructor(limitBytes = DEFAULT_RESULT_BUDGET, evictResult = () => {
    }) {
        if (!Number.isSafeInteger(limitBytes) || limitBytes <= 0) throw new TypeError("Result budget must be positive bytes");
        this.limitBytes = limitBytes;
        this.evictResult = evictResult;
        this.active = new Map();
        this.retained = new Map();
        this.evictionHandlers = new Map();
        this.activeBytes = 0;
        this.retainedBytes = 0;
    }

    get usedBytes() {
        return this.activeBytes + this.retainedBytes;
    }

    beginActive(executionId) {
        if (this.active.has(executionId)) throw new Error("Result execution already has a memory reservation");
        this.active.set(executionId, 0);
    }

    reserveActive(executionId, bytes) {
        if (!Number.isSafeInteger(bytes) || bytes < 0) throw new TypeError("Result reservation must be nonnegative bytes");
        const reserved = this.active.get(executionId);
        if (reserved === undefined) throw new Error("Result execution has no memory reservation");
        if (bytes > this.limitBytes) return false;
        while (bytes > this.limitBytes - this.usedBytes) {
            if (!this.evictOldest()) return false;
        }
        this.active.set(executionId, reserved + bytes);
        this.activeBytes += bytes;
        return true;
    }

    releaseActiveBytes(executionId, bytes) {
        const reserved = this.active.get(executionId);
        if (reserved === undefined) return;
        if (!Number.isSafeInteger(bytes) || bytes < 0) throw new TypeError("Released result bytes must be nonnegative bytes");
        const released = Math.min(reserved, bytes);
        this.active.set(executionId, reserved - released);
        this.activeBytes -= released;
    }

    releaseActive(executionId) {
        const reserved = this.active.get(executionId);
        if (reserved === undefined) return;
        this.active.delete(executionId);
        this.activeBytes -= reserved;
    }

    retainActive(executionId, resultId, expectedBytes, onEvict) {
        const reserved = this.active.get(executionId);
        if (reserved === undefined || reserved !== expectedBytes) return false;
        this.releaseRetained(resultId);
        this.active.delete(executionId);
        this.activeBytes -= reserved;
        this.rememberRetained(resultId, reserved, onEvict);
        return true;
    }

    retainCompleted(resultId, bytes, onEvict) {
        if (!Number.isSafeInteger(bytes) || bytes < 0 || bytes > this.limitBytes) return false;
        this.releaseRetained(resultId);
        while (bytes > this.limitBytes - this.usedBytes) {
            if (!this.evictOldest()) return false;
        }
        this.rememberRetained(resultId, bytes, onEvict);
        return true;
    }

    rememberRetained(resultId, bytes, onEvict) {
        this.retained.set(resultId, bytes);
        this.retainedBytes += bytes;
        if (onEvict) this.evictionHandlers.set(resultId, onEvict);
    }

    releaseRetained(resultId) {
        const bytes = this.retained.get(resultId);
        if (bytes === undefined) return;
        this.retained.delete(resultId);
        this.evictionHandlers.delete(resultId);
        this.retainedBytes -= bytes;
    }

    snapshot() {
        return Object.freeze({
            limitBytes: this.limitBytes, activeBytes: this.activeBytes,
            retainedBytes: this.retainedBytes, usedBytes: this.usedBytes
        });
    }

    evictOldest() {
        const oldest = this.retained.keys().next().value;
        if (oldest === undefined) return false;
        const onEvict = this.evictionHandlers.get(oldest);
        if (onEvict) onEvict();
        else this.evictResult(oldest);
        if (this.retained.has(oldest)) this.releaseRetained(oldest);
        return true;
    }
}
