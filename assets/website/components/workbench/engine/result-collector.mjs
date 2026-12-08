/** Decoded Arrow batches retain transferred column buffers; never concatenate payload bytes. */
import {resultBudgetExceeded} from "../results/memory-budget.mjs";

export class ResultCollector {
    constructor(decode, combine, {budget, reservationId, consumeBatch} = {}) {
        this.decode = decode;
        this.combine = combine;
        this.budget = budget;
        this.reservationId = reservationId;
        this.consumeBatch = consumeBatch;
        this.tables = [];
        this.byteLength = 0;
        this.packets = 0;
        this.released = false;
        this.pendingAppends = 0;
        this.budgetReleased = false;
        this.collecting = typeof consumeBatch !== "function";
        if (budget) budget.beginActive(reservationId);
    }

    async append(data) {
        if (this.released) throw new Error("Result collector is closed");
        if (data.sequence !== this.packets || !(data.buffer instanceof ArrayBuffer)) {
            this.release();
            throw new Error("Invalid result packet sequence or buffer");
        }
        const bytes = data.buffer.byteLength;
        if (this.budget && !this.budget.reserveActive(this.reservationId, bytes)) {
            this.release();
            throw new Error(resultBudgetExceeded(this.budget.limitBytes));
        }
        this.pendingAppends += 1;
        try {
            const table = await this.decode(data.buffer);
            if (this.released) return;
            if (this.collecting) this.tables.push(table);
            else {
                await this.consumeBatch(table, {sequence: data.sequence, byteLength: bytes});
                if (this.released) return;
                this.budget?.releaseActiveBytes(this.reservationId, bytes);
            }
            this.packets += 1;
            this.byteLength += bytes;
        } catch (cause) {
            if (!this.collecting) this.budget?.releaseActiveBytes(this.reservationId, bytes);
            this.release();
            throw cause;
        } finally {
            this.pendingAppends -= 1;
            this.releaseBudgetWhenIdle();
        }
    }

    finish(transport) {
        if (!this.packets || transport?.packets !== this.packets || transport.byteLength !== this.byteLength) {
            throw new Error("Incomplete result stream");
        }
        return {table: this.collecting ? this.combine(this.tables) : null, byteLength: this.byteLength};
    }

    release() {
        if (this.released) return;
        this.released = true;
        this.tables.length = 0;
        this.byteLength = 0;
        this.packets = 0;
        this.releaseBudgetWhenIdle();
    }

    releaseBudgetWhenIdle() {
        if (!this.released || this.pendingAppends || this.budgetReleased) return;
        this.budgetReleased = true;
        this.budget?.releaseActive(this.reservationId);
    }
}
