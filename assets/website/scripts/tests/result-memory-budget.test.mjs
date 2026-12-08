import assert from "node:assert/strict";
import test from "node:test";
import {ClientResultRetention} from "../../components/workbench/engine/client/result-retention.mjs";
import {ResultMemoryBudget} from "../../components/workbench/results/memory-budget.mjs";

test("active packets and completed results share one budget and evict oldest completed owners", () => {
    const evicted = [];
    let budget;
    budget = new ResultMemoryBudget(10, id => {
        evicted.push(id);
        budget.releaseRetained(id);
    });
    assert.equal(budget.retainCompleted("old", 4), true);
    budget.beginActive(1);
    assert.equal(budget.reserveActive(1, 6), true);
    assert.equal(budget.reserveActive(1, 1), true);
    assert.deepEqual(evicted, ["old"]);
    assert.deepEqual(budget.snapshot(), {limitBytes: 10, activeBytes: 7, retainedBytes: 0, usedBytes: 7});
    assert.equal(budget.retainActive(1, "current", 7), true);
    assert.deepEqual(budget.snapshot(), {limitBytes: 10, activeBytes: 0, retainedBytes: 7, usedBytes: 7});
    budget.releaseRetained("current");
    assert.equal(budget.usedBytes, 0);
});

test("one oversized active result fails without evicting or exceeding the cap", () => {
    const budget = new ResultMemoryBudget(8);
    assert.equal(budget.retainCompleted("kept", 5), true);
    budget.beginActive(2);
    assert.equal(budget.reserveActive(2, 9), false);
    assert.deepEqual(budget.snapshot(), {limitBytes: 8, activeBytes: 0, retainedBytes: 5, usedBytes: 5});
    budget.releaseActive(2);
    assert.equal(budget.usedBytes, 5);
});

test("invalid reservations fail before corrupting byte accounting", () => {
    const budget = new ResultMemoryBudget(8);
    budget.beginActive("query");
    assert.throws(() => budget.reserveActive("query", -1), /nonnegative/);
    assert.throws(() => budget.releaseActiveBytes("query", NaN), /nonnegative/);
    assert.equal(budget.usedBytes, 0);
});

test("evicting a client-owned result releases its Arrow table reference", () => {
    const budget = new ResultMemoryBudget(8);
    let table = {byteLength: 8};
    const retention = new ClientResultRetention(budget, evicted => {
        if (table === evicted) table = null;
    });
    budget.beginActive(1);
    assert.equal(budget.reserveActive(1, 8), true);
    assert.equal(retention.retainUnclaimed(1, table), true);

    budget.beginActive(2);
    assert.equal(budget.reserveActive(2, 1), true);
    assert.equal(table, null);
    assert.deepEqual(budget.snapshot(), {limitBytes: 8, activeBytes: 1, retainedBytes: 0, usedBytes: 1});
    budget.releaseActive(2);
});
