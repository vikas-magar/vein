import assert from "node:assert/strict";
import test from "node:test";
import { compareDuckDbResult, parseNamedQueries } from "../tpch-result-comparison.mjs";

function table(names, types, rows) {
  return {
    schema: { fields: names.map((name, index) => ({ name, type: typeof types[index] === "string"
      ? { constructor: { name: types[index] } } : types[index] })) },
    numRows: rows.length,
    getChildAt: index => ({ get: row => rows[row][index] }),
  };
}

function descriptions(names, types) {
  return names.map((column_name, index) => ({ column_name, column_type: types[index] }));
}

test("ANSI query parser maps each named TPC-H query", () => {
  const parsed = parseNamedQueries("-- name: q1-first\nSELECT 1;\n-- name: q2-second\nSELECT 2;");
  assert.deepEqual([...parsed.keys()], ["Q1", "Q2"]);
  assert.equal(parsed.get("Q1"), "SELECT 1;");
});

test("ordered results compare by sort keys and treat tied row order as unspecified", () => {
  const actual = table(["k", "v"], ["Int32", "Utf8"], [[1, "a"], [1, "b"], [2, "c"]]);
  const expected = [{ k: 1, v: "b" }, { k: 1, v: "a" }, { k: 2, v: "c" }];
  const comparison = compareDuckDbResult(actual, expected,
    descriptions(["k", "v"], ["INTEGER", "VARCHAR"]), "SELECT k, v ORDER BY k");
  assert.equal(comparison.matches, true);
  assert.equal(comparison.orderMode, "ORDER BY keys; ties unordered");
});

test("row multiset comparison preserves duplicates and applies numeric tolerance", () => {
  const actual = table(["n", "x"], ["Int64", "Float64"], [[2n, 10.000000001], [2n, 10.000000001]]);
  const expected = [{ n: 2, x: 10 }, { n: 2, x: 10 }];
  const comparison = compareDuckDbResult(actual, expected,
    descriptions(["n", "x"], ["BIGINT", "DOUBLE"]), "SELECT n, x");
  assert.equal(comparison.matches, true);
  assert.equal(comparison.rowCountMatches, true);
});

test("Arrow Float64 is not confused with its generic Float implementation class", () => {
  const arrowFloat64 = { constructor: { name: "Float" }, toString: () => "Float64" };
  const actual = table(["value"], [arrowFloat64], [[1.25]]);
  const comparison = compareDuckDbResult(actual, [{ value: 1.25 }],
    descriptions(["value"], ["DOUBLE"]), "SELECT value");
  assert.equal(comparison.typesMatch, true);
  assert.equal(comparison.valuesMatch, true);
});

test("Vein Int128 extension metadata compares as DuckDB HUGEINT over decimal storage", () => {
  const storage = { constructor: { name: "Decimal" }, precision: 39, scale: 0 };
  const actual = table(["total"], [storage], [["123"]]);
  actual.schema.fields[0].metadata = new Map([["ARROW:extension:name", "vein.int128"]]);
  const comparison = compareDuckDbResult(actual, [{ total: 123 }],
    descriptions(["total"], ["HUGEINT"]), "SELECT sum(value)");
  assert.equal(comparison.typesMatch, true);
  assert.equal(comparison.valuesMatch, true);
});

test("comparison reports order, type, duplicate and value differences", () => {
  const actual = table(["k", "v"], ["Int32", "Utf8"], [[2, "a"], [1, "b"]]);
  const expected = [{ k: 1, v: "b" }, { k: 2, v: "a" }];
  const comparison = compareDuckDbResult(actual, expected,
    descriptions(["k", "v"], ["BIGINT", "VARCHAR"]), "SELECT k, v ORDER BY k");
  assert.equal(comparison.matches, false);
  assert.match(comparison.issues.join("; "), /type k|ordered row values/);
});
