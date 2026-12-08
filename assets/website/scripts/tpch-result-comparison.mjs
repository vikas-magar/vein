import { formatCell } from "../components/workbench/results/format.mjs";

const aliases = new Map([
  ["INT8", "TINYINT"], ["INT16", "SMALLINT"], ["INT32", "INTEGER"],
  ["INT64", "BIGINT"], ["FLOAT32", "FLOAT"], ["FLOAT64", "DOUBLE"],
  ["UTF8", "VARCHAR"], ["LARGEUTF8", "VARCHAR"], ["DATE32", "DATE"],
  ["BOOL", "BOOLEAN"],
  ["INT128", "HUGEINT"],
]);

export function parseNamedQueries(source) {
  const markers = [...source.matchAll(/^--\s*name:\s*(q\d+)-[^\n]*$/gim)];
  return new Map(markers.map((marker, index) => [marker[1].toUpperCase(),
    source.slice(marker.index + marker[0].length, markers[index + 1]?.index ?? source.length).trim()]));
}

export function compareDuckDbResult(table, expectedRows, descriptions, sql, tolerance = 1e-9) {
  const actualNames = table.schema.fields.map(field => field.name);
  const expectedNames = descriptions.map(field => field.column_name);
  const issues = [];
  let typesMatch = actualNames.length === expectedNames.length;
  if (actualNames.length !== expectedNames.length) issues.push(`column count ${actualNames.length} != ${expectedNames.length}`);
  const width = Math.min(actualNames.length, expectedNames.length);
  const columnMap = new Map(actualNames.map((name, index) => [normalizeName(name), index]));
  const types = [];
  for (let index = 0; index < width; index += 1) {
    const field = table.schema.fields[index];
    const actualType = normalizeArrowField(field);
    const expectedType = normalizeType(descriptions[index].column_type);
    types.push(expectedType);
    if (normalizeName(field.name) !== normalizeName(descriptions[index].column_name)) {
      typesMatch = false;
      issues.push(`column ${index + 1}: ${field.name} != ${descriptions[index].column_name}`);
    }
    if (actualType !== expectedType) {
      typesMatch = false;
      issues.push(`type ${field.name}: ${actualType} != ${expectedType}`);
    }
  }

  const actualRows = Array.from({ length: table.numRows }, (_, row) => actualNames.slice(0, width).map((_, column) => {
    const value = table.getChildAt(column).get(row);
    return value == null ? null : formatCell(value, table.schema.fields[column].type);
  }));
  const referenceRows = expectedRows.map(row => expectedNames.slice(0, width).map(name => {
    if (!(name in row)) issues.push(`DuckDB JSON row is missing column ${name}`);
    return row[name] ?? null;
  }));
  const orderedColumns = orderTerms(sql).map(term => ({
    index: columnMap.get(normalizeName(term.name)), descending: term.descending,
  }));
  const hasComparableOrder = orderedColumns.length > 0 && orderedColumns.every(term => term.index !== undefined);
  const orderMatches = hasComparableOrder
    ? compareOrderedRows(actualRows, referenceRows, orderedColumns, types, tolerance)
    : arraysMatch(actualRows, referenceRows, types, tolerance);
  if (!orderMatches) issues.push(hasComparableOrder ? "ordered row values differ" : "row values differ");
  if (table.numRows !== expectedRows.length) issues.push(`row count ${table.numRows} != ${expectedRows.length}`);
  return { matches: issues.length === 0, typesMatch, valuesMatch: orderMatches,
    rowCountMatches: table.numRows === expectedRows.length,
    actualTypes: table.schema.fields.slice(0, width).map(({ name, type, metadata }) => ({
      name, arrow: String(type), implementation: type.constructor?.name, bitWidth: type.bitWidth,
      extension: metadata?.get("ARROW:extension:name"),
    })),
    orderMode: hasComparableOrder ? "ORDER BY keys; ties unordered" : "row multiset",
    sample: !orderMatches ? { vein: actualRows.slice(0, 2), duckdb: referenceRows.slice(0, 2) } : undefined,
    issues: issues.slice(0, 8) };
}

function compareOrderedRows(actual, expected, terms, types, tolerance) {
  const left = groups(actual, terms, types, tolerance);
  const right = groups(expected, terms, types, tolerance);
  return isSorted(left, terms, types, tolerance) && left.length === right.length && left.every((group, index) =>
    rowsEqual(group[0], right[index][0], terms.map(term => term.index), types, tolerance)
    && arraysMatch(group, right[index], types, tolerance));
}

function isSorted(groups, terms, types, tolerance) {
  for (let index = 1; index < groups.length; index += 1) {
    for (const term of terms) {
      const order = orderingValue(groups[index - 1][0][term.index], groups[index][0][term.index], types[term.index], tolerance);
      if (order === 0) continue;
      if (term.descending ? order < 0 : order > 0) return false;
      break;
    }
  }
  return true;
}

function orderingValue(left, right, type, tolerance) {
  if (left == null || right == null) return left == null ? (right == null ? 0 : 1) : -1;
  if (isNumeric(type)) {
    const a = Number(left), b = Number(right);
    if (Math.abs(a - b) <= tolerance * Math.max(1, Math.abs(b))) return 0;
    return a < b ? -1 : 1;
  }
  return String(left).localeCompare(String(right));
}

function groups(rows, terms, types, tolerance) {
  const result = [];
  for (const row of rows) {
    const previous = result.at(-1);
    if (!previous || !rowsEqual(previous[0], row, terms.map(term => term.index), types, tolerance)) result.push([row]);
    else previous.push(row);
  }
  return result;
}

function arraysMatch(left, right, types, tolerance) {
  if (left.length !== right.length) return false;
  const unmatched = [...right];
  return left.every(row => {
    const index = unmatched.findIndex(candidate => rowsEqual(row, candidate, null, types, tolerance));
    if (index < 0) return false;
    unmatched.splice(index, 1);
    return true;
  });
}

function rowsEqual(left, right, indices, types, tolerance) {
  const columns = indices ?? left.map((_, index) => index);
  return columns.every(index => valuesEqual(left[index], right[index], types[index], tolerance));
}

function valuesEqual(left, right, type, tolerance) {
  if (left == null || right == null) return left == null && right == null;
  if (isNumeric(type)) {
    if (/^(TINYINT|SMALLINT|INTEGER|BIGINT|HUGEINT|UTINYINT|USMALLINT|UINTEGER|UBIGINT)$/.test(type)) {
      try { return BigInt(left) === BigInt(right); } catch { return false; }
    }
    const a = Number(left), b = Number(right);
    return Number.isFinite(a) && Number.isFinite(b) && Math.abs(a - b) <= tolerance * Math.max(1, Math.abs(b));
  }
  return String(left) === String(right);
}

function orderTerms(sql) {
  const match = sql.match(/\bORDER\s+BY\s+([\s\S]*?)(?:\bLIMIT\b|$)/i);
  if (!match) return [];
  return splitTerms(match[1].replace(/;\s*$/, "")).map(value => {
    const term = value.trim().replace(/\s+NULLS\s+(FIRST|LAST)$/i, "");
    const descending = /\s+DESC$/i.test(term);
    const name = term.replace(/\s+(ASC|DESC)$/i, "").replaceAll('"', "").split(".").at(-1).trim();
    return { name, descending };
  });
}

function splitTerms(source) {
  const terms = [];
  let depth = 0, quote = "", start = 0;
  for (let index = 0; index < source.length; index += 1) {
    const char = source[index];
    if (quote) { if (char === quote && source[index + 1] === quote) index += 1; else if (char === quote) quote = ""; }
    else if (char === "'" || char === '"') quote = char;
    else if (char === "(") depth += 1;
    else if (char === ")") depth -= 1;
    else if (char === "," && depth === 0) { terms.push(source.slice(start, index)); start = index + 1; }
  }
  terms.push(source.slice(start));
  return terms;
}

function normalizeArrowType(type) {
  const name = type.constructor?.name?.toUpperCase() ?? String(type).toUpperCase();
  const rendered = String(type).toUpperCase();
  if (name.includes("DECIMAL")) return `DECIMAL(${type.precision},${type.scale})`;
  if (name === "INT_") return normalizeType(`INT${type.bitWidth}`);
  if (name === "FLOAT_") return normalizeType(`FLOAT${type.bitWidth}`);
  if (name === "FLOAT") return normalizeType(rendered);
  if (name.includes("TIMESTAMP")) return "TIMESTAMP";
  if (name.startsWith("DATE")) return "DATE";
  if (name === "DICTIONARY") return normalizeArrowType(type.dictionary);
  return normalizeType(name.replace(/[< ].*$/, ""));
}

function normalizeArrowField(field) {
  const extension = field.metadata?.get("ARROW:extension:name");
  if (extension === "vein.int128") return "HUGEINT";
  return normalizeArrowType(field.type);
}

function normalizeType(type) {
  const value = String(type).toUpperCase().replace(/\s+/g, "");
  return aliases.get(value) ?? value;
}

function normalizeName(name) { return String(name).replaceAll('"', "").split(".").at(-1).toLowerCase(); }
function isNumeric(type) { return /^(U?TINYINT|U?SMALLINT|U?INTEGER|U?BIGINT|HUGEINT|FLOAT|DOUBLE|DECIMAL\()/.test(type); }
