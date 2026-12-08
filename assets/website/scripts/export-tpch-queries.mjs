import {mkdir, readFile, writeFile} from "node:fs/promises";
import {dirname, resolve} from "node:path";
import {fileURLToPath} from "node:url";
import {providerExamples} from "./provider-examples.mjs";
import {documentStorageExamples, starterExamples} from "./example-docs.mjs";

const scriptDirectory = dirname(fileURLToPath(import.meta.url));
const sourcePath = resolve(scriptDirectory, "../../sql/tpch/pipe/queries.pipe");
const outputPath = resolve(scriptDirectory, "../public/queries/tpch-pipe.json");
const samplePath = resolve(scriptDirectory, "../public/samples/tpch-manifest.json");
const source = await readFile(sourcePath, "utf8");
const queries = parseQueries(source);
const sample = JSON.parse(await readFile(samplePath, "utf8"));

if (queries.length !== 22 || queries.some((query, index) => query.id !== `Q${index + 1}`)) {
    throw new Error(`Expected canonical TPC-H Q1–Q22; parsed ${queries.length} queries.`);
}
const nationObjectPath = sample.tables?.nation?.files?.[0]?.path;
if (typeof sample.location !== "string" || typeof sample.region !== "string" || typeof nationObjectPath !== "string") {
    throw new Error("The public sample manifest must define its S3 location and region.");
}
const sampleOptions = `region = '${sample.region}', anonymous = true`;
const storageExamples = [];
storageExamples.push({
    id: "S3SECRETS", slug: "s3-session-secrets", title: "S3: Authenticated connection with Secrets (template)",
    columns: ["n_nationkey", "n_name"],
    query: [
        "-- Template only: replace YOUR_BUCKET, YOUR_PREFIX, and YOUR_REGION. YOUR_PREFIX must be the parent of the nation/ folder (or the bucket root if nation/ is at the root).",
        "-- CLI users: --secret-env key=AWS_ACCESS_KEY_ID --secret-env secret=AWS_SECRET_ACCESS_KEY.",
        "CREATE OR REPLACE CONNECTION secret_probe TO 's3://YOUR_BUCKET/YOUR_PREFIX' WITH (region = 'YOUR_REGION', access_key_id = SECRET('key'), secret_access_key = SECRET('secret'), anonymous = false);",
        "FROM @secret_probe('nation/') WITH (format = 'parquet') |> WHERE n_regionkey = 0 |> SELECT n_nationkey, n_name;",
        "DROP CONNECTION secret_probe;"
    ].join("\n")
});
storageExamples.push({
    id: "S3", slug: "s3-sql-connection", title: "S3 connection lifecycle (run statements in order)",
    columns: ["n_nationkey", "n_name"],
    query: `-- Connections live for this workbench session. Run each statement in order.\n`
        + `-- S3 region may be omitted for provider defaults; anonymous defaults to false and uses provider credentials.\n`
        + `-- A duplicate plain CREATE fails; use CREATE OR REPLACE to update an existing name.\n`
        + `-- A failed OR REPLACE (for example, an unsupported provider) leaves the old connection intact.\n`
     + `CREATE OR REPLACE CONNECTION warehouse TO '${sample.location}' WITH (${sampleOptions});\n`
        + `SHOW CONNECTIONS;\n`
        + `CREATE OR REPLACE CONNECTION nation_only TO '${sample.location}/nation' WITH (${sampleOptions});\n`
        + `SHOW CONNECTIONS;\n`
        + `FROM FILES(@nation_only('')) |> SELECT path;\n`
        + `FROM FILES(@warehouse('nation/')) |> SELECT path;\n`
        + `DESCRIBE @warehouse('nation/') WITH (format = 'parquet');\n`
        + `FROM @warehouse('nation/') WITH (format = 'parquet', region = '${sample.region}')\n`
        + `|> WHERE n_regionkey = 0 |> SELECT n_nationkey, n_name |> ORDER n_nationkey;\n`
        + `FROM @warehouse('${nationObjectPath}') WITH (format = 'parquet')\n`
        + `|> WHERE n_regionkey = 0 |> SELECT n_nationkey, n_name;\n`
        + `FROM @nation_only('') WITH (format = 'parquet')\n`
        + `|> WHERE n_regionkey = 0 |> SELECT n_nationkey, n_name;\n`
        + `CREATE OR REPLACE CONNECTION warehouse TO '${sample.location}/nation' WITH (${sampleOptions});\n`
        + `SHOW CONNECTIONS;\n`
        + `DROP CONNECTION warehouse;\nDROP CONNECTION nation_only;\n`
        + `-- DROP CONNECTION missing_name; errors when the name is unknown (there is no IF EXISTS).\n`
        + `SHOW CONNECTIONS;`
});
const createWarehouse = (name, root) =>
    `CREATE OR REPLACE CONNECTION ${name} TO '${root}' WITH (${sampleOptions});`;
const dropWarehouse = name => `DROP CONNECTION ${name};`;
const addStorageExample = (id, title, statements) => storageExamples.push({
    id, slug: id.toLowerCase(), title,
    columns: ["n_nationkey", "n_name"],
    query: statements.join("\n"),
});

addStorageExample("S3CREATE", "Create an S3 connection", [
    createWarehouse("warehouse", sample.location),
    "SHOW CONNECTIONS;",
    dropWarehouse("warehouse"),
    "SHOW CONNECTIONS;",
]);
addStorageExample("S3SHOW", "Show active connections", [
    createWarehouse("warehouse", `${sample.location}/nation`),
    "SHOW CONNECTIONS;",
    dropWarehouse("warehouse"),
]);
addStorageExample("S3FILES", "List files at a connection root", [
    createWarehouse("warehouse", `${sample.location}/nation`),
    "FROM FILES(@warehouse('')) |> SELECT path;",
    dropWarehouse("warehouse"),
]);
addStorageExample("S3DESC", "Describe a connection prefix", [
    createWarehouse("warehouse", sample.location),
    "DESCRIBE @warehouse('nation/') WITH (format = 'parquet');",
    dropWarehouse("warehouse"),
]);
addStorageExample("S3PREFIX", "Read a Parquet prefix by connection", [
    createWarehouse("warehouse", sample.location),
    `FROM @warehouse('nation/') WITH (format = 'parquet') |> WHERE n_regionkey = 0 |> SELECT n_nationkey, n_name;`,
    dropWarehouse("warehouse"),
]);
addStorageExample("S3OPTIONS", "Set options on one source", [
    `CREATE OR REPLACE CONNECTION warehouse TO '${sample.location}' WITH (anonymous = true);`,
    `FROM @warehouse('nation/') WITH (format = 'parquet', region = '${sample.region}') |> WHERE n_regionkey = 0 |> SELECT n_nationkey, n_name;`,
    dropWarehouse("warehouse"),
]);
addStorageExample("S3OBJECT", "Read one Parquet object by connection", [
    createWarehouse("warehouse", sample.location),
    `FROM @warehouse('${nationObjectPath}') WITH (format = 'parquet') |> WHERE n_regionkey = 0 |> SELECT n_nationkey, n_name;`,
    dropWarehouse("warehouse"),
]);
addStorageExample("S3REPLACE", "Replace a connection root", [
    createWarehouse("warehouse", `${sample.location}/nation`),
    createWarehouse("warehouse", sample.location),
    "SHOW CONNECTIONS;",
    `FROM @warehouse('nation/nation.1.parquet') WITH (format = 'parquet') |> WHERE n_regionkey = 0 |> SELECT n_name;`,
    dropWarehouse("warehouse"),
]);
addStorageExample("S3DROP", "Drop a connection", [
    createWarehouse("warehouse", `${sample.location}/nation`),
    dropWarehouse("warehouse"),
    "SHOW CONNECTIONS;",
]);
addStorageExample("S3MULTI", "Use two connections at once", [
    createWarehouse("warehouse", sample.location),
    createWarehouse("nation_only", `${sample.location}/nation`),
    "SHOW CONNECTIONS;",
    `FROM @warehouse('nation/nation.1.parquet') WITH (format = 'parquet') |> WHERE n_regionkey = 0 |> SELECT n_name;`,
    `FROM @nation_only('') WITH (format = 'parquet') |> WHERE n_regionkey = 0 |> SELECT n_name;`,
    dropWarehouse("warehouse"),
    dropWarehouse("nation_only"),
]);
storageExamples.push({
    id: "S3URL", slug: "s3-direct-object-url", title: "Read a public S3 object directly",
    columns: ["n_nationkey", "n_name"],
    query: `FROM '${sample.location}/${nationObjectPath}' WITH (format = 'parquet', ${sampleOptions})\n`
        + `|> WHERE n_regionkey = 0 |> SELECT n_nationkey, n_name`
});
const directProviderExamples = providerExamples(sample, nationObjectPath);
documentStorageExamples([...storageExamples, ...directProviderExamples]);
await mkdir(dirname(outputPath), {recursive: true});
await writeFile(outputPath, `${JSON.stringify([...starterExamples, ...storageExamples, ...queries, ...directProviderExamples], null, 2)}\n`);
console.info(`Exported ${queries.length} canonical TPC-H Pipe queries and ${storageExamples.length + directProviderExamples.length} storage examples.`);

function parseQueries(text) {
    const entries = [];
    let current = null;
    const flush = () => {
        if (!current) return;
        const hasGoal = current.lines.some(line => /^--\s*goal:/i.test(line));
        const hasRequirements = current.lines.some(line => /^--\s*requires:/i.test(line));
        current.query = current.lines.join("\n").trim();
        delete current.lines;
        if (!current.id || !current.title || !current.query || !current.columns.length || !hasGoal || !hasRequirements) {
            throw new Error(`Incomplete query metadata: ${JSON.stringify(current)}`);
        }
        entries.push(current);
        current = null;
    };

    for (const line of text.split(/\r?\n/)) {
        const name = line.match(/^--\s*name:\s*(q\d+)-(.+)$/i);
        if (name) {
            flush();
            current = {
                id: name[1].toUpperCase(),
                slug: line.split(":")[1].trim(),
                title: `TPC-H ${name[1].toUpperCase()}: ${titleCase(name[2])}`,
                columns: [],
                lines: []
            };
            continue;
        }
        if (!current) continue;
        const columns = line.match(/^--\s*columns:\s*(.+)$/i);
        const documentation = line.match(/^--\s*(goal|requires):/i);
        if (columns) current.columns = columns[1].split(",").map(value => value.trim());
        else if (documentation || !line.trimStart().startsWith("--")) current.lines.push(line);
    }
    flush();
    return entries;
}

function titleCase(value) {
    return value.split("-").map(word => word[0].toUpperCase() + word.slice(1)).join(" ");
}
