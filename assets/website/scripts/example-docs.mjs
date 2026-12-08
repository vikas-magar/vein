export function documentedQuery({ goal, requires, query, multiStatement = false }) {
  const notes = ["-- Goal: " + goal, "-- Requires: " + requires];
  if (multiStatement) notes.push("-- Run each statement separately: place the cursor inside it and press Run.");
  return [...notes, query].join("\n");
}

export const starterExamples = [
  {
    id: "START01",
    slug: "start-preview-table",
    title: "Start here 1/4: Preview a table",
    columns: ["n_nationkey", "n_name", "n_regionkey", "n_comment"],
    query: documentedQuery({
      goal: "Inspect a few rows before writing a longer query.",
      requires: "choose Try public sample, or load a local TPC-H dataset containing nation.",
      query: "FROM nation |> LIMIT 10"
    })
  },
  {
    id: "START02",
    slug: "start-filter-select",
    title: "Start here 2/4: Filter rows and choose columns",
    columns: ["n_name", "n_regionkey"],
    query: documentedQuery({
      goal: "Keep region 1 and return only the nation name and region key.",
      requires: "the TPC-H nation table.",
      query: "FROM nation |> WHERE n_regionkey = 1 |> SELECT n_name, n_regionkey |> ORDER n_name |> LIMIT 10"
    })
  },
  {
    id: "START03",
    slug: "start-aggregate",
    title: "Start here 3/4: Count rows by group",
    columns: ["n_regionkey", "nation_count"],
    query: documentedQuery({
      goal: "Count nations in each region.",
      requires: "the TPC-H nation table.",
      query: "FROM nation |> AGGREGATE count(*) AS nation_count GROUP BY n_regionkey |> ORDER n_regionkey"
    })
  },
  {
    id: "START04",
    slug: "start-join",
    title: "Start here 4/4: Join two tables",
    columns: ["n_name", "r_name"],
    query: documentedQuery({
      goal: "Show each nation with its region name.",
      requires: "the TPC-H nation and region tables.",
      query: "FROM nation |> JOIN region ON n_regionkey = r_regionkey |> SELECT n_name, r_name |> ORDER r_name, n_name |> LIMIT 10"
    })
  }
];

const publicS3Requirement = "a ready workbench session (open any data source first); reads from the public TPC-H S3 bucket.";
const storageDocumentation = {
  S3SECRETS: {
    title: "S3: Authenticated connection with Secrets (template)",
    goal: "Create an authenticated S3 connection, read nation rows, then remove it.",
    requires: "a ready workbench session; a private S3 bucket with TPC-H nation Parquet files under nation/ relative to the connection root; its region; s3:ListBucket and s3:GetObject access to those files; Secrets named key and secret; and, in the browser, bucket CORS allowing this site's origin, HEAD, and byte-range GET requests.",
    multiStatement: true
  },
  HTTPURL: {
    title: "HTTP: Read one Parquet object",
    goal: "Read and filter one Parquet file through HTTPS.",
    requires: "a ready workbench session and a public HTTPS Parquet object whose server allows CORS, HEAD, and byte-range GET requests."
  },
  AZURE: {
    title: "Azure: Read a TPC-H nation object (template)",
    goal: "Connect to an Azure Blob container and read a TPC-H nation Parquet object.",
    requires: "a ready workbench session; an Azure container with a TPC-H nation Parquet object containing n_nationkey and n_name, relative to the connection prefix; Secrets named azure_account and azure_key; and Azure CORS allowing this site's origin, HEAD, and byte-range GET requests.",
    multiStatement: true
  },
  S3: {
    title: "S3: Connection lifecycle (run statements in order)",
    goal: "Create connections, inspect them, read data, replace a connection, and clean up.",
    multiStatement: true
  },
  S3CREATE: { title: "S3: Create a connection", goal: "Create a connection, inspect it, and remove it.", multiStatement: true },
  S3SHOW: { title: "S3: Show active connections", goal: "See how SHOW CONNECTIONS reports an active named connection.", multiStatement: true },
  S3FILES: { title: "S3: List files at a connection root", goal: "List Parquet objects below an S3 connection root.", multiStatement: true },
  S3DESC: { title: "S3: Describe a connection prefix", goal: "Inspect the schema and file details at the nation prefix.", multiStatement: true },
  S3PREFIX: { title: "S3: Read a Parquet prefix", goal: "Read all Parquet objects under the nation prefix as one table.", multiStatement: true },
  S3OPTIONS: { title: "S3: Set options on one source", goal: "Set an S3 region for one Parquet read independently of its connection.", multiStatement: true },
  S3OBJECT: { title: "S3: Read one Parquet object", goal: "Read one Parquet object through a saved connection.", multiStatement: true },
  S3REPLACE: { title: "S3: Replace a connection root", goal: "Change a connection root and use the updated connection.", multiStatement: true },
  S3DROP: { title: "S3: Drop a connection", goal: "Remove a named connection and verify it is absent.", multiStatement: true },
  S3MULTI: { title: "S3: Use two connections at once", goal: "Use two registered S3 roots in the same session.", multiStatement: true },
  S3URL: { title: "S3: Read a public object directly", goal: "Read one public Parquet object directly from an S3 URL without creating a connection." }
};

export function documentStorageExamples(examples) {
  for (const example of examples) {
    const documentation = storageDocumentation[example.id];
    if (!documentation) throw new Error("Missing documentation for storage example " + example.id);
    example.title = documentation.title;
    if (example.id === "S3") {
      example.query = example.query.replace(
        "-- Connections live for this workbench session. Run each statement in order.",
        "-- Connections live for this workbench session."
      );
    }
    const requires = documentation.requires || publicS3Requirement;
    example.query = documentedQuery({
      goal: documentation.goal,
      requires,
      multiStatement: documentation.multiStatement,
      query: example.query
    });
  }
  return examples;
}
