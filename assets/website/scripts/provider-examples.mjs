export function providerExamples(sample, nationObjectPath) {
  const sampleRoot = sample.location.replace(/^s3:\/\//, "");
  const [bucket, ...prefixParts] = sampleRoot.split("/");
  const objectPath = [...prefixParts, nationObjectPath].filter(Boolean).join("/");
  const httpUrl = `https://${bucket}.s3.${sample.region}.amazonaws.com/${objectPath}`;

  return [
    {
      id: "HTTPURL",
      slug: "http-parquet-object",
      title: "Read one Parquet object over HTTP",
      columns: ["n_nationkey", "n_name"],
      query: `-- Direct HTTP reads require CORS plus HEAD and byte-range GET support.\n`
        + `FROM '${httpUrl}' WITH (format = 'parquet')\n`
        + `|> WHERE n_regionkey = 0 |> SELECT n_nationkey, n_name`,
    },
    {
      id: "AZURE",
      slug: "azure-blob-connection-template",
      title: "Azure: Read a TPC-H nation object (template)",
      columns: ["n_nationkey", "n_name"],
      query: `-- Template: use a TPC-H nation Parquet object with n_nationkey and n_name.\n`
        + `-- YOUR_OBJECT.parquet is relative to YOUR_PREFIX. Add the account values in Secrets.\n`
        + `CREATE OR REPLACE CONNECTION azure_demo TO 'azblob://YOUR_CONTAINER/YOUR_PREFIX' `
        + `WITH (account_name = SECRET('azure_account'), account_key = SECRET('azure_key'));\n`
        + `FROM @azure_demo('YOUR_OBJECT.parquet') WITH (format = 'parquet')\n`
        + `|> SELECT n_nationkey, n_name;\nDROP CONNECTION azure_demo;`,
    },
  ];
}
