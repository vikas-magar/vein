import Link from "next/link";
import InlineExample from "../../components/workbench/examples/inline";
import HighlightedCode from "../../components/workbench/query/highlight";
import { GITHUB_ISSUES_URL } from "../../components/workbench/github-links.mjs";

const shipmentsQuery = "FROM lineitem\n|> WHERE l_shipmode = 'MAIL'\n|> AGGREGATE count(*) AS shipments";

export const metadata = { title: "Documentation" };

export default function DocsPage() {
  return <div className="page-width document-layout">
    <aside className="docs-nav"><p className="eyebrow">GET STARTED</p>
      <a href="#overview">Introduction</a><a href="#quick-start">CLI quick start</a>
      <a href="#data-layout">Data directories</a><a href="#pipe">Write a query</a>
      <a href="#examples">Examples</a><a href="#workspace">Browser workspace</a><a href="#limits">Alpha status</a>
    </aside>
    <article className="document">
      <p className="eyebrow">VEIN DOCUMENTATION</p>
      <h1>Explore your data.<br />Keep it local.</h1>
      <p className="document-lead" id="overview">Vein is a single-node analytical engine with composable Pipe queries. Use the native CLI or run the same engine as WebAssembly inside your browser.</p>
      <section id="quick-start"><h2>Run your first query</h2>
        <p>Set your table-directory root and pass the query as one quoted argument.</p>
        <pre><code>{`VEIN_DATA_DIR=/path/to/tpch cargo run -p cli -- "
FROM lineitem
|> AGGREGATE count(*) AS row_count
"`}</code></pre>
      </section>
      <section id="data-layout"><h2>Choose a data directory</h2>
        <p>Each table has its own folder. Vein discovers Parquet files and reads their metadata when the table is queried.</p>
        <pre><code>{`tpch/
├── lineitem/
│   ├── lineitem.1.parquet
│   └── lineitem.2.parquet
├── orders/
│   └── orders.parquet
└── customer/
    └── customer.parquet`}</code></pre>
        <p>In the browser, choose the <code>tpch</code> directory. Registration keeps file references; it does not upload or preload the complete dataset. Queries read requested byte ranges locally.</p>
      </section>
      <section id="pipe"><h2>Compose a query, one stage at a time</h2>
        <p>Start with <code>FROM</code>, then add filters, joins, projections and aggregates. Open the editor below to run this example against a TPC-H dataset.</p>
        <InlineExample id="shipments" query={shipmentsQuery}><HighlightedCode query={shipmentsQuery} /></InlineExample>
        <p>The editor runs the real Vein engine. Click <strong>Edit &amp; run</strong>, then press Run. If no source is loaded, choose a data source when prompted. This query requires a <code>lineitem</code> table; no simulated results are displayed.</p>
      </section>
      <section id="examples"><h2>Choose an example</h2>
        <p>The workbench Examples panel starts with four guided queries. Try them in order for a gradual introduction; each query runs independently:</p>
        <ol>
          <li><strong>Preview a table</strong> — inspect a few rows from <code>nation</code>.</li>
          <li><strong>Filter and choose columns</strong> — keep one region and select two columns.</li>
          <li><strong>Count by group</strong> — aggregate nations by region.</li>
          <li><strong>Join two tables</strong> — add each region name to its nations.</li>
        </ol>
        <p>These starters need the TPC-H <code>nation</code> table; the join also needs <code>region</code>. Choose <strong>Try public sample</strong> or use <strong>Open local data</strong> to select a local TPC-H directory.</p>
        <p><strong>Storage examples</strong> cover S3 connections, file listings, prefixes and objects; direct HTTPS Parquet reads; and an Azure template. Load any data source first to start the browser engine. The public sample fetches its manifest from this site and Parquet files from public S3. Local files are queried in the browser without being uploaded.</p>
        <ul>
          <li><strong>Direct HTTPS:</strong> use a public Parquet object whose server allows this site's origin, HEAD, and byte-range GET requests.</li>
          <li><strong>Azure template:</strong> use a TPC-H nation Parquet object with <code>n_nationkey</code> and <code>n_name</code>. Set the container and object path relative to the connection prefix, add Secrets named <code>azure_account</code> and <code>azure_key</code>, and configure Azure CORS for this site's origin and byte-range reads.</li>
          <li><strong>Authenticated S3 template:</strong> set <code>YOUR_PREFIX</code> to the parent of the <code>nation/</code> folder, enter the bucket region, and add Secrets named <code>key</code> and <code>secret</code>. The credentials need <code>s3:ListBucket</code> and <code>s3:GetObject</code> access to those files. In the browser, configure bucket CORS for this site's origin, HEAD, and byte-range GET requests; CLI use does not need browser CORS.</li>
        </ul>
        <p>See <strong>Data &amp; privacy</strong> in the workspace for data-handling details.</p>
        <p><strong>TPC-H Q1–Q22</strong> are advanced benchmark queries. Each example states its goal and required tables. Use them with a compatible TPC-H dataset; the catalog demonstrates common filters, joins, subqueries, grouping, aggregates and date or string expressions, but is not a complete language reference.</p>
        <p><strong>Multi-statement examples</strong> run one statement at a time. Put the cursor inside a statement and press Run; follow the comments in order, including the cleanup statement.</p>
      </section>
      <section id="workspace"><h2>A workspace that stays with you</h2>
        <ul><li>Open guided, storage or TPC-H examples from the Examples panel as independent query tabs.</li>
          <li>Execute with <code>Ctrl+Enter</code> or <code>⌘+Enter</code>.</li>
          <li>Resize and dock panels, inspect results, and export Arrow IPC.</li>
          <li>Query drafts and layout are saved locally. After a page reload, select your data source again.</li>
          <li>Stopping execution terminates the Worker. The selected data source remains available in the current page session for reconnecting on the next run.</li>
        </ul>
        <Link className="button button-secondary" href="/">Open workspace ↗</Link>
      </section>
      <section id="limits"><h2>Alpha status and limits</h2>
        <p>Vein is in early alpha and supports all major desktop and mobile browsers. Parquet is the supported table format.</p>
        <p>Browser mode is read-only and does not provide disk spill. Query state and result buffers must fit available browser memory. Parquet codec support and query coverage are still under development.</p>
        <p>Report bugs through <a href={GITHUB_ISSUES_URL} target="_blank" rel="noreferrer">GitHub Issues</a>. Include your browser, OS, query or example ID, and steps to reproduce. Do not include private data, credentials, or Secrets.</p>
        <p>Results use a virtualized grid and exact decimal formatting. Rendering reuses Arrow columns; file-to-WASM reads, result encoding and text display still require allocations. Vein does not currently expose a stable JDBC or Flight SQL endpoint.</p>
      </section>
    </article>
  </div>;
}
