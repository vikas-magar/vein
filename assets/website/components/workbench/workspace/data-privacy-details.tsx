export default function DataPrivacyDetails() {
  return <>
    <p><strong>Local files.</strong> Selected Parquet files are registered with the browser worker and queried locally in WebAssembly.</p>
    <p><strong>Public samples.</strong> The TPC-H sample fetches its manifest from this site and reads Parquet objects from its public S3 bucket. Custom samples fetch the manifest URL and S3 location you enter.</p>
    <p><strong>Workspace.</strong> Query drafts and layout are saved in this browser's local storage. Keep credentials out of query text; use Session Secrets.</p>
    <p><strong>Secrets and results.</strong> Session secrets remain in worker memory until it stops or the source changes. Results stay in browser memory until released or evicted to stay within the memory budget.</p>
  </>;
}
