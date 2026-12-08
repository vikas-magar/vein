import { useState } from "react";
import { Button, SearchField, Input, Label } from "react-aria-components";
import useQueryLibrary from "../use-query-library";
import { useEngineSnapshot, useWorkspace } from "../workspace/hooks";
import Icon from "../icon";
import type { QueryExample } from "../workspace/contracts";
import TableEntry from "./table";

const EXAMPLE_GROUPS: { title: string; includes: (id: string) => boolean }[] = [
  { title: "Guided starters", includes: id => id.startsWith("START") },
  { title: "Storage examples", includes: id => !id.startsWith("START") && !/^Q\d+$/i.test(id) && id !== "HTTPURL" && id !== "AZURE" },
  { title: "TPC-H Q1–Q22", includes: id => /^Q\d+$/i.test(id) },
  { title: "HTTP and Azure examples", includes: id => id === "HTTPURL" || id === "AZURE" },
];

function exampleNote(query: string, label: string) {
  const prefix = `-- ${label}:`.toLowerCase();
  const line = query.split(/\r?\n/).find(value => value.toLowerCase().startsWith(prefix));
  return line?.slice(prefix.length).trim() ?? "";
}

export default function ExplorerPanel({ mode }: { mode: "explorer" | "examples" | "history" }) {
  const [filter, setFilter] = useState("");
  const library = useQueryLibrary();
  const engine = useEngineSnapshot();
  const dataset = engine.dataset;
  const { session, layout, openDirectory } = useWorkspace();
  const search = filter.toLowerCase().trim();
  const title = mode === "explorer" ? "Tables" : mode === "examples" ? "Examples" : "History";
  const examples: QueryExample[] = library.queries;
  const groupedExamples = EXAMPLE_GROUPS.map(group => ({
    ...group,
    items: examples.filter(item => group.includes(item.id)).filter(item =>
      [item.id, item.title, exampleNote(item.query, "Goal"), exampleNote(item.query, "Requires")]
        .join(" ").toLowerCase().includes(search)
    ),
  })).filter(group => group.items.length > 0);
  return <section className="ide-explorer" aria-label={`${title} explorer`}>
    <SearchField className="ide-search" value={filter} onChange={setFilter}>
      <Label className="ide-sr-only">Search {title.toLowerCase()}</Label>
      <Icon name="search" size={14} /><Input placeholder={`Find ${title.toLowerCase()}…`} />
    </SearchField>
    {mode === "explorer" && <div className="ide-source-heading">
      <span>DATA DIRECTORY</span><Button className="ide-tool" onPress={openDirectory} aria-label="Open data directory"><Icon name="folder" size={14} /></Button>
    </div>}
    <div className="ide-explorer-list">
      {mode === "explorer" && (dataset ? <>
        <div className="ide-tree-root"><Icon name="database" />{dataset.name}<span className="ide-dot" /></div>
        {dataset.tables.filter(table => table.toLowerCase().includes(search)).map(table =>
          <TableEntry key={`${dataset.id}:${table}`} table={table} sourceId={dataset.id} />)}
      </> : <div className="ide-explorer-empty"><Icon name="folder" size={26} /><strong>Bring your data</strong>
        <p>Select the directory containing your Parquet table folders. Files stay on your device.</p>
        <Button className="ide-primary" onPress={openDirectory}>Open data directory</Button></div>)}
      {mode === "examples" && <>
        <div className="ide-source-heading">TPC-H and SQL storage examples</div>
        {groupedExamples.map(group => <section key={group.title} aria-label={group.title} className="ide-example-group">
          <div className="ide-source-heading"><span>{group.title}</span><span>{group.items.length}</span></div>
          {group.items.map(item => {
            const goal = exampleNote(item.query, "Goal");
            const requires = exampleNote(item.query, "Requires");
            return <Button key={item.id} className="ide-example"
              onPress={() => layout.open(item.id + ".vein", item.query, "example:" + item.id)}>
              <span>{item.id}</span><div>
                <span className="ide-example-title">{item.title}</span>
                {goal && <small className="ide-example-goal">{goal}</small>}
                {requires && <small className="ide-example-requires">Requires: {requires}</small>}
              </div><Icon name="arrow" size={12} />
            </Button>;
          })}
        </section>)}
        {search && !groupedExamples.length && !library.loading && !library.error &&
          <p className="ide-explorer-note">No examples match “{filter}”.</p>}
        {library.loading && <p className="ide-explorer-note">Loading examples…</p>}
        {library.error && <p className="ide-error">{library.error}</p>}
      </>}
      {mode === "history" && <>
        <div className="ide-source-heading">RECENT EXECUTIONS</div>
        {session.history.filter(item => `${item.name} ${item.query}`.toLowerCase().includes(search)).map(item =>
          <Button key={item.id} className="ide-history" onPress={() => layout.open(item.name, item.query)}>
            <Icon name="file" size={14} /><div>{item.name}<small>{item.rows.toLocaleString()} rows · {item.elapsedMs.toFixed(1)} ms</small></div>
          </Button>)}
        {!session.history.length && <p className="ide-explorer-note">Successful query executions appear here.</p>}
      </>}
    </div>
  </section>;
}
