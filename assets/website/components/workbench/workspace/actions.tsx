import { useCallback, useMemo, useRef, useState } from "react";
import { DEFAULT_S3_SAMPLE, type WorkspaceSession } from "./session";
import type { WorkspaceLayout } from "../layout/controller";
import { useOutputNavigation } from "./output-navigation";
import DataSourceDialog from "./data-source-dialog";

/** Shared directory/run flow for the full workbench and inline documentation editors. */
export function useWorkspaceActions(session: WorkspaceSession, layout: WorkspaceLayout) {
  useOutputNavigation(session, layout);
  const input = useRef<HTMLInputElement>(null);
  const [sourceChoiceOpen, setSourceChoiceOpen] = useState(false);
  const openDirectory = useCallback(() => {
    setSourceChoiceOpen(false);
    input.current?.click();
  }, []);
  const openSourcePicker = useCallback(() => setSourceChoiceOpen(true), []);
  const loadPublicSample = useCallback(() => {
    setSourceChoiceOpen(false);
    session.loadS3Sample(DEFAULT_S3_SAMPLE);
  }, [session]);
  const run = useCallback((id: string, query?: string, statementNumber?: number) => {
    if (!session.documents.get(id)?.text.trim() || ["running", "loading"].includes(session.snapshot.phase)) return;
    layout.selectDocument(id);
    layout.showResults();
    if (!session.snapshot.dataset) {
      setSourceChoiceOpen(true);
      return;
    }
    session.run(id, query, statementNumber);
  }, [session, layout]);
  const onChange = useCallback((event: React.ChangeEvent<HTMLInputElement>) => {
    const files = Array.from(event.currentTarget.files ?? []);
    event.currentTarget.value = "";
    if (files.length) session.load(files);
  }, [session]);
  const value = useMemo(() => ({
    session, layout, openDirectory, openSourcePicker, run
  }), [session, layout, openDirectory, openSourcePicker, run]);
  const directoryInput = <input ref={input} type="file" multiple hidden {...{ webkitdirectory: "" }}
    aria-label="Choose data directory" onChange={onChange} />;
  const sourceChoiceDialog = <DataSourceDialog isOpen={sourceChoiceOpen}
    onOpenChange={setSourceChoiceOpen} onOpenLocal={openDirectory}
    onLoadPublicSample={loadPublicSample} />;
  return { value, directoryInput, sourceChoiceDialog, run };
}
