import Link from "next/link";
import { Button, Dialog, DialogTrigger, Heading, Modal, ModalOverlay, Input, SearchField, Label } from "react-aria-components";
import { useRef, useState } from "react";
import { assetUrl } from "../assets.mjs";
import { GITHUB_ISSUES_URL, GITHUB_REPOSITORY_URL } from "../github-links.mjs";
import { useActiveDocument, useWorkspace } from "./hooks";
import Icon from "../icon";
import Preferences from "./preferences";
import InstallCli from "./install";
import Wordmark from "../../wordmark";
import MobileMenu, { type WorkspacePanel } from "./mobile-menu";
import SessionSecrets from "./secrets";
import DataPrivacyDetails from "./data-privacy-details";

export default function WorkspaceHeader() {
  const [search, setSearch] = useState("");
  const [panel, setPanel] = useState<WorkspacePanel | null>(null);
  const menuButton = useRef<HTMLButtonElement>(null);
  function changePanel(target: WorkspacePanel, open: boolean) {
    setPanel(open ? target : null);
    if (!open) requestAnimationFrame(() => {
      if (menuButton.current?.getClientRects().length) menuButton.current.focus();
    });
  }
  const { layout, openDirectory, openSourcePicker, session } = useWorkspace();
  const id = useActiveDocument();
  const actions = [
    { name: "New query", run: () => layout.open("Untitled.vein", "") },
    { name: "Open local data directory", run: openDirectory },
    { name: "Choose data source / Load public S3 sample", run: openSourcePicker },
    { name: "Load custom S3 sample", run: () => {
      const location = window.prompt("Public S3 location", "s3://bucket/prefix");
      if (!location) return;
      const manifestUrl = window.prompt("Sample manifest URL");
      if (manifestUrl) session.loadS3Sample({location, manifestUrl, name: "S3 sample"});
    } },
    { name: "Stop execution", run: session.stop },
    { name: "Release current result", run: () => session.releaseResult(id) },
  ];
  return <header className="ide-header">
    <Link href="/" className="ide-brand"><img src={assetUrl("vein.svg")} width={30} height={30} alt="" /><Wordmark /></Link>
    <span className="ide-tagline">Query your data. Keep it local.</span>
    <InstallCli />
    <span className="ide-toolbar-spacer" />
    <SessionSecrets />
    <DialogTrigger isOpen={panel === "privacy"} onOpenChange={open => changePanel("privacy", open)}>
      <Button className="ide-command">Data &amp; privacy</Button>
      <ModalOverlay className="ide-modal-overlay"><Modal className="ide-modal"><Dialog>
        {({ close }) => <><Heading slot="title">Data &amp; privacy</Heading>
          <DataPrivacyDetails />
          <div className="ide-confirm-actions"><Button className="ide-tool" onPress={close}>Close</Button></div>
        </>}
      </Dialog></Modal></ModalOverlay>
    </DialogTrigger>
    <DialogTrigger isOpen={panel === "commands"} onOpenChange={open => changePanel("commands", open)}>
      <Button className="ide-command"><Icon name="search" size={13} /><span>Commands</span></Button>
      <ModalOverlay className="ide-modal-overlay"><Modal className="ide-modal"><Dialog>
        {({ close }) => <><Heading slot="title">Workspace commands</Heading>
          <SearchField className="ide-search" value={search} onChange={setSearch}><Label className="ide-sr-only">Find a command</Label><Input autoFocus placeholder="Find a command…" /></SearchField>
          {actions.filter(action => action.name.toLowerCase().includes(search.toLowerCase())).map(action =>
            <Button key={action.name} className="ide-command-item" onPress={() => { action.run(); close(); }}>{action.name}</Button>)}
          <Button className="ide-tool" onPress={close}>Close</Button></>}
      </Dialog></Modal></ModalOverlay>
    </DialogTrigger>
    <Link className="ide-docs" href="/docs/">Documentation<Icon name="arrow" size={13} /></Link>
    <a className="ide-github-link ide-github-link-primary" href={GITHUB_ISSUES_URL} target="_blank" rel="noreferrer"><span>Report an issue</span><span aria-hidden="true">↗</span></a>
    <a className="ide-github-link" href={GITHUB_REPOSITORY_URL} target="_blank" rel="noreferrer"><span className="ide-github-star-icon" aria-hidden="true">★</span><span>Star on GitHub</span><span aria-hidden="true">↗</span></a>
    <Preferences isOpen={panel === "settings"} onOpenChange={open => changePanel("settings", open)} />
    <MobileMenu triggerRef={menuButton} onOpen={setPanel} />
  </header>;
}
