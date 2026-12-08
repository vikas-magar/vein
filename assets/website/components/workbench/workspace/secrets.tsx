import {useRef, useState} from "react";
import {Button, Dialog, DialogTrigger, Heading, Input, Label, Modal, ModalOverlay} from "react-aria-components";
import {useEngineSnapshot, useWorkspace} from "./hooks";

export default function SessionSecrets() {
  const {session} = useWorkspace();
  const engine = useEngineSnapshot();
  const [open, setOpen] = useState(false);
  const [busy, setBusy] = useState(false);
  const [showValue, setShowValue] = useState(false);
  const [message, setMessage] = useState("");
  const nameInput = useRef<HTMLInputElement>(null);
  const valueInput = useRef<HTMLInputElement>(null);
  const ready = engine.phase === "ready";

  async function save(event: React.FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const name = nameInput.current?.value.trim() ?? "";
    const value = valueInput.current?.value ?? "";
    if (!name || !value) return;
    setBusy(true);
    setMessage("");
    try {
      await session.setSecret(name, value);
      setMessage(`Saved “${name}” for this session.`);
      if (nameInput.current) nameInput.current.value = "";
    } catch (cause) {
      setMessage("Could not save secret: " + (cause instanceof Error ? cause.message : String(cause)));
    } finally {
      if (valueInput.current) valueInput.current.value = "";
      setBusy(false);
    }
  }

  async function remove(name: string) {
    setBusy(true);
    setMessage("");
    try {
      await session.removeSecret(name);
      setMessage(`Removed “${name}”.`);
    } catch (cause) {
      setMessage("Could not remove secret: " + (cause instanceof Error ? cause.message : String(cause)));
    } finally {
      setBusy(false);
    }
  }

  function clearInputs() {
    if (nameInput.current) nameInput.current.value = "";
    if (valueInput.current) valueInput.current.value = "";
    setShowValue(false);
  }

  return <DialogTrigger isOpen={open} onOpenChange={value => {
    setOpen(value);
    if (!value) clearInputs();
  }}>
    <Button className="ide-command" isDisabled={!ready} title="Manage session secrets">Secrets</Button>
    <ModalOverlay className="ide-modal-overlay">
      <Modal className="ide-modal ide-secrets-modal"><Dialog>
        {({close}) => <>
          <Heading slot="title">Session secrets</Heading>
          <p className="ide-secrets-note">Use <code>SECRET('name')</code> in provider options. Values stay here until the worker stops or the data source changes.</p>
          <form className="ide-secrets-form" onSubmit={save}>
            <div className="ide-secrets-field">
              <Label htmlFor="vein-secret-name">Name</Label>
              <Input ref={nameInput} id="vein-secret-name" autoComplete="off" required />
            </div>
            <div className="ide-secrets-field">
              <Label htmlFor="vein-secret-value">Value</Label>
              <div className="ide-secrets-value">
                <Input ref={valueInput} id="vein-secret-value" type={showValue ? "text" : "password"}
                  autoComplete="new-password" spellCheck={false} required />
                <Button className="ide-tool" type="button" aria-pressed={showValue}
                  onPress={() => setShowValue(!showValue)}>{showValue ? "Hide" : "Show"}</Button>
              </div>
            </div>
            <Button className="ide-primary" type="submit" isDisabled={!ready || busy}>Add or update</Button>
          </form>
          <section className="ide-secrets-list" aria-label="Saved secrets">
            <strong>Saved names</strong>
            {!engine.secretNames?.length && <p className="ide-secrets-empty">No secrets in this session.</p>}
            {engine.secretNames?.map(name => <div className="ide-secrets-row" key={name}>
              <code>{name}</code>
              <Button className="ide-tool" aria-label={`Remove secret ${name}`}
                onPress={() => remove(name)} isDisabled={!ready || busy}>Remove</Button>
            </div>)}
          </section>
          <div className="ide-confirm-actions">
            {message && <span role="status" className="ide-secrets-message">{message}</span>}
            <Button className="ide-tool" onPress={close}>Done</Button>
          </div>
        </>}
      </Dialog></Modal>
    </ModalOverlay>
  </DialogTrigger>;
}
