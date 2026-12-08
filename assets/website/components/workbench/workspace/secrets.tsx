import {useRef, useState} from "react";
import {Button, Dialog, DialogTrigger, Heading, Input, Label, Modal, ModalOverlay} from "react-aria-components";
import {useEngineSnapshot, useWorkspace} from "./hooks";

export default function SessionSecrets() {
    const {session} = useWorkspace();
    const engine = useEngineSnapshot();
    const [open, setOpen] = useState(false);
    const [busy, setBusy] = useState(false);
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
            setMessage("Secret is available for this worker session.");
            if (nameInput.current) nameInput.current.value = "";
            if (valueInput.current) valueInput.current.value = "";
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
            setMessage("Removed secret '" + name + "'.");
        } catch (cause) {
            setMessage("Could not remove secret: " + (cause instanceof Error ? cause.message : String(cause)));
        } finally {
            setBusy(false);
        }
    }

    return <DialogTrigger isOpen={open} onOpenChange={value => {
        setOpen(value);
        if (!value && valueInput.current) valueInput.current.value = "";
    }}>
        <Button className="ide-command" isDisabled={!ready}
                title="Manage in-memory browser credentials">Secrets</Button>
        <ModalOverlay className="ide-modal-overlay">
            <Modal className="ide-modal"><Dialog>
                {({close}) => <>
                    <Heading slot="title">Session secrets</Heading>
                    <p>Values stay in the browser worker, are never saved with your workspace, and clear when the worker
                        stops, reloads, or you change data sources.</p>
                    <p>Use <code>SECRET('name')</code> where a storage option accepts a secret reference.</p>
                    <form onSubmit={save}>
                        <Label htmlFor="vein-secret-name">Secret name</Label>
                        <Input ref={nameInput} id="vein-secret-name" autoComplete="off" required/>
                        <Label htmlFor="vein-secret-value">Secret value</Label>
                        <Input ref={valueInput} id="vein-secret-value" type="password"
                               autoComplete="new-password" spellCheck={false} required/>
                        <Button className="ide-command-item" type="submit" isDisabled={!ready || busy}>Save
                            secret</Button>
                    </form>
                    <div aria-label="Stored secret names">
                        <strong>Available names</strong>
                        {!engine.secretNames?.length && <p>No secrets stored in this worker session.</p>}
                        {engine.secretNames?.map(name => <div key={name}>
                            <code>{name}</code>
                            <Button className="ide-tool" onPress={() => remove(name)} isDisabled={busy}>Remove</Button>
                        </div>)}
                    </div>
                    {message && <p role="status">{message}</p>}
                    <Button className="ide-tool" onPress={close}>Close</Button>
                </>}
            </Dialog></Modal>
        </ModalOverlay>
    </DialogTrigger>;
}
