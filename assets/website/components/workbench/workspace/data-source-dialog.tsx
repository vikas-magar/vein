import { Button, Dialog, Heading, Modal, ModalOverlay } from "react-aria-components";
import DataPrivacyDetails from "./data-privacy-details";

export default function DataSourceDialog({
  isOpen, onOpenChange, onOpenLocal, onLoadPublicSample
}: {
  isOpen: boolean;
  onOpenChange: (open: boolean) => void;
  onOpenLocal: () => void;
  onLoadPublicSample: () => void;
}) {
  return <ModalOverlay isOpen={isOpen} onOpenChange={onOpenChange} className="ide-modal-overlay">
    <Modal className="ide-modal"><Dialog>
      <Heading slot="title">Choose a data source</Heading>
      <DataPrivacyDetails />
      <div className="ide-confirm-actions">
        <Button className="ide-primary" onPress={onOpenLocal}>Open local data</Button>
        <Button className="ide-tool" onPress={onLoadPublicSample}>Load public sample</Button>
        <Button className="ide-tool" onPress={() => onOpenChange(false)}>Cancel</Button>
      </div>
    </Dialog></Modal>
  </ModalOverlay>;
}
