import { useEffect, useRef, useState, type ReactNode } from "react";
import { Trash2 } from "lucide-react";
import { toast } from "sonner";
import { describeError } from "@/lib/errors";
import { Button } from "@/components/ui/button";
import {
  Dialog,
  DialogClose,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
  DialogTrigger,
} from "@/components/ui/dialog";
import { Input } from "@/components/ui/input";

// DeleteAction asks the user to type the entity name before deleting it. Like
// Edit and Create, it is shown to everyone: UC decides who may delete, through
// ownership, MANAGE, or a parent's ownership, which the UI cannot work out
// itself. A refusal shows in a toast unless a caller supplies dialog details.
// The confirmation names the entity type, because the typed delete RPC refuses
// an object of any other type.
export default function DeleteAction({
  entityName,
  entityType,
  triggerLabel = `Delete ${entityType}`,
  onDelete,
  onDeleted,
  confirmationNotice,
  renderFailure,
}: {
  entityName: string;
  entityType: string;
  triggerLabel?: string;
  onDelete: () => Promise<unknown>;
  onDeleted?: () => void;
  confirmationNotice?: ReactNode;
  renderFailure?: (error: unknown) => ReactNode;
}) {
  const [open, setOpen] = useState(false);
  const [confirmation, setConfirmation] = useState("");
  const [deleting, setDeleting] = useState(false);
  const [failure, setFailure] = useState<{ error: unknown }>();
  const failureRef = useRef<HTMLDivElement>(null);
  useEffect(() => {
    if (failure) failureRef.current?.focus();
  }, [failure]);

  const setDialogOpen = (nextOpen: boolean) => {
    setConfirmation("");
    setFailure(undefined);
    setOpen(nextOpen);
  };

  const remove = async () => {
    setDeleting(true);
    try {
      await onDelete();
      toast.success(`${capitalize(entityType)} deleted`);
      setDialogOpen(false);
      onDeleted?.();
    } catch (error) {
      if (renderFailure) setFailure({ error });
      else toast.error(describeError(error, `Failed to delete ${entityType}`));
    } finally {
      setDeleting(false);
    }
  };

  return (
    <Dialog open={open} onOpenChange={setDialogOpen}>
      <DialogTrigger asChild>
        <Button variant="destructive" size="sm">
          <Trash2 className="h-4 w-4" />
          {triggerLabel}
        </Button>
      </DialogTrigger>
      <DialogContent className="sm:max-w-md" showCloseButton={!failure}>
        <DialogHeader>
          <DialogTitle>
            Delete {entityType} {entityName}?
          </DialogTitle>
          <DialogDescription>
            {failure ? (
              "Nothing was deleted."
            ) : (
              <>
                This cannot be undone. Enter <strong>{entityName}</strong> to
                confirm.
              </>
            )}
          </DialogDescription>
        </DialogHeader>
        {failure && renderFailure ? (
          <>
            <div
              ref={failureRef}
              role="alert"
              tabIndex={-1}
              className="min-w-0 [overflow-wrap:anywhere] text-sm"
            >
              {renderFailure(failure.error)}
            </div>
            <DialogFooter>
              <DialogClose asChild>
                <Button variant="outline">Close</Button>
              </DialogClose>
            </DialogFooter>
          </>
        ) : (
          <>
            {confirmationNotice}
            <Input
              value={confirmation}
              onChange={(event) => setConfirmation(event.target.value)}
              aria-label={`Enter ${entityName} to confirm`}
              autoComplete="off"
            />
            <DialogFooter>
              <DialogClose asChild>
                <Button variant="outline">Cancel</Button>
              </DialogClose>
              <Button
                variant="destructive"
                disabled={confirmation !== entityName || deleting}
                onClick={remove}
              >
                {deleting ? "Deleting…" : "Delete permanently"}
              </Button>
            </DialogFooter>
          </>
        )}
      </DialogContent>
    </Dialog>
  );
}

function capitalize(text: string) {
  return text.charAt(0).toUpperCase() + text.slice(1);
}
