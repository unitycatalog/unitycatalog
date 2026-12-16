import { useRef, useState, type FormEvent, type ReactNode } from "react";
import { Plus } from "lucide-react";
import { toast } from "sonner";
import { describeError } from "@/lib/errors";
import { Button } from "@/components/ui/button";
import {
  Dialog,
  DialogClose,
  DialogContent,
  DialogFooter,
  DialogTitle,
  DialogTrigger,
} from "@/components/ui/dialog";

export default function EntityFormDialog({
  title,
  triggerLabel,
  submitLabel = "Create",
  children,
  onSubmit,
}: {
  title: string;
  triggerLabel: string;
  submitLabel?: string;
  children: ReactNode;
  onSubmit: (form: FormData) => Promise<unknown>;
}) {
  const [open, setOpen] = useState(false);
  const [saving, setSaving] = useState(false);
  const openSequence = useRef(0);

  const changeOpen = (nextOpen: boolean) => {
    if (nextOpen) openSequence.current += 1;
    setOpen(nextOpen);
  };

  const submit = async (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    const sequence = openSequence.current;
    setSaving(true);
    try {
      const result = await onSubmit(new FormData(event.currentTarget));
      if (result === false) return;
      toast.success(`${title} complete`);
      if (openSequence.current === sequence) setOpen(false);
    } catch (error) {
      toast.error(describeError(error, `${title} failed`));
    } finally {
      setSaving(false);
    }
  };

  return (
    <Dialog open={open} onOpenChange={changeOpen}>
      <DialogTrigger asChild>
        <Button size="sm">
          <Plus className="h-4 w-4" />
          {triggerLabel}
        </Button>
      </DialogTrigger>
      <DialogContent
        aria-describedby={undefined}
        className="max-h-[90vh] overflow-auto"
      >
        <form onSubmit={submit}>
          <DialogTitle>{title}</DialogTitle>
          <div className="mt-4 space-y-4">{children}</div>
          <DialogFooter className="mt-5">
            <DialogClose asChild>
              <Button type="button" variant="outline">
                Cancel
              </Button>
            </DialogClose>
            <Button type="submit" disabled={saving}>
              {saving ? "Saving…" : submitLabel}
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  );
}
