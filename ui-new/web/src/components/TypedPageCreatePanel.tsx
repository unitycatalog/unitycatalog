import { useLayoutEffect, useRef, type RefObject } from "react";
import { toast } from "sonner";
import type { Page } from "@/gen/uc/v1/page_pb";
import { useListDomains } from "@/hooks/domains";
import { useCreatePage } from "@/hooks/pages";
import { createPageInput, type PageValues } from "@/lib/typedPages";
import PageEditor from "@/components/PageEditor";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";

const titles = {
  PROPERTY: "Add property",
  RELATIONSHIP: "Create new relationship",
} as const;

// TypedPageCreatePanel is a right-side panel that creates a property or a
// relationship of a class. The class fixes the domain, and the new page is
// attached to it: a property applies to the class, and a relationship starts
// at it. The type is the panel's kind, and the class can be changed in the form.
export default function TypedPageCreatePanel({
  kind,
  classPage,
  onClose,
  onCreated,
  returnFocusTo,
}: {
  kind: "PROPERTY" | "RELATIONSHIP";
  classPage: Page;
  onClose: () => void;
  onCreated: (page: Page) => void;
  // A stable element that focus returns to on close, for an opener that
  // unmounts before the panel opens.
  returnFocusTo?: RefObject<HTMLElement | null>;
}) {
  const createPage = useCreatePage();
  const domains = useListDomains();
  // The control that opened the panel. Its focus is returned on close.
  const openerRef = useRef<HTMLElement | null>(null);
  useLayoutEffect(() => {
    openerRef.current = document.activeElement as HTMLElement | null;
  }, []);
  // A retry of the same content reuses its request ID, so a lost response
  // cannot create the page twice. Changed content gets a new ID.
  const attempt = useRef<{ payloadKey: string; requestId: string } | null>(
    null,
  );
  const initialValues: PageValues = {
    displayName: "",
    description: "",
    synonyms: [],
    body: "",
    domain: classPage.domain,
    pageType: kind,
    ...(kind === "PROPERTY"
      ? { appliesTo: classPage.name }
      : { origin: classPage.name }),
  };

  const save = async (values: PageValues) => {
    const payload = createPageInput(values);
    const payloadKey = JSON.stringify(payload);
    if (attempt.current?.payloadKey !== payloadKey) {
      attempt.current = { payloadKey, requestId: crypto.randomUUID() };
    }
    const response = await createPage.mutateAsync({
      ...payload,
      requestId: attempt.current.requestId,
    });
    if (!response.page) throw new Error("Create page returned no page");
    toast.success(
      kind === "PROPERTY" ? "Property created" : "Relationship created",
    );
    onCreated(response.page);
  };

  return (
    <Dialog
      open
      onOpenChange={(open) => {
        if (!open) onClose();
      }}
    >
      <DialogContent
        onCloseAutoFocus={(event) => {
          event.preventDefault();
          (returnFocusTo?.current ?? openerRef.current)?.focus();
        }}
        className="top-0 right-0 left-auto h-full max-h-none w-full max-w-xl translate-x-0 translate-y-0 gap-4 overflow-y-auto rounded-none sm:max-w-xl"
      >
        <DialogHeader>
          <DialogTitle>{titles[kind]}</DialogTitle>
          <DialogDescription>
            {kind === "PROPERTY"
              ? "Creates a new property on the selected class. It uses that class's domain unless you choose another."
              : "Creates a new relationship from the selected origin class. It uses that class's domain unless you choose another."}
          </DialogDescription>
        </DialogHeader>
        <PageEditor
          mode="create"
          fixedType={kind}
          domains={domains.data?.domains}
          followClassDomain
          initialValues={initialValues}
          onSave={save}
          onCancel={onClose}
        />
      </DialogContent>
    </Dialog>
  );
}
