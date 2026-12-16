import { Button } from "@/components/ui/button";
import { KNOWN_PAGE_TYPES, pageTypeLabel } from "@/lib/typedPages";

// PageTypeFilter offers All and one chip per known page type.
export default function PageTypeFilter({
  value,
  onChange,
}: {
  value?: string;
  onChange: (value?: string) => void;
}) {
  return (
    <div
      role="group"
      aria-label="Type"
      className="flex flex-wrap items-center gap-2"
    >
      <Chip active={!value} onClick={() => onChange(undefined)}>
        All
      </Chip>
      {KNOWN_PAGE_TYPES.map((type) => (
        <Chip key={type} active={value === type} onClick={() => onChange(type)}>
          {pageTypeLabel(type)}
        </Chip>
      ))}
    </div>
  );
}

function Chip({
  active,
  onClick,
  children,
}: {
  active: boolean;
  onClick: () => void;
  children: string;
}) {
  return (
    <Button
      type="button"
      size="sm"
      variant={active ? "default" : "outline"}
      aria-pressed={active}
      onClick={onClick}
    >
      {children}
    </Button>
  );
}
