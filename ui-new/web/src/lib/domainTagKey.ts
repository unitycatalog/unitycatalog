// The server counts tag keys in UTF-16 code units, as JavaScript strings do.
export function validateDomainTagKey(key: string): string | undefined {
  if (!key || key.length > 256) return "Tag key must be 1–256 UTF-16 units.";
  if (key.trim() !== key)
    return "Tag key must not start or end with whitespace.";
  if (/[\u0000-\u001f\u007f-\u009f]/.test(key))
    return "Tag key must not contain control characters.";
  if (key.includes("/")) return "Tag key must not contain '/'.";
  if (key.startsWith("system.") || key.startsWith("uc."))
    return "Tag key uses a reserved prefix.";
  return undefined;
}
