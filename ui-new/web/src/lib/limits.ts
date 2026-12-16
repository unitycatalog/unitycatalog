// Page limits, mirroring the server's validation. The server (Java) counts
// text in UTF-16 code units (String.length) and the body in UTF-8 bytes, so
// the editor has to measure the same way or valid input gets a 400.

export const PAGE_NAME_MAX_UNITS = 200;
export const PAGE_DESCRIPTION_MAX_UNITS = 4096;
export const PAGE_BODY_MAX_BYTES = 1048576; // 1 MiB
export const PAGE_SYNONYMS_MAX = 50;
export const SYNONYM_MAX_UNITS = 200;

// A "character" is one UTF-16 code unit, as on the server.
export const utf16Length = (s: string) => s.length;

const encoder = new TextEncoder();

export const utf8Length = (s: string) => encoder.encode(s).length;

// Cut s to at most max UTF-16 units without splitting a surrogate pair: a cut
// that would land between the two units of a pair moves one unit earlier.
export function truncateUtf16(s: string, max: number): string {
  if (s.length <= max) return s;
  let cut = max;
  if (
    isHighSurrogate(s.charCodeAt(cut - 1)) &&
    isLowSurrogate(s.charCodeAt(cut))
  ) {
    cut -= 1;
  }
  return s.slice(0, cut);
}

const isHighSurrogate = (unit: number) => unit >= 0xd800 && unit <= 0xdbff;
const isLowSurrogate = (unit: number) => unit >= 0xdc00 && unit <= 0xdfff;
