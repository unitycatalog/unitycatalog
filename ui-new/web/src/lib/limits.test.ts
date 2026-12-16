import { describe, expect, it } from "vitest";
import {
  PAGE_BODY_MAX_BYTES,
  utf16Length,
  utf8Length,
  truncateUtf16,
} from "@/lib/limits";

// A supplementary character (outside the BMP) is one code point but two
// UTF-16 code units, so code-point counts disagree with the server's.
const astral = String.fromCodePoint(0x1d54f); // "𝕏"

describe("page limits", () => {
  it("utf16Length counts code units, not code points", () => {
    expect(utf16Length("")).toBe(0);
    expect(utf16Length("abc")).toBe(3);
    expect(utf16Length("é")).toBe(1); // U+00E9, BMP
    expect(utf16Length("€")).toBe(1); // U+20AC, BMP
    expect(utf16Length("😀")).toBe(2); // U+1F600, supplementary
    expect(utf16Length(astral.repeat(3))).toBe(6);
  });

  it("utf8Length counts bytes per code point width", () => {
    expect(utf8Length("a")).toBe(1); // 1 byte
    expect(utf8Length("é")).toBe(2); // 2 bytes
    expect(utf8Length("€")).toBe(3); // 3 bytes
    expect(utf8Length("😀")).toBe(4); // 4 bytes
    expect(utf8Length("aé€😀")).toBe(10);
  });

  it("truncateUtf16 keeps strings within the limit", () => {
    expect(truncateUtf16("", 5)).toBe("");
    expect(truncateUtf16("abc", 5)).toBe("abc");
    expect(truncateUtf16("abcde", 5)).toBe("abcde");
    expect(truncateUtf16("abcdef", 5)).toBe("abcde");
    expect(truncateUtf16(astral.repeat(150), 200)).toBe(astral.repeat(100));
  });

  it("truncateUtf16 does not split a surrogate pair at the cut", () => {
    // 99 BMP units + one supplementary pair = 101 units; cut at 100 would
    // split the pair, so it moves to 99.
    const text = "a".repeat(99) + "😀";
    expect(text.length).toBe(101);
    const cut = truncateUtf16(text, 100);
    expect(cut).toBe("a".repeat(99));
    expect(cut.length).toBe(99);
    // An already-lone high surrogate at the cut is kept as-is.
    const lone = "a".repeat(9) + "\ud800b";
    expect(truncateUtf16(lone, 10)).toBe("a".repeat(9) + "\ud800");
    // A pair that ends exactly at the limit is preserved.
    expect(truncateUtf16(astral.repeat(3), 4)).toBe(astral.repeat(2));
  });

  it("matches the server's byte limit for the body", () => {
    expect(PAGE_BODY_MAX_BYTES).toBe(1048576);
  });
});
