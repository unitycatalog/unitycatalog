import { describe, expect, it } from "vitest";
import { validateDomainTagKey } from "@/lib/domainTagKey";

describe("domain tag keys", () => {
  it.each([
    "",
    " ",
    " key",
    "key ",
    "key/name",
    "a\u0000b",
    "a\u007fb",
    "a\u0085b",
    "system.name",
    "uc.name",
    "x".repeat(257),
    "😀".repeat(129),
  ])("rejects invalid input %j", (value) => {
    expect(validateDomainTagKey(value)).toBeDefined();
  });
  it.each([
    "finance",
    "department code",
    "System.name",
    "x".repeat(256),
    "😀".repeat(128),
  ])("accepts free-form input %j", (value) => {
    expect(validateDomainTagKey(value)).toBeUndefined();
  });
});
