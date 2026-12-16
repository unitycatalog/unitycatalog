import { describe, expect, it } from "vitest";
import { Code, ConnectError } from "@connectrpc/connect";
import { describeError } from "@/lib/errors";

describe("describeError", () => {
  it("preserves specific permission-denied Connect error messages", () => {
    expect(
      describeError(
        new ConnectError(
          "[permission_denied] Only model version creator can finalize model version",
          Code.PermissionDenied,
        ),
      ),
    ).toBe("Only model version creator can finalize model version");
  });

  it.each([
    "Access denied.",
    "Access denied",
    "Permission denied",
    "",
    "permission_denied",
    "Unity Catalog request failed",
    "  ACCESS DENIED.  ",
  ])("uses friendly copy for bare permission-denied message %j", (message) => {
    expect(
      describeError(new ConnectError(message, Code.PermissionDenied)),
    ).toBe("You don't have permission to do this.");
  });

  it("uses friendly copy for permission-denied Connect errors", () => {
    expect(
      describeError(new ConnectError("Access denied.", Code.PermissionDenied)),
    ).toBe("You don't have permission to do this.");
  });

  it("returns raw Connect messages and strips code prefixes from other errors", () => {
    expect(
      describeError(new ConnectError("Server unavailable.", Code.Unavailable)),
    ).toBe("Server unavailable.");
    expect(describeError(new Error("[unavailable] Server unavailable."))).toBe(
      "Server unavailable.",
    );
  });

  it("falls back when there is no error message", () => {
    expect(describeError(null, "Save failed.")).toBe("Save failed.");
  });
});
