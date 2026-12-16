import { Code, ConnectError } from "@connectrpc/connect";

const CONNECT_CODE_PREFIX = /^\[[a-z0-9_]+\]\s*/i;

export function isAuthenticationError(error: unknown): error is ConnectError {
  return (
    error instanceof ConnectError &&
    (error.code === Code.Unauthenticated ||
      error.code === Code.PermissionDenied)
  );
}

export function describeError(
  error: unknown,
  fallback = "An unexpected error occurred.",
): string {
  if (error instanceof ConnectError && error.code === Code.PermissionDenied) {
    const message = error.rawMessage.replace(CONNECT_CODE_PREFIX, "");
    const bareMessage = message.trim().toLowerCase();
    if (
      !bareMessage ||
      [
        "access denied.",
        "access denied",
        "permission denied",
        "permission_denied",
        "permissiondenied",
        "unity catalog request failed",
      ].includes(bareMessage)
    ) {
      return "You don't have permission to do this.";
    }
    return message;
  }

  const message =
    error instanceof ConnectError
      ? error.rawMessage || error.message
      : error instanceof Error
        ? error.message
        : "";
  return message.replace(CONNECT_CODE_PREFIX, "") || fallback;
}
