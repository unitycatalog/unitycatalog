import { proxyClient } from "@/lib/transport";
import type { Timestamp } from "@bufbuild/protobuf/wkt";

// Native Unity Catalog REST surface prefixes. Mirrors the current ui's constants.
export const UC_API_PREFIX = "/api/2.1/unity-catalog";
export const UC_AUTH_API_PREFIX = "/api/1.0/unity-control";

export type RawResult = {
  httpStatus: number;
  ok: boolean;
  body: string;
};

export type CallOpts = {
  query?: Record<string, string | undefined>;
  body?: unknown;
  // Content-Type for the body. Defaults to application/json server-side. The
  // OAuth token endpoint uses application/x-www-form-urlencoded.
  contentType?: string;
};

export function toKeyValues(query?: Record<string, string | undefined>) {
  const out: { key: string; value: string }[] = [];
  if (!query) return out;
  for (const [key, value] of Object.entries(query)) {
    if (value !== undefined && value !== "") out.push({ key, value });
  }
  return out;
}

// ucCall returns the raw proxied response (status + body string). Authentication
// is carried by the transport's Authorization header and the browser cookie.
export async function ucCall(
  method: string,
  path: string,
  opts: CallOpts = {},
): Promise<RawResult> {
  const res = await proxyClient.call({
    method,
    path,
    query: toKeyValues(opts.query),
    jsonBody:
      opts.body === undefined || opts.body === null || opts.body === ""
        ? ""
        : typeof opts.body === "string"
          ? opts.body
          : JSON.stringify(opts.body),
    contentType: opts.contentType ?? "",
  });
  return { httpStatus: res.httpStatus, ok: res.ok, body: res.body };
}

// UCError carries the UC HTTP status + raw body so callers can branch on
// expected statuses (e.g. 401 -> unauthenticated) instead of guessing.
export class UCError extends Error {
  status: number;
  body: string;
  constructor(status: number, body: string) {
    super(`UC request failed (HTTP ${status}): ${body}`);
    this.status = status;
    this.body = body;
    this.name = "UCError";
  }
}

// ucJson parses the response as JSON and throws UCError on non-2xx.
export async function ucJson<T = unknown>(
  method: string,
  path: string,
  opts: CallOpts = {},
): Promise<T> {
  const res = await ucCall(method, path, opts);
  if (!res.ok) throw new UCError(res.httpStatus, res.body);
  if (!res.body) return undefined as T;
  try {
    return JSON.parse(res.body) as T;
  } catch {
    return res.body as unknown as T;
  }
}

export function prettyJson(raw: string): string {
  try {
    return JSON.stringify(JSON.parse(raw), null, 2);
  } catch {
    return raw;
  }
}

// splitFullName splits a dotted UC full name (catalog.schema.object) into its
// parts. UC names cannot contain ".", and a missing part is "" so a partial
// route parameter leaves the dependent query disabled.
export function splitFullName(fullName: string): [string, string, string] {
  const [first = "", second = "", third = ""] = fullName.split(".");
  return [first, second, third];
}

// objectFullName joins a schema-object reference into its dotted full name.
export function objectFullName(ref?: {
  catalogName?: string;
  schemaName?: string;
  name?: string;
}): string {
  return [ref?.catalogName, ref?.schemaName, ref?.name].join(".");
}

export function formatTimestamp(value?: Timestamp): string {
  if (!value) return "—";
  return new Date(
    Number(value.seconds) * 1000 + value.nanos / 1_000_000,
  ).toLocaleString();
}

// formatRfc3339 formats an RFC 3339 string, as the domain and knowledge RPCs
// return times; an unset value renders as a dash.
export function formatRfc3339(value?: string): string {
  return value ? new Date(value).toLocaleString() : "—";
}

// Only scalar URL values are accepted; router search parsing may produce numbers or booleans.
export function searchParamString(value: unknown): string | undefined {
  if (
    typeof value !== "string" &&
    typeof value !== "number" &&
    typeof value !== "boolean"
  )
    return undefined;
  return String(value).trim() || undefined;
}

// A route to a schema object requires all three name parts.
export function isFullName(value: string): boolean {
  const parts = value.split(".");
  return parts.length === 3 && parts.every((part) => part.trim() !== "");
}
