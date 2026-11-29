// What every launcher's output goes through, so that a failed worker reads the
// same however it was launched.

export const LOG_TAIL_LINES = 20;
export const LOG_MAX_BYTES = 1024;

const encoder = new TextEncoder();

// At most `maxBytes` of UTF-8, from the end. When it's cut, the first partial
// line goes, so it starts at a line. Null if what's left isn't valid UTF-8.
export function truncateBytes(text: string, maxBytes: number): string | null {
  const bytes = encoder.encode(text);
  if (bytes.length <= maxBytes) return text;
  // A cut inside a character leaves its continuation bytes (10xxxxxx) first.
  let start = bytes.length - maxBytes;
  while (start < bytes.length && (bytes[start]! & 0xc0) === 0x80) start++;
  try {
    // `ignoreBOM` is the default, but Workers' types insist on it.
    const tail = new TextDecoder("utf-8", { fatal: true, ignoreBOM: false }).decode(bytes.subarray(start));
    return tail.replace(/^[^\n]*\n/, "");
  } catch {
    return null;
  }
}

export function tailLines(text: string, lines: number): string {
  return text.split("\n").slice(-lines).join("\n");
}

// The tail of a worker's output, or null for none.
export function formatLogs(text: string): string | null {
  if (text === "") return null;
  return truncateBytes(tailLines(text, LOG_TAIL_LINES), LOG_MAX_BYTES);
}

export const isObject = (value: unknown): value is { [key: string]: unknown } =>
  typeof value === "object" && value !== null && !Array.isArray(value);

export function parseJson(text: string): { [key: string]: unknown } {
  try {
    const value = JSON.parse(text) as unknown;
    return isObject(value) ? value : {};
  } catch {
    return {};
  }
}

export const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

export const errorMessage = (error: unknown) =>
  error instanceof Error ? error.message : String(error);
