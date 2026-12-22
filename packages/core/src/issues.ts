import type { z } from "zod";

const MAX_ISSUES = 3;
const MAX_LENGTH = 300;

/**
 * One short line for a failed parse, such as `counts.a: Invalid input`. The full Zod message
 * lists every issue as JSON, so a frame with thousands of bad values would get an error
 * frame many times its own size.
 */
export function describeIssues(error: z.ZodError): string {
  const shown = error.issues
    .slice(0, MAX_ISSUES)
    .map(({ path, message }) => (path.length > 0 ? `${path.join(".")}: ${message}` : message));
  const more = error.issues.length - shown.length;
  const text = shown.join("; ").slice(0, MAX_LENGTH);
  return more > 0 ? `${text} (and ${more} more)` : text;
}
