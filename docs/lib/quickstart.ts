import { readFileSync } from "node:fs";
import { join } from "node:path";

/** The agent quickstart, shown in full in the homepage's call to action. */
export const quickstart = readFileSync(join(process.cwd(), "public/quickstart.md"), "utf8").trim();

/**
 * The quickstart is hard-wrapped at 100 columns, which wraps again in a
 * narrow box. For display, join each paragraph or list item back into one
 * line; headings, list markers and "Default:" / "See" lines start new ones.
 */
export function unwrap(markdown: string) {
  const out: string[] = [];
  for (const line of markdown.split("\n")) {
    const text = line.trim();
    const previous = out[out.length - 1];
    const startsBlock = /^(#|- |\d+\. |Default:|See )/.test(text);
    if (text && previous?.trim() && !startsBlock && !previous.trim().startsWith("#")) {
      out[out.length - 1] = `${previous} ${text}`;
    } else {
      out.push(line);
    }
  }
  return out.join("\n");
}

/** The quickstart as the call to action displays it. */
export const quickstartDisplay = unwrap(quickstart);
