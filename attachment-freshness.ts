import { createHash } from "node:crypto";
import { closeSync, constants, existsSync, fstatSync, openSync, readSync, statSync } from "node:fs";
import { isAbsolute } from "node:path";
import type { Attachment } from "./types.ts";

const MAX_HASH_BYTES = 10 * 1024 * 1024;
const NOT_REGULAR = Symbol("not a regular file");

export class AttachmentNotRegularError extends Error {
  readonly code = "E_ATTACHMENT_NOT_REGULAR";

  constructor(file: string) {
    super(`Attachment is not a regular file: ${file}`);
  }
}

// Reads at most the size fstat reports, so a pseudo-file that reports 0 bytes cannot stall the event loop.
function hashFile(file: string): string | typeof NOT_REGULAR | undefined {
  try {
    if (!statSync(file).isFile()) return NOT_REGULAR;
    // Also guard against replacement with a FIFO between stat and open.
    let fd: number;
    try {
      fd = openSync(file, constants.O_RDONLY | (constants.O_NONBLOCK ?? 0));
    } catch {
      // Some non-regular replacements (such as Unix sockets) cannot be opened.
      return statSync(file).isFile() ? undefined : NOT_REGULAR;
    }
    try {
      const stats = fstatSync(fd);
      if (!stats.isFile()) return NOT_REGULAR;
      if (stats.size > MAX_HASH_BYTES) return undefined;
      const buffer = Buffer.allocUnsafe(stats.size);
      const bytesRead = readSync(fd, buffer, 0, stats.size, 0);
      return createHash("sha256").update(buffer.subarray(0, bytesRead)).digest("hex");
    } finally {
      closeSync(fd);
    }
  } catch {
    return undefined;
  }
}

function pinnedPath(attachment: Attachment): string | undefined {
  return attachment.type === "file" && isAbsolute(attachment.name) ? attachment.name : undefined;
}

export function pinFileAttachments(attachments: Attachment[] | undefined): Attachment[] | undefined {
  return attachments?.map((attachment) => {
    const file = pinnedPath(attachment);
    if (!file) return attachment;
    const sha256 = hashFile(file);
    if (sha256 === NOT_REGULAR) throw new AttachmentNotRegularError(file);
    return sha256 ? { ...attachment, sha256 } : attachment;
  });
}

export function attachmentFreshnessTag(attachment: Attachment): string {
  const file = pinnedPath(attachment);
  if (!file || !attachment.sha256) return "";
  if (!existsSync(file)) return " (no longer on disk)";
  const sha256 = hashFile(file);
  if (sha256 === NOT_REGULAR) return " (no longer a regular file)";
  return sha256 && sha256 !== attachment.sha256 ? " (changed on disk since it was sent)" : "";
}
