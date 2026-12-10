import { parse, resolve, sep } from "node:path";
import { realpathSync } from "node:fs";

export function normalizeCwd(cwd: string): string {
  try {
    // Let the filesystem follow symlinks before evaluating `..`. Recheck each
    // time because links can change and missing directories can appear.
    return realpathSync.native(cwd);
  } catch {
    return resolve(cwd);
  }
}

export function resolveCwd(base: string, cwd: string): string {
  // Resolve only the anchor (including Windows drive/UNC roots). A path join
  // would collapse `..` in the rest of the path before following symlinks.
  const { root } = parse(cwd);
  const anchor = root ? resolve(base, root) : base;
  return normalizeCwd(`${anchor}${anchor.endsWith(sep) ? "" : sep}${cwd.slice(root.length)}`);
}

export function sameCwd(a: string, b: string): boolean {
  return normalizeCwd(a) === normalizeCwd(b);
}
