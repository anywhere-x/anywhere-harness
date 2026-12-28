#!/usr/bin/env node
// Guards the common part of docs/testing.md (everything before "## Appendix A").
//
// Both repositories carry their own complete copy of that document so each can be
// developed and tested on its own. Nothing here reads the other repository: instead
// the manifest records the digest of the common part, both repositories record the
// same value, and this script proves the local copy still hashes to it. Changing the
// common part therefore requires updating the digest, which a reviewer sees as a
// one-line change and can compare against the other repository's copy.
//
// Usage: node scripts/check-shared-testing-doc.mjs [--write]
//   no flag   check; exit 0 when the digest matches, 1 otherwise
//   --write   recompute and record the digest (run in BOTH repositories for one change)
import { createHash } from "node:crypto";
import { readFileSync, writeFileSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const root = resolve(dirname(fileURLToPath(import.meta.url)), "..");
const doc = join(root, "docs", "testing.md");
const manifestPath = join(root, "docs", "testing.shared.json");
const MARKER = /^## Appendix A\b/m;

function commonPart(text) {
  const lines = text.split("\n");
  const index = lines.findIndex((line) => MARKER.test(line));
  if (index < 0) {
    console.error(`[shared-testing-doc] ${doc}: missing the "## Appendix A" heading that ends the common part`);
    process.exit(1);
  }
  // Normalise line endings so a checkout on Windows hashes the same as one on POSIX.
  return lines.slice(0, index).join("\n").replace(/\r\n/g, "\n");
}

const text = readFileSync(doc, "utf8").replace(/\r\n/g, "\n");
const digest = createHash("sha256").update(commonPart(text)).digest("hex").slice(0, 16);

if (process.argv.includes("--write")) {
  writeFileSync(manifestPath, JSON.stringify({ doc: "docs/testing.md", common_sha256_16: digest }, null, 2) + "\n");
  console.log(`[shared-testing-doc] recorded ${digest} for the common part of docs/testing.md`);
  process.exit(0);
}

let recorded;
try {
  recorded = JSON.parse(readFileSync(manifestPath, "utf8")).common_sha256_16;
} catch {
  console.error(`[shared-testing-doc] ${manifestPath}: missing or unreadable; run with --write`);
  process.exit(1);
}
if (recorded !== digest) {
  console.error(
    `[shared-testing-doc] the common part of docs/testing.md changed (${recorded} -> ${digest}).\n` +
      "  The common part must be identical in both repositories. Make the same change there, then run\n" +
      "  this script with --write in both repositories and commit both.",
  );
  process.exit(1);
}
console.log(`[shared-testing-doc] common part of docs/testing.md matches the recorded digest (${digest})`);
