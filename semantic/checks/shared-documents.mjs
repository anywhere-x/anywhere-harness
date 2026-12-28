import { spawnSync } from "node:child_process";
import { join } from "node:path";

/* Documents whose common part must stay identical to the copies in sibling repositories, so that
 * every repository can be developed and tested on its own while the shared rules do not fork.
 * Each entry names a document and the script that proves the local copy still matches the digest
 * recorded beside it. The script owns the rule; this extension only surfaces its verdict. */
const documents = [{ path: "docs/testing.md", check: "scripts/check-shared-testing-doc.mjs" }];

export default function checkSharedDocuments({ root, fail }) {
  for (const { path, check } of documents) {
    const result = spawnSync(process.execPath, [join(root, check)], { cwd: root, encoding: "utf8", timeout: 15_000 });
    const detail = (result.stderr || result.stdout || result.error?.code || `exit ${result.status}`).trim().split("\n")[0];
    if (result.status !== 0) fail(path, `shared document check failed: ${detail}`);
  }
}
