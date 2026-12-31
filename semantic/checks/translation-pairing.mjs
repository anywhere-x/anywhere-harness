import { spawnSync } from "node:child_process";
import { existsSync } from "node:fs";
import { join } from "node:path";

/* Bilingual pairing gate over the whole manifest corpus (develop-harness extension).
 *
 * `npm run check:i18n` runs the same gate by hand, but no whole-run entry ran it: a specification pair drifted
 * (semantic/specs/04-device/unified-device.*) and `npm run check` stayed green. The gate owns the rule and the
 * corpus (.agents/skills/bilingual-docs/scripts/translation-pairing.manifest.json); this extension only runs it
 * and hands its own lines to check.mjs, so every finding names the pair and the section exactly as the gate
 * does and there is no second description of the rule to drift.
 *
 * Exit 0 is the gate's summary line. Exit 1 is the gate's verdict (its heading, then one finding per line): each
 * line becomes a failure. Any other outcome—a usage error (exit 2), a crash, a timeout, a script that cannot be
 * spawned—is reported as the gate not having run, with whatever it printed: a gate that did not run proves
 * nothing, so it is never read as a pass. */

/* The gate guards every paired document; it declares no constraint of its own. */
export const proves = [];

const GATE = ".agents/skills/bilingual-docs/scripts/verify-translation-pairing.mjs";
const WHERE = "translation pairing";

export default function checkTranslationPairing({ root, fail }) {
  // Said before anything is spawned: a missing script would otherwise surface as the interpreter's own
  // module-not-found text, which is not the gate's verdict and hides what is actually wrong.
  if (!existsSync(join(root, GATE))) {
    fail(WHERE, `the pairing gate did not run: ${GATE} is missing`);
    return;
  }
  const result = spawnSync(process.execPath, [join(root, GATE)], { cwd: root, encoding: "utf8", timeout: 120_000 });
  const lines = (text) => (text ?? "").split(/\r?\n/).map((line) => line.trim()).filter(Boolean);
  if (result.error) {
    fail(WHERE, `the pairing gate did not run: ${result.error.code ?? result.error.message}`);
    return;
  }
  if (result.status === 0) {
    const summary = lines(result.stdout).at(-1);
    if (!summary) fail(WHERE, "the pairing gate exited 0 without its summary line");
    return summary;
  }
  const printed = [...lines(result.stderr), ...lines(result.stdout)];
  for (const line of printed.length ? printed : [`the pairing gate exited ${result.status} and printed nothing`]) {
    fail(WHERE, line);
  }
}
