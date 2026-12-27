// A Device binary embeds the protocol contracts it was compiled from, and the SDK beside it validates
// what the binary announces against the contracts as they are now. A binary built before an edit to
// either is not the program the tests are about, and what it reports is the least helpful sentence
// possible: DEVICE_PROTOCOL_INCOMPATIBLE, which reads as a disagreement about the protocol rather
// than as a build that predates the source.
//
// This names the second case. It compares the binary's build time with the newest file under the two
// trees that decide the pairing: the Device crate's source, and the contracts. A modification time
// is all it has, so it is a statement about the checkout as it stands, not about history: after a
// fresh clone every file is newer than every binary, and a binary there is stale, which is right.

import { statSync, readdirSync } from 'node:fs';
import { join, resolve, relative } from 'node:path';

/** The trees whose content is compiled into the Device binary and decides which protocol it speaks. */
const SOURCES = [
  ['the Device source', resolve(import.meta.dirname, '../../engine/crates/device-executor/src')],
  ['the protocol contracts', resolve(import.meta.dirname, '../../device-protocol/contracts')],
];

const newestUnder = (directory) => {
  let newest = { path: directory, mtimeMs: 0 };
  const walk = (current) => {
    for (const entry of readdirSync(current, { withFileTypes: true })) {
      const path = join(current, entry.name);
      if (entry.isDirectory()) { walk(path); continue; }
      if (!entry.isFile()) continue;
      const { mtimeMs } = statSync(path);
      if (mtimeMs > newest.mtimeMs) newest = { path, mtimeMs };
    }
  };
  walk(directory);
  return newest;
};

/**
 * Whether a Device binary predates the source it is compiled from.
 * Returns `{ stale: false }`, or `{ stale: true, binary, builtAt, sources }` where `sources` lists,
 * newest first, the trees that are newer than the binary and their newest file.
 */
export function staleDeviceBinary(binary) {
  let builtAt;
  try { ({ mtimeMs: builtAt } = statSync(binary)); } catch { return { stale: false }; }
  const sources = SOURCES
    .map(([label, directory]) => ({ label, ...newestUnder(directory) }))
    .filter((source) => source.mtimeMs > builtAt)
    .sort((a, b) => b.mtimeMs - a.mtimeMs);
  return sources.length === 0 ? { stale: false } : { stale: true, binary, builtAt, sources };
}

const when = (ms) => new Date(ms).toISOString().slice(0, 16).replace('T', ' ');

/** One paragraph for a test's failure output. Says what is old, what changed after it, and what to do. */
export function describeStaleDeviceBinary({ binary, builtAt, sources }, { via } = {}) {
  const lines = [
    `The Device binary this test started was built on ${when(builtAt)}, before the source it is compiled from last changed:`,
    ...sources.map((source) => `  ${source.label}: ${relative(process.cwd(), source.path) || source.path} changed on ${when(source.mtimeMs)}`),
    'A binary built before that change still speaks the protocol as it was, and the SDK beside it refuses it as',
    'DEVICE_PROTOCOL_INCOMPATIBLE, which is a stale build and not a disagreement about the protocol.',
  ];
  lines.push(via
    ? `It was named in ${via}; rebuild it, or run through "npm test", which builds it first.`
    : 'It was found at the default development location; run through "npm test", which builds it first and names it.');
  return lines.join('\n');
}
