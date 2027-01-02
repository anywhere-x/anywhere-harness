import { spawn, spawnSync } from 'node:child_process';
import { closeSync, globSync, mkdirSync, mkdtempSync, openSync, readFileSync, renameSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, relative, resolve, sep } from 'node:path';
import { allFiles, clusterDatabase, digest as inputDigest, filesUnder, loadMarks, loadScenarios, scenarioResult, scenarioTests, sha, targetDigestForFile, verificationInputDigest, withDigestMemo } from './lib.mjs';
import { runCargoTargets } from './parallel-rust-tests.mjs';

const countFields = ['tests', 'passed', 'failed', 'cancelled', 'skipped', 'todo'];
const reporter = import.meta.url;

/** Cargo identifies each test executable and its source. A libtest summary is
 * required for that executable; compilation or a zero-case harness cannot pass a file.
 * Dependency files include out-of-line test modules, so their marks receive the
 * same conservative verdict as the harness that actually compiled and ran them.
 */
/* The test fns a source file declares behind a condition other than `test`: the
 * producer's own statement that those fns are conditionally compiled, so a build
 * without the configuration honestly lacks them. Requiring them would silently
 * drop every file that mixes always-present cases with gated ones (a gated `mod`
 * block, or a single `#[cfg(feature = "…")] #[test] fn`). `#[cfg(test)]` is where
 * every test lives and gates nothing. Brace counting finds a module's end; fns
 * nested deeper inside keep the gate by construction. */
const gatedFnsOf = (() => {
  // One `#[cfg(…)]` attribute at the start of a line. Its condition may nest
  // parentheses (`all(test, feature = "…")`), so the close is found by balance.
  const attribute = /^\s*#\[cfg\(/;
  const conditionOf = (line) => {
    if (!attribute.test(line)) return null;
    const open = line.indexOf('(');
    let depth = 0;
    for (let end = open; end < line.length; end++) {
      if (line[end] === '(') depth++;
      else if (line[end] === ')' && --depth === 0) {
        const rest = line.slice(end + 1);
        return rest.startsWith(']') ? { condition: line.slice(open + 1, end), tail: rest.slice(1) } : null;
      }
    }
    return null;
  };
  // A condition can excuse an absent test only when known false. Standard
  // builds enable test and disable optional features. Platform facts come
  // from the compiler for this invocation. Unknown predicates stay required,
  // even under negation, unless another term decides the whole expression.
  const standard = (text, targetCfg) => {
    const trimmed = text.replace(/\s+/g, '');
    let inner;
    if ((inner = /^all\((.*)\)$/.exec(trimmed))) {
      const values = inner[1] === '' ? [true] : splitArguments(inner[1]).map(term => standard(term, targetCfg));
      // A member that is false makes the whole `all` false whatever the others
      // are; otherwise an unknown member leaves it unknown.
      return values.includes(false) ? false : values.includes(null) ? null : true;
    }
    if ((inner = /^any\((.*)\)$/.exec(trimmed))) {
      const values = inner[1] === '' ? [false] : splitArguments(inner[1]).map(term => standard(term, targetCfg));
      // Likewise a member that is true makes the whole `any` true.
      return values.includes(true) ? true : values.includes(null) ? null : false;
    }
    if ((inner = /^not\((.*)\)$/.exec(trimmed))) {
      const value = standard(inner[1], targetCfg);
      return value === null ? null : !value;
    }
    if (trimmed === 'test') return true;
    if (targetCfg && (targetCfg.has('unix') || targetCfg.has('windows'))) {
      if (trimmed === 'unix' || trimmed === 'windows') return targetCfg.has(trimmed);
      const target = /^(target_os|target_family)="[^"]+"$/.exec(trimmed);
      if (target && [...targetCfg].some(line => line.startsWith(target[1] + '='))) return targetCfg.has(trimmed);
    }
    if (/^feature="[^"]*"$/.test(trimmed)) return false;
    return null;
  };
  // The arguments of `all(…)`/`any(…)`, split on the commas that are not
  // inside a nested pair of parentheses or a string literal.
  const splitArguments = (text) => {
    const parts = [];
    let depth = 0, quoted = false, start = 0;
    for (let i = 0; i < text.length; i++) {
      const ch = text[i];
      if (quoted) { if (ch === '"') quoted = false; continue; }
      if (ch === '"') quoted = true;
      else if (ch === '(') depth++;
      else if (ch === ')') depth--;
      else if (ch === ',' && depth === 0) { parts.push(text.slice(start, i)); start = i + 1; }
    }
    parts.push(text.slice(start));
    return parts;
  };
  // Match declarations by the end offset of their function name. Two
  // modules can declare the same name under different conditions.
  return (text, targetCfg) => {
    const gated = new Set();
    const lines = text.split('\n');
    let offset = 0;
    const starts = lines.map(line => {
      const start = offset;
      offset += line.length + 1;
      return start;
    });
    const item = line => line.replace(/^(?:\s*#\[[^\]]*\])*\s*/, '');
    const mark = k => {
      const code = item(lines[k]);
      const fn = /^(?:pub\s+)?(?:async\s+)?fn\s+\w+/.exec(code);
      if (fn) gated.add(starts[k] + lines[k].length - code.length + fn[0].length);
    };
    for (let i = 0; i < lines.length; i++) {
      const attr = conditionOf(lines[i]);
      if (!attr || standard(attr.condition, targetCfg) !== false) continue;
      // Stop at the first item, including an import or helper on the cfg line.
      let code = item(attr.tail);
      while ((!code || code.startsWith('//')) && i + 1 < lines.length) code = item(lines[++i]);
      if (!/^(?:pub(?:\([^)]*\))?\s+)?mod\s+\w+\s*\{/.test(code)) {
        mark(i);
        continue;
      }
      // Find the module's opening brace, then its matching close.
      const opensAt = lines[i].lastIndexOf('{');
      let depth = 0, end = i;
      for (; end < lines.length; end++) {
        for (const ch of lines[end]) { if (ch === '{') depth++; else if (ch === '}') depth--; }
        if (end === i ? depth === 0 && opensAt >= 0 : depth <= 0) { if (end > i || opensAt >= 0) break; }
      }
      for (let k = i; k <= end && k < lines.length; k++) mark(k);
      i = end;
    }
    return gated;
  };
})();

export function collectRustEvidence({ root, cwd, output, exitCode, watched,
  allowFiltered = false, targetCfg,
  readDependency = path => readFileSync(path, 'utf8'), readSource = path => readFileSync(path, 'utf8') }) {
  const artifacts = new Map();
  const harnesses = [];
  let current;
  let pending;
  for (const raw of output.split(/\r?\n/)) {
    const line = raw.replace(/\x1b\[[0-9;]*m/g, '');
    if (line.startsWith('{')) {
      let event;
      try { event = JSON.parse(line); } catch { continue; }
      if (event.reason === 'compiler-artifact' && event.profile?.test && typeof event.executable === 'string') {
        artifacts.set(resolve(event.executable), event);
      }
      continue;
    }
    const running = /^\s*Running (?:unittests|tests[\\/][^ ]+) .*?\((.+)\)\s*$/.exec(line);
    if (running) {
      current = { executable: resolve(cwd, running[1]), counts: null, tests: [] };
      harnesses.push(current);
      pending = undefined;
      continue;
    }
    const doc = /^\s*Doc-tests (\S+)\s*$/.exec(line);
    if (doc) {
      current = { doctest: doc[1], counts: null, tests: [] };
      harnesses.push(current);
      pending = undefined;
      continue;
    }
    const test = /^test (.+?) \.\.\. (ok|FAILED|ignored)(?: .*)?$/.exec(line);
    if (test && current) {
      current.tests.push({ name: test[1], status: test[2] });
      pending = undefined;
      continue;
    }
    // With one libtest thread the harness does not capture case output, so the
    // status lands on its own line after the case's interleaved stdout. Only a
    // started case without a status may consume it; a stray "ok" printed by a
    // case body cannot be attributed to a later case.
    const started = /^test (.+?) \.\.\. /.exec(line);
    if (started && current) {
      pending = { name: started[1], harness: current };
      continue;
    }
    const settled = /^(ok|FAILED|ignored)$/.exec(line);
    if (settled && pending?.harness === current) {
      current.tests.push({ name: pending.name, status: settled[1] });
      pending = undefined;
    }
    const summary = /^test result: (ok|FAILED)\. (\d+) passed; (\d+) failed; (\d+) ignored; (\d+) measured; (\d+) filtered out;/.exec(line);
    if (summary && current) {
      current.counts = {
        passed: Number(summary[2]), failed: Number(summary[3]), skipped: Number(summary[4]),
        measured: Number(summary[5]), filtered: Number(summary[6]),
      };
      current.success = summary[1] === 'ok';
      current = undefined;
      pending = undefined;
    }
  }
  const files = {};
  for (const harness of harnesses) {
    if (harness.doctest) continue;
    const artifact = artifacts.get(harness.executable);
    if (!artifact) continue;
    harness.source = relative(root, artifact.target.src_path).split(sep).join('/');
    const counts = harness.counts;
    const status = !counts ? 'uncollected'
      : counts.passed + counts.failed === 0 ? 'no_executed_tests'
      : harness.success && counts.failed === 0 && counts.skipped === 0 && (allowFiltered || counts.filtered === 0) ? 'pass' : 'fail';
    const sources = new Set([artifact.target.src_path]);
    const dependencyPath = harness.executable.replace(/\.exe$/, '') + '.d';
    try {
      // Cargo's dep-info lists every source again as an empty make rule. Reading
      // these rules avoids splitting escaped spaces in the dependency list.
      for (const line of readDependency(dependencyPath).split(/\r?\n/)) {
        const dependency = /^(.+):$/.exec(line);
        if (dependency) sources.add(resolve(cwd, dependency[1].replace(/\\([ #:\\])/g, '$1')));
      }
    } catch {
      // The entry point is still attributable when dep-info is unavailable.
    }
    for (const source of sources) {
      const file = relative(root, source).split(sep).join('/');
      if (!watched.has(file)) continue;
      let text;
      try { text = readSource(source); } catch { continue; }
      const declarations = [...text.matchAll(/#\[(?:tokio::)?test(?:\([^]*?\))?\]\s*(?:(?:#\[[^]*?\]|\/\/[^\r\n]*)\s*)*(?:pub\s+)?(?:async\s+)?fn\s+(\w+)/g)];
      if (!declarations.length) continue;
      const declared = declarations.map(match => match[1]);
      // A compiled helper or a cfg-disabled test module does not prove execution.
      // Attribute only source files whose declared tests all appeared in libtest.
      // A test fn inside a `#[cfg(...)]` module is the producer's own statement that
      // the fn is absent from builds without that configuration; requiring it here
      // would silently drop every file sharing source with a gated module, so the
      // requirement covers the tests this build actually declares as always-present.
      const gated = gatedFnsOf(text, targetCfg);
      const required = declarations.filter(match => !gated.has(match.index + match[0].length)).map(match => match[1]);
      if (!required.length || !required.every(name => harness.tests.some(test =>
        test.name === name || test.name.endsWith('::' + name)))) continue;
      const record = { status, counts, executable: harness.executable, tests: harness.tests.filter(test =>
        declared.some(name => test.name === name || test.name.endsWith('::' + name))) };
      const previous = files[file];
      if (!previous || previous.status === 'pass' || status === 'fail') files[file] = record;
    }
  }
  // The last lines of the transcript, kept when no harness ran: a fixture that
  // failed to start, or a Cargo error, prints its reason and exits before the
  // first "Running" line. Bounded and without colour codes, so the result file
  // carries the cause instead of an empty `harnesses`.
  const failure = harnesses.length ? undefined : transcriptTail(output);
  return {
    exit_code: exitCode,
    harnesses,
    status: exitCode === 0 && harnesses.length > 0 && harnesses.every(harness => harness.counts)
      ? 'collected' : 'uncollected',
    passed: exitCode === 0 && harnesses.some(harness => harness.executable && harness.counts?.passed > 0) && harnesses.every(harness =>
      (harness.doctest || artifacts.has(harness.executable)) && harness.success && harness.counts
      && harness.counts.failed === 0 && harness.counts.skipped === 0 && (allowFiltered || harness.counts.filtered === 0)
      && harness.tests.filter(test => test.status === 'ok').length === harness.counts.passed),
    files,
    ...(failure ? { failure } : {}),
  };
}

/* The last lines a person needs in order to read why nothing ran: plain text,
 * no Cargo JSON event, no terminal escape sequence, no credential, and at most
 * `limit` characters.
 *
 * The result file is kept with the repository's evidence and read back by people
 * and tools, so nothing a failing fixture echoes may be copied there as it
 * stood. A fixture that aborts while connecting prints its connection string or
 * a rejected token. Each shape is recognised by its structure rather than by one
 * pattern per spelling, because credentials reach a transcript in more forms
 * than any list of spellings covers; the key and the shape of the line stay, so
 * "a password was rejected here" is still readable. */
const REDACTED = '<redacted>';

/* Every terminal escape sequence, by structure: CSI (`ESC [` … final byte in
 * 0x40–0x7E, with any parameter and intermediate bytes), OSC, DCS, APC, PM and
 * SOS string sequences up to their ST or BEL terminator, ESC followed by one
 * character, and ESC followed by intermediate bytes and a final one. A string
 * sequence never runs past the end of its line, so an unterminated one cannot
 * swallow the reason printed after it. */
const ESCAPE_SEQUENCES = /\x1b\[[0-?]*[ -/]*[@-~]|\x1b[\]P^_X][^\x07\x1b\r\n]*(?:\x1b\\|\x07)?|\x1b[ -/]*[0-~]/g;

/* A PEM block, from its BEGIN line to its END line inclusive, whatever it
 * encloses and however long its body. */
const PEM_BLOCK = /-----BEGIN [A-Z0-9 ]+-----[\s\S]*?-----END [A-Z0-9 ]+-----/g;

/* A whole request header whose value is one or more credentials: the cookie
 * headers carry the session, and `Authorization` carries the token whatever its
 * scheme or with none. The header name stays.
 *
 * A header is separated from its value by one colon. Two colons in a row are
 * the path separator of a Rust module (`authorization::tests::token_is_rejected`),
 * the name of a test case in a libtest transcript, and never a header. */
const COOKIE_HEADER = /(\b(?:set-)?cookie\s*:(?!:)\s*)[^\r\n]+/gi;
const AUTHORIZATION_HEADER = /(\b(?:proxy-)?authorization\s*:(?!:)\s*)((?:bearer|basic|digest|token|jwt|negotiate|oauth)\s+)?[^\r\n]+/gi;

/* The user information of a URL: everything between `scheme://` and the `@`
 * that ends it, with or without a colon. A token used as the user name
 * (`https://ghp_…@github.com/…`) is as much a credential as a password, and
 * nothing in that part is needed to read which host failed. The host, port,
 * path and query stay.
 *
 * A password may itself hold `@` or `/`, and a quoted one may hold a space, so
 * the part before the `@` runs back to the start of the URL or the last
 * whitespace rather than stopping at those characters: the whole of
 * `u:h@ss@w@rd@h` goes, and `h` stays. It never reaches into the path, because
 * the `@` this matches is the last one before the first `/`, `?` or `#`.
 *
 * When a space or a slash inside the password makes it impossible to tell where
 * the user information ends and the host begins, the whole URL up to the next
 * whitespace goes: the host is then not recoverable, and a credential left in
 * place is the worse loss. */
// The `@` that ends user information never follows a `/` directly: a password
// or user name has at least one character of its own, so between that `/` and
// the `@` there is always something. `https://registry.npmjs.org/@scope/name`
// is a scoped package in the path, not a credential, and its registry host
// stays readable. The same holds for the ambiguous form below.
const URL_USERINFO = /(\b[a-z][a-z0-9+.-]*:\/\/)(?:[^\s/?#]|[/?#](?![^\s/?#]*@))*@(?<!\/@)/gi;
const URL_WITH_AMBIGUOUS_CREDENTIAL = /\b[a-z][a-z0-9+.-]*:\/\/[^\s]*[^\s/] [^\s]*@|\b[a-z][a-z0-9+.-]*:\/\/[^\s/]*\/[^\s/]+@/gi;

/* A credential given to a command as the value of a flag: `docker login -p x`,
 * `--password=x`, `--token x`. The flag stays so the command is still readable. */
const CREDENTIAL_FLAG = /(\s--?(?:p|password|pw|pwd|token|api-key|apikey|secret)(?:=|\s+))(?:"[^"\r\n]*"|'[^'\r\n]*'|[^\s]+)/gi;

/* A value named by a key that has a credential word anywhere in it: `password`,
 * `token`, `secret`, `key`, `auth`, `credential`, `cookie` or `session`, so that
 * `PGPASSWORD`, `aws_secret_access_key`, `SECRET_KEY_BASE`, `_authToken` and
 * `apiKey` are all one shape. The key may sit in brackets (`env[PASSWORD]`) and
 * may also name a key and its value next to each other, as in a JSON array
 * (`["password","hunter2x"]`).
 *
 * The credential word must not run on into a longer ordinary word: in
 * `passwordless`, `browser` and `keyring_path` it is followed by more letters,
 * and those are not keys. A key whose whole last syllable happens to be a
 * credential word (`bypass`) is taken for one; that over-redaction is accepted
 * in exchange for never missing `SECRET_KEY_BASE`.
 *
 * The separator is `=`, `:` (also the full-width colon) or a tab. A colon
 * followed by another colon is not one: `authorization::tests::token_is_rejected`
 * and `token.rs:42:10`-style module paths name a Rust item, and no value follows
 * the word that happens to hold a credential word. Whitespace alone is
 * deliberately not a separator either: `password authentication failed` and
 * `Using a password on the command line` are sentences, not key and value, and
 * redacting the next word of each would destroy the reason a reader needs. A
 * quoted value is taken whole; an unquoted one ends at whitespace, a separator
 * or `&`, so the rest of a query string stays readable.
 *
 * Behind a bare colon a value that is a number, or a `line:column` position, is
 * not a credential: `assertion failed: key: 3` and `src/auth/token.rs:42:10`
 * are a counter and a location, and redacting them removed the value that was
 * compared and the line the failure is on. A value behind `=`, in quotes, or
 * one that merely begins with a digit is still taken whole (`password=123456`,
 * `key: 3abc`). A bare `password: 123456` is then left alone, which the corpus
 * records as a shape not covered. */
const CREDENTIAL_WORD = '(?:key|token|secret|password|passwd|pwd|pw|pass|auth|credential|cookie|session)';
// The key must be followed by its separator, and must not be the one word the
// two header rules above already finished: `Authorization: Bearer <redacted>`
// would otherwise have its scheme word read as a value by this rule.
const NAMED_VALUE = new RegExp(
  `((?<!<redacted>)(?!(?:proxy-)?authorization\\s*(?::(?!:)|=))(?:[\\w.\\-/\\[\\]]*${CREDENTIAL_WORD}(?![A-Za-z])` +
  `[\\w.\\-/\\]]*["']?(?:\\s*(?:=|：|\\t)\\s*|["']?\\s*,\\s*["']|\\s*:(?!:)\\s*(?!\\d+(?::\\d+)*(?:$|[\\s,;&)\\]}&])))))` +
  `(?:"[^"\\r\\n]*"|'[^'\\r\\n]*'|[^\\s,;&)\\]}]+)`, 'gi');

/* A credential that arrives with no key at all, known by the prefix its issuer
 * gives it: GitHub, npm, Slack, OpenAI and Anthropic keys, AWS access key ids,
 * and a signed JWT (three base64url sections). A bare `sk-` is not enough, since
 * ordinary words begin that way; the vendor's full prefix is. */
const KNOWN_TOKEN = /\b(?:gh[pousr]_[A-Za-z0-9]{16,}|github_pat_[A-Za-z0-9_]{20,}|npm_[A-Za-z0-9]{16,}|xox[abposr]-[A-Za-z0-9-]{10,}|sk-(?:ant-)?[A-Za-z0-9_-]{16,}|AKIA[0-9A-Z]{16}|eyJ[A-Za-z0-9_-]{3,}\.[A-Za-z0-9_-]{2,}\.[A-Za-z0-9_-]{2,})/g;

function redactCredentials(line) {
  return line
    .replace(COOKIE_HEADER, `$1${REDACTED}`)
    .replace(AUTHORIZATION_HEADER, (_, head, scheme) => `${head}${scheme ?? ''}${REDACTED}`)
    .replace(URL_WITH_AMBIGUOUS_CREDENTIAL, REDACTED)
    .replace(URL_USERINFO, `$1${REDACTED}@`)
    .replace(CREDENTIAL_FLAG, `$1${REDACTED}`)
    .replace(NAMED_VALUE, `$1${REDACTED}`)
    .replace(KNOWN_TOKEN, REDACTED);
}

/* A line Cargo emits as a machine event: JSON with a `reason`. Anything else that
 * merely starts with `{` is a message a fixture printed (a Debug struct, a config
 * dump) and may hold the only statement of why nothing ran, so it is kept and
 * redacted like any other line. */
function isCargoEvent(line) {
  if (!line.startsWith('{')) return false;
  try { return typeof JSON.parse(line).reason === 'string'; } catch { return false; }
}

function transcriptTail(output, limit = 2000) {
  const text = output.split(/\r?\n/)
    // A PEM block spans lines, so it is removed from the whole transcript before
    // the lines are redacted one by one.
    .map(line => redactCredentials(line.replace(ESCAPE_SEQUENCES, '')).trim())
    .filter(line => line && !isCargoEvent(line))
    .join('\n');
  const kept = text.replace(PEM_BLOCK, REDACTED);
  return kept.length > limit ? `…${kept.slice(-limit)}` : kept;
}


function displayRustOutput(output, diagnostics = new Set()) {
  for (const line of output.split(/\r?\n/)) {
    if (!line.startsWith('{')) process.stdout.write(line + '\n');
    else {
      try {
        const event = JSON.parse(line);
        const rendered = event.message?.rendered;
        if (event.reason === 'compiler-message' && typeof rendered === 'string' && !diagnostics.has(rendered)) {
          diagnostics.add(rendered);
          process.stderr.write(rendered);
        }
      } catch { process.stdout.write(line + '\n'); }
    }
  }
}

// Use the Rust toolchain environment supplied to Cargo. A multi-target
// invocation or an unavailable compiler cannot establish one set of facts.
function rustTargetCfg(cargoArgs, { cwd, env = process.env }) {
  const targets = [];
  for (let i = 0; i < cargoArgs.length && cargoArgs[i] !== '--'; i++) {
    if (cargoArgs[i] === '--target') targets.push(cargoArgs[++i]);
    else if (cargoArgs[i].startsWith('--target=')) targets.push(cargoArgs[i].slice('--target='.length));
  }
  if (targets.length > 1) return undefined;
  const target = targets[0] ?? env.CARGO_BUILD_TARGET;
  const result = spawnSync(env.RUSTC || env.CARGO_BUILD_RUSTC || 'rustc',
    ['--print', 'cfg', ...(target ? ['--target', target] : [])],
    { cwd, env, encoding: 'utf8', timeout: 10000 });
  if (result.status !== 0) return undefined;
  return new Set(result.stdout.split(/\r?\n/).filter(line => /^(unix$|windows$|target_(os|family)=)/.test(line)));
}

/** Use Cargo's artifact, test case and harness receipts in either schedule. */
export function runRustTests({ root, watched, cargo, cargoArgs, spawnOptions, jobs = 1, assertUnchanged, timingPath, allowFiltered, docPackages, slots, onReady }) {
  if (!Number.isSafeInteger(jobs) || jobs < 1) throw new Error('Rust target jobs must be a positive integer');
  if (jobs > 1 && process.platform === 'win32') throw new Error('Rust target jobs require POSIX process groups');
  const directory = mkdtempSync(resolve(tmpdir(), 'anywhere-rust-tests-'));
  const cleanup = () => rmSync(directory, { recursive: true, force: true });
  const targetCfg = rustTargetCfg(cargoArgs, spawnOptions);
  const collect = (output, exitCode) => collectRustEvidence({ root, cwd: spawnOptions.cwd, output, exitCode, watched, allowFiltered, targetCfg });
  if (jobs > 1) {
    const diagnostics = new Set();
    // An explicit performance history outlives the result file that a suite
    // rewrites at start; the statement only hints at earlier spans and never
    // decides a verdict.
    const history = timingPath ?? spawnOptions.env?.ANYWHERE_RUST_TARGET_TIMINGS;
    return runCargoTargets({ cargo, cargoArgs, spawnOptions, directory, jobs, assertUnchanged, docPackages, slots, onReady,
      timingPath: history ? resolve(root, history) : undefined,
      publishTimings: timingPath ? cargo_targets => publishTimings(resolve(root, timingPath), cargo_targets) : undefined,
      display: output => displayRustOutput(output, diagnostics) }).then(({ output, exit_code, signal, error, cargo_targets }) => {
      const collected = collect(output, exit_code);
      return { ...collected, passed: collected.passed && !error, signal, error, cargo_targets };
    }).finally(cleanup);
  }
  const transcript = resolve(directory, 'cargo.log');
  try {
    const log = openSync(transcript, 'wx', 0o600);
    let child;
    try {
      child = (spawnOptions.spawnSync ?? spawnSync)(cargo, cargoArgs, { ...spawnOptions, stdio: ['ignore', log, log] });
    } finally { closeSync(log); }
    const output = readFileSync(transcript, 'utf8');
    displayRustOutput(output);
    return { ...collect(output, child.status), signal: child.signal ?? null, error: child.error };
  } finally { cleanup(); }
}

export function recordRustEvidence({ root, config, scope, cargo, cargoArgs, spawnOptions, targetConfig, expectedFiles }) {
  if (typeof config.results !== 'string' || !config.results) throw new Error('no semantic results path');
  const path = resolve(root, config.results);
  mkdirSync(dirname(path), { recursive: true });
  const lock = path + '.lock';
  const fd = openSync(lock, 'wx', 0o600);
  const targetDirectory = targetConfig?.evidence ? resolve(root, targetConfig.results) : null;
  const targetLock = targetDirectory && join(targetDirectory, '.lock');
  let targetFd;
  try {
    if (targetDirectory) {
      mkdirSync(targetDirectory, { recursive: true });
      targetFd = openSync(targetLock, 'wx', 0o600);
    }
    const digest = targetDirectory ? verificationInputDigest(root, targetConfig) : digestOf(root);
    if (!/^[0-9a-f]{16}$/.test(digest)) throw new Error('invalid verification input digest');
    const base = { digest, platform: process.platform, arch: process.arch, scope, outcome: 'fail' };
    publish(path, { ...base, scope_outcome: 'running', results: {} });
    const watched = new Set(expectedFiles ?? filesUnder(root, config.tests || [], undefined, allFiles(root)));
    const targetDigests = targetDirectory
      ? withDigestMemo(() => new Map([...watched]
          .filter(file => clusterDatabase(targetConfig, file))
          .map(file => [file, targetDigestForFile(root, targetConfig, file)])))
      : null;
    const collected = runRustTests({ root, watched, cargo, cargoArgs, spawnOptions, allowFiltered: Boolean(expectedFiles) });
    const results = Object.fromEntries(Object.entries(collected.files)
      .filter(([, record]) => record.status === 'pass' || record.status === 'fail')
      .map(([file, record]) => ['test:' + file, record.status]));
    const derived = scenarioVerdicts(root, { results });
    const endDigest = targetDirectory ? verificationInputDigest(root, targetConfig) : derived.digest;
    const unchanged = endDigest === digest;
    const missing = expectedFiles?.filter(file => collected.files[file]?.status !== 'pass') ?? [];
    if (missing.length) console.error(`Cluster targets without passing receipts:\n${missing.join('\n')}`);
    const scopePassed = unchanged && collected.passed && missing.length === 0;
    if (unchanged && targetDigests && (!expectedFiles || scopePassed)) {
      for (const [file, targetDigest] of targetDigests) {
        const status = collected.files[file]?.status;
        if (status === 'pass' || status === 'fail') {
          writeTargetEvidence(targetConfig, targetDirectory, file, { status, lane: 'cluster' }, targetDigest);
        }
      }
    }
    const evidence = { ...base, end_digest: endDigest,
      scope_outcome: scopePassed ? 'pass' : 'fail',
      exit_code: collected.exit_code, signal: collected.signal,
      results: unchanged ? { ...results, ...derived.results } : {}, files: collected.files,
      harnesses: collected.harnesses,
      // Why nothing ran, when nothing ran: the fixture or Cargo reason, so the
      // result file can be read back without the terminal that produced it.
      ...(collected.failure ? { failure: collected.failure } : {}) };
    if (!unchanged) for (const record of Object.values(evidence.files)) record.status = 'stale';
    publish(path, evidence);
    return { evidence, exitCode: scopePassed ? 0 : (collected.exit_code || 1),
      error: collected.error, signal: collected.signal };
  } finally {
    if (targetFd !== undefined) {
      closeSync(targetFd);
      rmSync(targetLock);
    }
    closeSync(fd);
    rmSync(lock);
  }
}

// With process isolation, node:test emits a child's summary with its file path.
// The outer runner also emits a summary. It can count an empty file as a test.
export default async function* reportFile(stream) {
  for await (const { type, data } of stream) {
    if (type === 'test:complete' && data.file && data.details.type === 'test') {
      const { file, name, line, column, nesting } = data;
      const status = data.skip ? 'skipped' : data.todo ? 'todo' : data.details.passed ? 'passed'
        : data.details.error?.failureType === 'cancelledByParent' ? 'cancelled' : 'failed';
      yield JSON.stringify({ file, name, line, column, nesting, status,
        exit_code: data.details.error?.exitCode, signal: data.details.error?.signal }) + '\n';
    }
    if (type !== 'test:summary' || !data.file) continue;
    const counts = Object.fromEntries(countFields.map(key => [key, data.counts[key]]));
    yield JSON.stringify({ file: data.file, success: data.success, counts }) + '\n';
  }
}

function nodeEnv(source = process.env) {
  const env = { ...source };
  // Inherit ordinary fixture variables, but run the declared files without
  // test filters, preloads or an enclosing node:test worker's reporter settings.
  delete env.NODE_OPTIONS;
  delete env.NODE_TEST_CONTEXT;
  return env;
}

async function runFile(root, file) {
  const run = await runNodeTests({ root, cwd: root, patterns: [file], quiet: true });
  return { exit_code: run.exit_code, signal: run.signal, ...run.files[file] };
}

/** A reader for a receipt that is being appended to while we read it. Each `read()` returns
 * the `file` of every summary line completed since the previous read, in file order.
 *
 * The offset is counted in bytes, not characters: a read may catch the writer between the
 * bytes of a multi-byte UTF-8 character (a CJK test path, say), and decoding a truncated
 * buffer turns that character into U+FFFD and — worse — makes a character offset disagree
 * with what was consumed, so the next read resumes mid-character and drops a byte. So the
 * buffer is split on 0x0A first and only whole lines are decoded; the incomplete remainder
 * is carried as bytes. Only complete lines count: a half-written line would fail to parse. */
export function receiptTail(read) {
  let offset = 0;
  let carried = Buffer.alloc(0);
  return () => {
    let whole;
    try { whole = read(); } catch { return []; }
    const chunk = Buffer.concat([carried, whole.subarray(Math.min(offset, whole.length))]);
    offset = whole.length;
    const end = chunk.lastIndexOf(0x0a);
    if (end < 0) { carried = chunk; return []; }
    carried = chunk.subarray(end + 1);
    return chunk.subarray(0, end).toString('utf8').split('\n')
      .flatMap(line => { try { const row = JSON.parse(line); return row.counts ? [row.file] : []; } catch { return []; } });
  };
}

/** Run one Node test child over `paths`, returning its receipt-derived file
 * records. `testArguments` may replace the whole command line, which is how a
 * stage wraps its files in a cluster runner.
 *
 * `onFileDone`, when given, is called once for every file whose summary the
 * child has written to the receipt while the child is still running. The
 * receipt is written one line per finished file (the reporter above yields a
 * file's summary as it completes), so this is the child's real progress, not
 * an estimate of it; the caller uses it to hand back slots it no longer needs.
 * A line that is not yet complete is left for the next read. */
async function runNodeGroup({ root, cwd, paths, env, quiet, testArguments, receiptPrefix, spawnChild = spawn, concurrency, onFileDone }) {
  const directory = mkdtempSync(resolve(tmpdir(), 'anywhere-node-tests-'));
  const receipt = resolve(directory, `${receiptPrefix}receipt.jsonl`);
  // Each read starts where the previous one stopped, so the cost is one pass over the
  // receipt in total, not one pass per tick.
  const finishedFiles = receiptTail(() => readFileSync(receipt));
  const reported = new Set();
  const progress = onFileDone ? setInterval(() => {
    for (const file of finishedFiles()) {
      if (reported.has(file)) continue;
      reported.add(file);
      onFileDone();
    }
  }, 50) : undefined;
  if (progress) progress.unref?.();
  try {
    const args = [`--test-reporter=${reporter}`, `--test-reporter-destination=${receipt}`];
    if (concurrency !== undefined) args.push(`--test-concurrency=${concurrency}`);
    if (quiet) args.push('--test-timeout=60000');
    else args.push('--test-reporter=spec', '--test-reporter-destination=stdout');
    const command = testArguments ? testArguments(args, paths) : ['--test', ...args, ...paths];
    // Asynchronous on purpose: a synchronous child would block the event loop
    // and make a multi-group run sequential again.
    const child = await new Promise(fulfill => {
      const spawned = spawnChild(process.execPath, command, { cwd, env: nodeEnv(env), stdio: 'inherit' });
      let error;
      spawned.once('error', value => { error = value; });
      spawned.once('close', (code, signal) => fulfill({ status: code, signal, error }));
      // A suite interrupted by a signal must reap its children, not leave a
      // cluster of node:test processes writing into their temporary receipts.
      // Each child owns its own pair of handlers, so concurrent groups never
      // remove a sibling's.
      const stop = () => { try { spawned.kill('SIGTERM'); } catch {} };
      process.once('SIGINT', stop);
      process.once('SIGTERM', stop);
      spawned.once('close', () => {
        process.off('SIGINT', stop);
        process.off('SIGTERM', stop);
      });
    });
    if (progress) clearInterval(progress);
    const cases = new Map(paths.map(path => [path, []]));
    const summaries = new Map();
    const wrappers = new Map();
    let valid = true;
    try {
      for (const line of readFileSync(receipt, 'utf8').split('\n').filter(Boolean)) {
        const { file, ...data } = JSON.parse(line);
        const path = resolve(cwd, file);
        if (!cases.has(path)) continue;
        if (typeof data.name === 'string') {
          // The parent runner adds a wrapper for each test file at 1:1.
          if (data.nesting === 0 && data.line === 1 && data.column === 1 && resolve(cwd, data.name) === path) {
            if (wrappers.has(path)) valid = false;
            wrappers.set(path, data);
          } else cases.get(path).push(data);
        } else if (summaries.has(path) || typeof data.success !== 'boolean' ||
          !countFields.every(key => Number.isSafeInteger(data.counts?.[key]) && data.counts[key] >= 0)) {
          valid = false;
        } else summaries.set(path, data);
      }
    } catch {
      valid = false;
    }
    const files = Object.fromEntries(paths.map(path => {
      const summary = valid ? summaries.get(path) : undefined;
      const wrapper = valid ? wrappers.get(path) : undefined;
      let status = 'uncollected';
      if (summary && wrapper) {
        const { counts, success } = summary;
        status = counts.passed + counts.failed === 0 ? 'no_executed_tests'
          : wrapper.status === 'passed' && success && counts.tests === counts.passed && counts.failed === 0 && counts.cancelled === 0
            && counts.skipped === 0 && counts.todo === 0 ? 'pass' : 'fail';
      }
      const record = { status, tests: cases.get(path) };
      if (summary) record.counts = summary.counts;
      if (wrapper) {
        record.exit_code = wrapper.status === 'passed' ? 0 : (wrapper.exit_code ?? null);
        record.signal = wrapper.signal ?? null;
      }
      return [relative(root, path).split(sep).join('/'), record];
    }));
    return { exit_code: child.status, signal: child.signal ?? null, error: child.error, files };
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
}

/** Every requested file runs exactly once, either in the single child or in the
 * caller's declared partition of files. A partition that drops, repeats or adds
 * a selected file is a collection error, never a silently smaller run. */
export async function runNodeTests({ root, cwd, patterns, env, quiet = false, testArguments, groups, spawnChild, slots, concurrency = 1 }) {
  // Expand each pattern individually so one empty selector cannot silently
  // disappear when the same stage has another selector with matching files.
  const matches = patterns.map(pattern => globSync(pattern, { cwd }));
  const missing = patterns.filter((_, i) => !matches[i].length);
  if (missing.length || !patterns.length) {
    return { exit_code: null, passed: false, files: {},
      error: new Error(missing.length ? `No files match: ${missing.join(', ')}` : 'No Node test selectors supplied') };
  }
  const paths = [...new Set(matches.flat().map(file => resolve(cwd, file)))].sort();
  const runGroup = (paths, receiptPrefix) => {
    const count = Math.min(concurrency, paths.length);
    // The group holds one slot per file it may run at once. As files finish the
    // child cannot use that width any more — it has fewer files left than slots
    // — so each finished file hands one slot back while the child is still
    // running. The slots go to whichever lane is ready (a Rust group waiting for
    // its weight) instead of idling until this child's last file ends.
    const spawn = release => {
      let done = 0;
      return spawnGroup({ root, cwd, paths, env, quiet, testArguments, spawnChild, receiptPrefix, concurrency: count,
        ...(release && { onFileDone: () => {
          done += 1;
          // The child can still run `remaining` files at once, so it needs that many slots.
          const spare = count - Math.min(count, paths.length - done);
          if (spare > 0) release(Math.min(spare, 1));
        } }) });
    };
    return slots ? slots.run(count, spawn) : spawn();
  };
  if (!groups) {
    const run = await runGroup(paths, '');
    return { ...run, passed: run.exit_code === 0 && paths.length > 0 &&
      Object.values(run.files).every(file => file.status === 'pass') };
  }
  const partition = groups.files.map(group => group.map(file => resolve(cwd, file)));
  const covered = partition.flat().sort();
  if (JSON.stringify(covered) !== JSON.stringify(paths)) {
    return { exit_code: null, passed: false, files: {}, error: new Error(
      `Node test partition must cover every selected file exactly once (${covered.length} of ${paths.length})`) };
  }
  // Each group is an independent child with its own real fixture; only the
  // files assigned to it run there. Groups start together after their order is
  // fixed: the caller lists the heaviest shard first, so the longest child is
  // never the one still running when every other child has drained.
  const results = await Promise.all(partition.map((paths, index) => runGroup(paths, `g${index}-`)));
  const files = Object.assign({}, ...results.map(result => result.files));
  const failed = results.find(result => result.exit_code !== 0 || result.error);
  return { exit_code: failed?.exit_code ?? 0, signal: failed?.signal ?? null, error: failed?.error ?? null, files,
    passed: !failed && Object.values(files).every(file => file.status === 'pass') };
}

function spawnGroup(options) {
  return runNodeGroup(options).catch(error => ({ exit_code: null, error, files: {} }));
}

/** The two map readings this module needs, computed in this process instead of
 * one Node start each (a suite asks for the input digest before and after
 * every stage). The values are the same functions map.mjs calls, over the
 * same repo root, so the published receipts keep their exact shape. */
function semanticRoot(root) {
  const config = JSON.parse(readFileSync(resolve(root, 'semantic', 'config.json'), 'utf8'));
  return config;
}

function digestOf(root) {
  return inputDigest(root, semanticRoot(root));
}

function scenarioVerdicts(root, { results, not_applicable: notApplicable }) {
  const config = semanticRoot(root);
  const inventory = allFiles(root);
  const held = scenarioTests(loadMarks(root, config, inventory), loadScenarios(root, inventory));
  const scenarios = {};
  for (const [id, files] of held) {
    const verdict = scenarioResult(files, results, notApplicable);
    if (verdict) scenarios[`scenario:${id}`] = verdict;
  }
  return { digest: inputDigest(root, config), results: scenarios };
}

function writeTargetEvidence(config, directory, file, { status, lane, runtime }, digest) {
  const record = {
    target: `test:${file}`,
    file,
    digest,
    outcome: status,
    lane,
    database: clusterDatabase(config, file),
    duration_ms: 0,
    platform: runtime?.platform ?? process.platform,
    arch: runtime?.arch ?? process.arch,
  };
  publish(join(directory, `${sha(record.target)}.json`), record);
}

function publish(path, value) {
  // Each writer holds the result lock, so successive runs reuse one staging slot.
  const temporary = `${path}.tmp`;
  rmSync(temporary, { force: true });
  try {
    writeFileSync(temporary, JSON.stringify(value, null, 2) + '\n', { flag: 'wx', mode: 0o600 });
    renameSync(temporary, path);
  } finally {
    rmSync(temporary, { force: true });
  }
}

/** How many whole runs the timing history keeps. A reader wants at least two hot-cache
 * runs to compare (AGENTS.md: audit numbers come from ≥2 hot-cache measurements, never one
 * log), so the bound keeps a useful window without growing a file nobody prunes. */
export const TIMING_HISTORY_LIMIT = 20;

/** Overwrite the latest Rust target timings at `timingPath` and append the same run to the
 * history beside it, `<timingPath without .json>-history.jsonl`, keeping the newest
 * `TIMING_HISTORY_LIMIT` entries. The latest file is what the scheduler reads back for its
 * estimates; the history is what an audit reads, so one run's spans can be set against
 * another's instead of being overwritten by the next `npm test`.
 *
 * Each history line is `{ digest, timestamp, platform, arch, groups }` on one line. The
 * history is rewritten whole (newest last) through a staged write (temporary file, then
 * rename) as every other evidence file is, so a reader never sees a half-truncated file.
 * The history is diagnostic: a missing or unparsable line is dropped, and a history that
 * cannot be written (its path is a directory, say) is reported on stderr and the run goes
 * on — the latest file above is the scheduler's input and has already been written, and
 * nothing decides a verdict on the history. */
export function publishTimings(timingPath, cargoTargets) {
  publish(timingPath, cargoTargets);
  const history = timingPath.replace(/\.json$/, '') + '-history.jsonl';
  const entry = { ...cargoTargets, timestamp: new Date().toISOString() };
  const lines = [];
  try {
    for (const line of readFileSync(history, 'utf8').split('\n').filter(Boolean)) {
      try { lines.push(JSON.stringify(JSON.parse(line))); } catch {}
    }
  } catch {}
  try {
    lines.push(JSON.stringify(entry));
    const temporary = `${history}.tmp`;
    rmSync(temporary, { force: true });
    try {
      writeFileSync(temporary, lines.slice(-TIMING_HISTORY_LIMIT).join('\n') + '\n', { flag: 'wx', mode: 0o600 });
      renameSync(temporary, history);
    } finally {
      rmSync(temporary, { force: true });
    }
  } catch (error) {
    console.warn(`[test-evidence] Rust timing history not updated (${history}): ${error.message}`);
  }
}

function stageGroups(stages) {
  const flat = [];
  const groups = [];
  for (const stage of stages) {
    const members = Array.isArray(stage?.parallel) ? stage.parallel : [stage];
    if (!members.length) continue;
    const indexes = [];
    for (const member of members) {
      if (!member?.name || typeof member.run !== 'function') throw new Error('a suite stage needs a name and a run function');
      indexes.push(flat.length);
      flat.push(member);
    }
    groups.push(indexes);
  }
  return { flat, groups };
}

export async function recordSuiteEvidence({ root, config, stages, report = ".harness/results.json", lane: defaultLane = "regular" }) {
  if (!config.results || !stages.length) throw new Error('a result path and test stages are required');
  const perTarget = Boolean(config.evidence);
  const path = resolve(root, config.results);
  if (perTarget) mkdirSync(path, { recursive: true });
  else mkdirSync(dirname(path), { recursive: true });
  const lock = perTarget ? join(path, '.lock') : path + '.lock';
  const fd = openSync(lock, 'wx', 0o600);
  try {
    const digest = digestOf(root);
    const snapshot = perTarget ? verificationInputDigest(root, config) : digest;
    // Per-target records drive the map. The whole-suite report independently
    // binds the gate outcome to every verification input.
    const reportPath = perTarget ? resolve(root, report) : path;
    mkdirSync(dirname(reportPath), { recursive: true });
    const { flat, groups } = stageGroups(stages);
    const evidence = { digest: snapshot, platform: process.platform, arch: process.arch,
      scope: 'rust-and-node', outcome: 'fail', results: {}, stages: flat.map(({ name }) => ({
        name, status: 'not_run', exit_code: null,
      })) };
    publish(reportPath, evidence);
    const watched = new Set(filesUnder(root, config.tests || [], undefined, allFiles(root)));
    const targetDigests = perTarget
      ? withDigestMemo(() => new Map([...watched].map(file => [file, targetDigestForFile(root, config, file)])))
      : null;
    const results = {};
    const receipts = new Map();
    let exitCode = 0;
    let unchanged = true;
    const assertUnchanged = () => {
      if (digestOf(root) !== digest) {
        unchanged = false;
        throw new Error('Verification inputs changed before starting test targets');
      }
      return digest;
    };
  const recordExecution = (index, name, started, execution, ended, endDigest) => {
      const stage = evidence.stages[index];
      const { exit_code, signal, error, passed, files, harnesses, cargo_targets, runtime, failure } = execution;
      if (runtime && (!/^[a-z0-9]+$/.test(runtime.platform ?? '') || !/^[a-z0-9]+$/.test(runtime.arch ?? ''))) {
        throw new Error('Invalid test execution runtime');
      }
      Object.assign(stage, { exit_code, signal: signal ?? null, duration_ms: Math.round((ended ?? performance.now()) - started) });
      if (runtime) stage.runtime = { platform: runtime.platform, arch: runtime.arch };
      if (error) stage.error = error.message;
      if (files) stage.files = files;
      if (harnesses) stage.harnesses = harnesses;
      if (cargo_targets) stage.cargo_targets = cargo_targets;
      // A Rust stage that ran no harness keeps its reason on the stage record.
      if (failure) stage.failure = failure;
      stage.end_digest = endDigest;
      unchanged &&= stage.end_digest === digest;
      stage.status = !unchanged ? 'stale' : exit_code === 0 && passed !== false ? 'pass' : 'fail';
      if (error) console.error(`[test-engine] ${name}: ${error.message}`);
      console.log(`[test-engine] ${name}: ${stage.status} (exit ${exit_code}, ${stage.duration_ms} ms)`);
      const accepted = Object.entries(files ?? {}).filter(([file, record]) =>
        watched.has(file) && (record.status === 'pass' || record.status === 'fail'));
      const lane = flat[index].lane ?? defaultLane;
      for (const [file, { status }] of accepted) {
        if (perTarget && clusterDatabase(config, file) && lane !== 'cluster') continue;
        const key = 'test:' + file;
        if (results[key] !== 'fail') {
          results[key] = status;
          receipts.set(file, { status, lane, runtime: stage.runtime });
        }
      }
      return (!unchanged || exit_code !== 0) ? (exit_code || 1) : 0;
    };
    for (const indexes of groups) {
      for (const index of indexes) evidence.stages[index].status = 'running';
      publish(reportPath, evidence);
      const finished = await Promise.all(indexes.map(async (index) => {
        const { name, run } = flat[index];
        const started = performance.now();
        let execution;
        try {
          execution = await run(watched, assertUnchanged);
        } catch (error) {
          execution = { exit_code: null, error };
        }
        return { index, name, started, ended: performance.now(), execution };
      }));
      let groupCode = 0;
      const endDigest = digestOf(root);
      for (const item of finished) {
        const code = recordExecution(item.index, item.name, item.started, item.execution, item.ended, endDigest);
        if (code && !groupCode) groupCode = code;
      }
      publish(reportPath, evidence);
      // A failed member stops the next group. Members already running in this group finish.
      if (groupCode) {
        exitCode = groupCode;
        break;
      }
    }
    const derived = scenarioVerdicts(root, { results });
    evidence.end_digest = perTarget ? verificationInputDigest(root, config) : derived.digest;
    unchanged &&= evidence.end_digest === snapshot && derived.digest === digest;
    if (unchanged) {
      if (perTarget) for (const [file, receipt] of receipts) {
        writeTargetEvidence(config, path, file, receipt, targetDigests.get(file));
      }
      evidence.results = { ...results, ...derived.results };
      if (evidence.stages.every(stage => stage.status === 'pass')) evidence.outcome = 'pass';
    } else {
      for (const stage of evidence.stages) {
        for (const file of Object.values(stage.files ?? {})) file.status = 'stale';
      }
    }
    publish(reportPath, evidence);
    return { evidence, exitCode: evidence.outcome === 'pass' ? 0 : (exitCode || 1) };
  } finally {
    closeSync(fd);
    rmSync(lock);
  }
}

export async function recordNodeEvidence({ root, config, files, scope }) {
  if (typeof config.results !== 'string' || !config.results) throw new Error('no semantic results path');
  const path = resolve(root, config.results);
  mkdirSync(dirname(path), { recursive: true });
  const lock = `${path}.lock`;
  const fd = openSync(lock, 'wx', 0o600);
  try {
    const digest = digestOf(root);
    if (!/^[0-9a-f]{16}$/.test(digest)) throw new Error('invalid verification input digest');
    const base = { digest, platform: process.platform, arch: process.arch, scope, outcome: 'fail' };
    publish(path, { ...base, scope_outcome: 'running', results: {} });

    let evidence;
    let failed;
    try {
      const watched = new Set(filesUnder(root, config.tests || [], undefined, allFiles(root)));
      if (!files.length || new Set(files).size !== files.length || files.some(file => !watched.has(file))) {
        throw new Error('each evidence file must be unique and included in semantic test inputs');
      }
      const collected = Object.fromEntries(await Promise.all(
        files.map(async file => [file, await runFile(root, file)])));
      const results = Object.fromEntries(Object.entries(collected)
        .filter(([, record]) => record.status === 'pass' || record.status === 'fail')
        .map(([file, record]) => [`test:${file}`, record.status]));
      const derived = scenarioVerdicts(root, { results });
      const unchanged = derived.digest === digest;
      const scopePassed = unchanged && Object.values(collected).every(record => record.status === 'pass');
      if (!unchanged) {
        for (const record of Object.values(collected)) record.status = 'stale';
      }
      evidence = {
        ...base,
        end_digest: derived.digest,
        scope_outcome: scopePassed ? 'pass' : 'fail',
        results: unchanged ? { ...results, ...derived.results } : {},
        files: collected,
      };
      failed = Object.values(collected).find(record => record.exit_code !== 0);
    } catch (error) {
      publish(path, { ...base, scope_outcome: 'fail', results: {} });
      throw error;
    }
    publish(path, evidence);
    return { evidence, exitCode: failed?.exit_code ?? (evidence.scope_outcome === 'pass' ? 0 : 1) };
  } finally {
    closeSync(fd);
    rmSync(lock);
  }
}

/** Which bound scenarios have no passing evidence, and where each one's evidence
 * is produced. A suite's `outcome: pass` only says that what ran passed; a
 * scenario whose tests no lane executed stays without a verdict, and nothing
 * used to say so.
 *
 * `held` is the scenario → bound test files map (`scenarioTests`) and `results`
 * the fresh `test:<file>` → status records. A scenario is settled when every
 * bound file passed. Otherwise its gap is the files that did not pass, and the
 * gap is one of two kinds:
 *
 *   - `windows`: every file in the gap is declared Windows-native *and* that
 *     declaration is anchored: each declared file is bound by a scenario the
 *     same declaration names. The evidence is produced only on a Windows test
 *     host. Off Windows it blocks like any other gap unless the caller
 *     explicitly chose to defer Windows evidence (`deferWindows`); on Windows
 *     itself it is always a real gap.
 *   - `posix`: the mirror image. Every file in the gap is declared POSIX-native
 *     under `posix_native_evidence`, anchored the same way: a test that exists
 *     only for bash, sandbox-exec or macOS hosts. The evidence is produced only
 *     off Windows. On Windows it blocks like any other gap unless the caller
 *     explicitly chose to defer POSIX evidence (`deferPosix`); off Windows it is
 *     always a real gap. A file declared both Windows- and POSIX-native counts
 *     as Windows-native here; the check refuses such a declaration.
 *   - `lane`: the files run in a named lane of this repository. The lane is read
 *     from the configuration, never from a second list: `cluster_commands` for a
 *     declared PostgreSQL or MySQL file, the complete cluster lane for a
 *     `shared` file, and the standard suite for anything else.
 *
 * Also returned: `undeclared`, the declared Windows-native files that no
 * scenario in the same declaration binds, and `undeclaredPosix`, the same for
 * `posix_native_evidence.tests`. `tests` is a list of paths, so on its own it
 * can exempt any file whatever; anchoring it to `scenarios` closes that. Such
 * an entry exempts nothing and is reported for the caller to block.
 *
 * Pure: no files are read, so a test can hand in its own bindings and results.
 * `deferred` only says this gap is the kind `--defer-windows` or `--defer-posix`
 * may put off, on the one host each is allowed on.
 *
 * A deferral is for a record this host cannot write. A `fail` record is one it
 * did write: the test ran here and failed, so no declaration may put that off.
 * Such files are listed in `failed`, with their lanes in `failedLanes` (a subset
 * of `lanes`), and a gap with any of them is never `deferred`; `kind` then only
 * says where the declaration expected the records to come from.
 */
export function scenarioEvidenceGaps({ held, results, config, platform = process.platform, deferWindows = false, deferPosix = false }) {
  const declared = config.evidence?.cluster_files ?? {};
  const databaseOf = file => ['postgres', 'mysql', 'shared'].find(name => (declared[name] ?? []).includes(file)) ?? null;
  const declaredCommands = config.evidence?.cluster_commands;
  // The table itself may be mis-declared (a string, an array). Reading a property
  // of such a value does not fail, so it is checked by its type before any lookup.
  if (declaredCommands !== undefined && declaredCommands !== null &&
      (typeof declaredCommands !== 'object' || Array.isArray(declaredCommands))) {
    throw new Error(`semantic/config.json: evidence.cluster_commands must be an object of database → command, got ${JSON.stringify(declaredCommands)}`);
  }
  const commands = declaredCommands ?? {};
  // A command that is present but not a non-blank string is a broken declaration.
  // Falling back to the standard lane would send the reader to run a suite that
  // cannot produce this file's evidence, so it is refused instead.
  for (const database of ['postgres', 'mysql']) {
    const command = commands[database];
    if (command !== undefined && (typeof command !== 'string' || !command.trim())) {
      throw new Error(`semantic/config.json: evidence.cluster_commands.${database} must be a command string, got ${command === null ? 'null' : JSON.stringify(command)}`);
    }
  }
  const laneOf = file => {
    const database = databaseOf(file);
    if (database === 'shared') return 'npm test -- --with-cluster';
    if (database) return commands[database] ?? `npm test -- --with-cluster=${database === 'postgres' ? 'pg' : database}`;
    return 'npm test';
  };
  // The exemption is anchored: a declared file counts as native only when a
  // scenario named by the same declaration binds it. Windows-native and
  // POSIX-native are declared apart, each with its own anchored set.
  const anchored = key => {
    const native = config[key] ?? {};
    const bound = new Set([...(native.scenarios ?? [])].flatMap(scenario => held.get(scenario) ?? []));
    const tests = [...(native.tests ?? [])];
    return { only: new Set(tests.filter(file => bound.has(file))), undeclared: tests.filter(file => !bound.has(file)) };
  };
  const windows = anchored('windows_native_evidence');
  const posix = anchored('posix_native_evidence');
  const gaps = [];
  for (const [scenario, files] of held) {
    if (!files.length) continue;
    const missing = files.filter(file => results[`test:${file}`] !== 'pass');
    if (!missing.length) continue;
    const every = set => missing.every(file => set.has(file));
    const failed = missing.filter(file => results[`test:${file}`] === 'fail');
    const kind = every(windows.only) ? 'windows' : every(posix.only) ? 'posix' : 'lane';
    gaps.push({
      scenario, kind, files: missing, failed,
      // Each deferral is the caller's explicit choice, never the host's alone, and
      // only on the host that cannot produce the evidence. A record that says the
      // test ran here and failed is that host's own verdict: it is not put off.
      deferred: !failed.length && ((kind === 'windows' && platform !== 'win32' && deferWindows)
        || (kind === 'posix' && platform === 'win32' && deferPosix)),
      lanes: [...new Set(missing.map(laneOf))].sort(),
      failedLanes: [...new Set(failed.map(laneOf))].sort(),
    });
  }
  return { gaps, undeclared: windows.undeclared, undeclaredPosix: posix.undeclared };
}
