import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { readFileSync, readdirSync } from 'node:fs';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { gatedStoreCases, libraryModules, storeContractSelections } from './cluster-selection.mjs';

const { evidence: { cluster_files: files } } =
  JSON.parse(readFileSync(new URL('../semantic/config.json', import.meta.url), 'utf8'));

const CRATES = 'packages/engine/crates/';
// `packages/engine/crates/<crate>/tests/<name>.rs` -> [crate, test target name]
const targetOf = file => /^packages\/engine\/crates\/([a-z0-9-]+)\/tests\/([a-zA-Z0-9_-]+)\.rs$/.exec(file)?.slice(1) ?? null;
// The `--test <name>` targets of one selection, without the `-p` that leads it.
const testsOf = selection => selection.targets.filter((_, index, all) => all[index - 1] === '--test');

for (const database of ['postgres', 'mysql']) {
  test(`selects each declared ${database} contract source, its own library modules and no other`, () => {
    const [library, ...integration] = storeContractSelections(files[database]);
    const root = 'packages/engine/crates/engine-store/';
    const libraryFiles = files[database].filter(file => file.includes('/src/'));
    // Every declared library file maps to exactly one whole-module prefix, and those
    // prefixes are exactly the non-shared filters of the library selection.
    const own = libraryFiles.map(file => {
      const prefix = libraryModules.get(file.slice(root.length));
      assert.ok(prefix, `${database}: ${file} is declared but has no libraryModules prefix`);
      assert.ok(prefix.endsWith('::'), 'a declared module is selected as a whole-module prefix');
      return prefix;
    });
    assert.deepEqual(library, { package: 'anywhere-engine-store',
      targets: ['-p', 'anywhere-engine-store', '--lib'], filters: library.filters });
    assert.deepEqual(library.filters.filter(filter => !own.includes(filter)), gatedStoreCases,
      'everything else in the library selection is the shared gated set');
    for (const prefix of own) assert.ok(library.filters.includes(prefix), `${database}: ${prefix} is not selected`);
    // One Cargo call per crate, each led by its own package, and every declared
    // integration file is exactly one `--test` of the crate it lives in.
    const expected = new Map();
    for (const file of files[database]) {
      const target = targetOf(file);
      if (!target) continue;
      const crate = `anywhere-${target[0]}`;
      if (!expected.has(crate)) expected.set(crate, []);
      expected.get(crate).push(target[1]);
    }
    assert.deepEqual(integration.map(selection => selection.package), [...expected.keys()]);
    for (const selection of integration) {
      assert.deepEqual(selection.targets.slice(0, 2), ['-p', selection.package]);
      assert.deepEqual(selection.targets.slice(2).length % 2, 0);
      assert.deepEqual(testsOf(selection), expected.get(selection.package));
      assert.deepEqual(selection.filters, []);
    }
  });
}

test('rejects an unrecognized library test source', () => {
  assert.throws(() => storeContractSelections([
    'packages/engine/crates/engine-store/src/providers/mysql/future.rs',
  ]), /No anywhere-engine-store target is declared for/);
});

test('rejects a source outside the crates a single-database lane builds', () => {
  // Not a crate the lane knows how to build: it must be declared here, not silently taken for one.
  assert.throws(() => storeContractSelections([
    'packages/engine/crates/engine-core/tests/kernel_steps.rs',
  ]), /No single-database target is declared for a source outside engine-store, engine-server: /);
  assert.throws(() => storeContractSelections([
    'packages/engine/tests/kernel_steps.rs',
  ]), /No single-database target is declared for a source outside engine-store, engine-server: /);
});

test('every single-database lane also runs the Store cases gated behind the contract feature', () => {
  for (const database of ['postgres', 'mysql']) {
    const [library] = storeContractSelections(files[database]);
    assert.deepEqual(library.targets, ['-p', 'anywhere-engine-store', '--lib']);
    // Exactly the gated cases, never a whole module: the lane does not run the
    // uninstrumented neighbours the standard lane already covers.
    for (const name of gatedStoreCases) assert.ok(library.filters.includes(name), `${database}: ${name}`);
    // The database's own declared modules stay, each as a whole-module prefix.
    assert.equal(library.filters.length, new Set(library.filters).size, 'a case is selected once');
  }
});

test('each gated Store case is declared behind the feature in the crate source', () => {
  const root = new URL('../packages/engine/crates/engine-store/', import.meta.url);
  const fileOf = (name) => name.startsWith('bench_sql::') ? 'src/bench_sql.rs'
    : name.startsWith('providers::') ? 'src/providers/sqlite/health.rs'
    : name.startsWith('store::commit::') ? 'src/store/commit/queue.rs'
    : name.startsWith('store::read_batch::') ? 'src/store/read_batch.rs' : 'src/store/start_queue.rs';
  for (const name of gatedStoreCases) {
    const fn = name.split('::').at(-1);
    const text = readFileSync(new URL(fileOf(name), root), 'utf8');
    // Either the feature attribute sits directly above the case's own `#[test]`,
    // or the case lives in a module the feature gates as a whole (`mod tests`).
    const ownGate = new RegExp(`#\\[cfg\\(feature = "database-contract-tests"\\)\\]\\s*(?:#\\[[^\\]]*\\]\\s*)*(?:pub\\s+)?(?:async\\s+)?fn\\s+${fn}\\b`);
    const module = name.slice(0, name.lastIndexOf('::')).split('::').at(-1);
    const moduleGate = new RegExp(`#\\[cfg\\((?:feature = "database-contract-tests"|all\\(test, feature = "database-contract-tests"\\))\\)\\]\\s*(?:pub(?:\\([^)]*\\))?\\s+)?mod\\s+${module}\\s*\\{`);
    assert.ok(ownGate.test(text) || moduleGate.test(text),
      `${name}: not behind #[cfg(feature = "database-contract-tests")]`);
  }
});

/* A test binary gated as a whole file exists only in the instrumented build, so no standard
 * lane compiles it. If no cluster lane lists it either, it runs nowhere at all and nothing
 * reports that: the result file holds `{passed: 0, failed: 0}` for it and `check` sees no
 * scenario to miss. Three such binaries were dead that way. The declaration is the only
 * thing that places a file in a lane, so the declaration is what this holds to the source. */
const integrationBinaries = () => {
  const found = [];
  for (const crate of readdirSync(new URL('../packages/engine/crates/', import.meta.url), { withFileTypes: true })) {
    if (!crate.isDirectory()) continue;
    let names;
    try { names = readdirSync(new URL(`../packages/engine/crates/${crate.name}/tests/`, import.meta.url)); } catch { continue; }
    for (const name of names.filter(file => file.endsWith('.rs'))) {
      const file = `${CRATES}${crate.name}/tests/${name}`;
      const text = readFileSync(new URL(`../${file}`, import.meta.url), 'utf8');
      // The inner attribute at the start of a line: it gates the whole file. A plain `#[cfg(…)]`
      // above one `fn` or `mod` gates only that item, which the per-case rules cover.
      if (/^#!\[cfg\([^\n]*\bfeature\s*=\s*"database-contract-tests"/m.test(text)) found.push(file);
    }
  }
  return found.sort();
};

test('every test binary gated as a whole file behind the contract feature is listed in a cluster lane', () => {
  const gated = integrationBinaries();
  assert.ok(gated.length > 0, 'no gated binary found: the scan is broken, not the tree clean');
  const listed = new Set(Object.values(files).flat());
  const dead = gated.filter(file => !listed.has(file));
  assert.deepEqual(dead, [], `gated test binaries that no cluster lane runs:\n${dead.join('\n')}\nAdd each to the cluster_files lane of its database in semantic/config.json.`);
});

// Net `{` minus `}` outside strings and comments, for one line. Not a Rust lexer: it
// covers what a test module actually holds — `//` line comments, (nested) `/* */` block
// comments, `"…"` with `\` escapes, raw strings `r"…"`, `r#"…"#` (any number of `#`) and
// their `br` byte forms, byte strings `b"…"` and byte chars `b'…'`, and char literals. A `'` is a lifetime (and ignored) when it
// is followed by an identifier that does not close in the same literal; otherwise it is a
// char, so `'}'` and `'{'` do not count. A raw string or block comment still open at the
// end of a line resumes on the next one, which is the only state carried across lines.
const braceDelta = (line, state) => {
  let delta = 0;
  for (let i = 0; i < line.length; i++) {
    const rest = line.slice(i);
    if (state.rawEnd) {
      if (rest.startsWith(state.rawEnd)) { i += state.rawEnd.length - 1; state.rawEnd = null; }
      continue;
    }
    if (state.block > 0) {
      if (rest.startsWith('/*')) { state.block++; i++; } else if (rest.startsWith('*/')) { state.block--; i++; }
      continue;
    }
    if (rest.startsWith('//')) break;
    if (rest.startsWith('/*')) { state.block++; i++; continue; }
    // A literal starts here unless an identifier character precedes it (`x"…"`, `b3"`).
    // The `b` of a byte string / byte char (`b"…"`, `b'…'`) is part of the literal, not a
    // preceding identifier: it counts only when whatever is before it is not `[$\w]` either.
    const startsLiteral = () => i === 0 || !/[$\w]/.test(line[i - 1]);
    const bytePrefix = /^b(?=["'])/.exec(rest);
    const afterByte = bytePrefix && (i === 0 || !/[$\w]/.test(line[i - 1]));
    if (afterByte) i++;
    const at = () => line[i];
    const raw = /^(?:b?r)(#*)"/.exec(line.slice(i));
    if (raw && startsLiteral()) {
      state.rawEnd = `"` + raw[1]; i += raw[0].length - 1; continue;
    }
    if (at() === '"' && (startsLiteral() || afterByte)) {
      for (i++; i < line.length; i++) {
        if (line[i] === '\\') i++;
        else if (line[i] === '"') break;
      }
      continue;
    }
    if (at() === '\'' && (startsLiteral() || afterByte)) {
      const literal = /^'(?:\\(?:u\{[0-9a-fA-F]+\}|x[0-9a-fA-F]{2}|.)|[^'\\])'/.exec(line.slice(i));
      if (literal) { i += literal[0].length - 1; continue; }
      continue; // a lifetime: not a delimiter
    }
    if (afterByte) continue; // `b` followed by a quote that opened nothing: not a delimiter
    if (rest[0] === '{') delta++;
    else if (rest[0] === '}') delta--;
  }
  return delta;
};
// The lines between a `mod name {` line and its matching `}`. A brace inside a string or a
// comment would otherwise end the module early and the cases after it would be lost
// silently — a module with no cases found is not reported as dead.
const inlineModuleBody = (lines, open) => {
  const state = { block: 0, rawEnd: null };
  let depth = 0;
  const body = [];
  for (let i = open; i < lines.length; i++) {
    depth += braceDelta(lines[i], state);
    if (i > open && depth === 0) break;
    body.push(lines[i]);
  }
  return body.slice(1).join('\n');
};

/* The same hole one layer in: a `mod … { … }` in `src/` whose `#[cfg(…)]` gates the whole
 * module compiles its `#[test]`s only in the instrumented build, and the lib harness is the
 * only thing that runs them. The lane reaches such a module in one of two ways — `libraryModules`
 * selects it as a whole-module prefix, or `gatedStoreCases` names each of its cases — and if
 * neither does, it runs zero cases and nothing reports that. That is how `postgres/lease.rs`
 * and `postgres/wake.rs` (the plan-lock tests) sat dead. Only a gate on the `mod` itself
 * counts: a `#[cfg(…)]` above one `fn` is a single gated case, which the per-case rule above
 * already covers, and a gated `#[path]` include with no `#[test]` of its own is a fixture
 * (the shared statement-count helpers), not a test module. */
const gatedLibraryModules = () => {
  const found = [];
  const readSource = (dir, candidates, modName) => {
    for (const candidate of candidates) {
      try {
        return { body: readFileSync(new URL(`../${dir}/${candidate}`, import.meta.url), 'utf8'), source: `${dir}/${candidate}` };
      } catch (error) {
        if (error.code !== 'ENOENT') throw error;
      }
    }
    throw new Error(`no source for gated mod ${modName} in ${dir} (tried ${candidates.join(", ")})`);
  };
  const walk = (dir) => {
    for (const entry of readdirSync(new URL(`../${dir}/`, import.meta.url), { withFileTypes: true })) {
      const file = `${dir}/${entry.name}`;
      if (entry.isDirectory()) { walk(file); continue; }
      if (!entry.name.endsWith('.rs')) continue;
      const lines = readFileSync(new URL(`../${file}`, import.meta.url), 'utf8').split('\n');
      lines.forEach((line, index) => {
        // `#[cfg(all(test, feature = "…"))]` (two closing parens) or the feature alone.
        if (!/^\s*#\[cfg\(all\(test, feature = "database-contract-tests"\)\)\]\s*$/.test(line)
          && !/^\s*#\[cfg\(feature = "database-contract-tests"\)\]\s*$/.test(line)) return;
        // The gated item: an optional `#[path = "…"]` attribute may sit between the gate and the `mod`.
        let at = index + 1;
        let pathAttribute = null;
        while (at < lines.length && /^\s*#\[path\s*=/.test(lines[at])) {
          pathAttribute = /^\s*#\[path\s*=\s*"([^"]+)"\]/.exec(lines[at])?.[1] ?? null;
          at++;
        }
        const mod = /^\s*(?:pub(?:\([^)]*\))?\s+)?mod\s+([a-zA-Z_][a-zA-Z0-9_]*)\s*(\{|;)/.exec(lines[at] ?? '');
        if (!mod) return;
        const modName = mod[1];
        // `mod name { … }` is inline; `mod name;` names another file. Rust resolves a child
        // module of `foo.rs` under `foo/`, of `mod.rs` beside it; `#[path]` overrides both.
        const stem = entry.name.replace(/\.rs$/, '');
        // `libraryModules` and `cluster_files` name the file that holds the cases: the declaring
        // file for an inline module, the resolved file for `mod name;`.
        // An inline module ends at the brace matching its opening one, not at end of file:
        // `queue.rs` has a gated `mod batch { … }` with no case, followed by an unrelated
        // `mod tests` that does have cases; slicing to EOF would credit them to `batch`.
        const inline = mod[2] === '{';
        const resolved = inline
          ? { body: inlineModuleBody(lines, at), source: file }
          : readSource(dir, pathAttribute
              ? [pathAttribute]
              : stem === 'mod'
                ? [`${mod[1]}.rs`, `${mod[1]}/mod.rs`]
                : [`${stem}/${mod[1]}.rs`, `${stem}/${mod[1]}/mod.rs`], mod[1]);
        const { body } = resolved;
        const cases = [...body.matchAll(/^\s*#\[(?:tokio::)?test\]\s*(?:#\[[^\]]*\]\s*)*(?:pub\s+)?(?:async\s+)?fn\s+([a-zA-Z_][a-zA-Z0-9_]*)/gm)]
          .map(match => match[1]);
        if (cases.length === 0) return;
        // The crate-internal path of the gated module: the declaring file's own module path
        // plus the `mod` name. `src/lib.rs` → the crate; `x/mod.rs` → `…::x`; `x.rs` → `…::x`.
        const declaredPath = file.slice('packages/engine/crates/engine-store/src/'.length).replace(/\.rs$/, '');
        // `lib.rs` is the crate root; `x/mod.rs` is the module `x`; `x.rs` is the module `x`.
        const segments = declaredPath === 'lib' ? []
          : declaredPath.split('/').filter(segment => segment !== 'mod');
        const modulePath = [...segments, modName].join('::');
        found.push({ file: resolved.source, declared: file, cases, modulePath });
      });
    }
  };
  walk('packages/engine/crates/engine-store/src');
  return found.sort((a, b) => a.file.localeCompare(b.file) || a.cases[0].localeCompare(b.cases[0]));
};

test('every library test module gated as a whole behind the contract feature is reached by a cluster lane', () => {
  const gated = gatedLibraryModules();
  assert.ok(gated.length > 0, 'no gated library module found: the scan is broken, not the tree clean');
  const root = 'packages/engine/crates/engine-store/';
  const registered = new Set([...libraryModules.keys()].map(file => root + file));
  const named = new Set(gatedStoreCases);
  // A module is reached when its file is registered as a whole-module prefix, or when every one
  // of its cases is named individually; otherwise at least one case runs nowhere.
  const dead = gated.filter(({ file, cases }) =>
    !registered.has(file) && cases.some(name => ![...named].some(sel => sel.endsWith(`::${name}`))));
  assert.deepEqual(dead.map(({ file, cases }) => `${file} (${cases.join(', ')})`), [],
    `gated library test modules that no cluster lane reaches:\n${dead.map(({ file }) => file).join('\n')}\nAdd each to libraryModules in scripts/cluster-selection.mjs and to the cluster_files lane of its database in semantic/config.json.`);
  // The plan-lock modules are the known-dead ones this rule was written for: the scan must
  // see them, or a clean result here would prove nothing. Each is declared by `lease.rs` /
  // `wake.rs` and resolves to the sibling `*_tests.rs` the registry names.
  for (const [declared, resolved] of [
    ['src/providers/postgres/lease.rs', 'src/providers/postgres/lease_tests.rs'],
    ['src/providers/postgres/wake.rs', 'src/providers/postgres/wake_tests.rs'],
  ]) {
    assert.ok(gated.some(module => module.declared === root + declared && module.file === root + resolved),
      `${declared}: the scan no longer finds this gated module`);
    assert.ok(registered.has(root + resolved), `${resolved}: not registered`);
  }
  // An inline `mod name { … }` under the gate is recognised and keyed by its own file.
  // `bench_sql.rs` is the real one in this tree: three cases inside `mod tests { … }`, each
  // also named in `gatedStoreCases`. A scan that lost them (say by ending the module at a
  // brace inside a string) would still report no dead module, so the count is pinned here.
  const bench = gated.find(module => module.file === root + 'src/bench_sql.rs');
  assert.ok(bench, 'bench_sql.rs: the inline gated module must be found');
  assert.equal(bench.declared, bench.file, 'bench_sql.rs: an inline module is keyed by its own file');
  assert.equal(bench.cases.length, 3, `bench_sql.rs: expected its 3 cases, found [${bench.cases.join(', ')}]`);
  for (const name of bench.cases) assert.ok(gatedStoreCases.includes(`bench_sql::tests::${name}`), `${name}`);
  // A `mod name;` gate is keyed by the file it resolves to, which is what the registry names.
  assert.ok(gated.some(module => module.declared === root + 'src/providers/postgres/database.rs'
    && module.file === root + 'src/providers/postgres/database/tests.rs'), 'database.rs: mod tests; must resolve to database/tests.rs');
});

test('every registered library prefix is the real module path of the gated module it names', () => {
  // `postgres/delivery_tests.rs` is mounted as `mod delivery_tests;`, so its cases are
  // `providers::postgres::delivery_tests::…`. It was registered as `delivery::tests::` for its
  // whole life: a prefix that matches no test runs zero cases and reports nothing, which is the
  // hole this whole file guards. Derive each module path from the source and hold the registry to it.
  const root = 'packages/engine/crates/engine-store/';
  const byFile = new Map(gatedLibraryModules().map(module => [module.file, module]));
  assert.ok(byFile.size >= libraryModules.size - 1, 'scan found fewer gated modules than the registry names');
  for (const [file, prefix] of libraryModules) {
    const module = byFile.get(root + file);
    if (!module) continue; // `queue.rs` is reached case by case as well; the rule above covers reachability
    assert.equal(prefix, `${module.modulePath}::`, `${file}: registered prefix is not the module's real path`);
  }
});

test('the library modules that ran nowhere are selected by the lane of their database', () => {
  // The dead ones of the third audit, by module prefix: the lane must actually filter on them.
  const selected = database => storeContractSelections(files[database])[0].filters;
  for (const prefix of ['providers::postgres::lease::tests::', 'providers::postgres::wake::tests::',
    'providers::postgres::tool_state::tests::', 'providers::postgres::commit::guard::tests::']) {
    assert.ok(selected('postgres').includes(prefix), `postgres: ${prefix}`);
  }
  for (const prefix of ['providers::mysql::lease::tests::', 'providers::mysql::tool_state::tests::',
    'providers::mysql::delivery_facts::tests::', 'providers::mysql::database::return_tests::']) {
    assert.ok(selected('mysql').includes(prefix), `mysql: ${prefix}`);
  }
});

test('the three binaries that ran nowhere are selected by the lane of their database', () => {
  // The dead ones of the second audit, by name: the lane must actually build them.
  const selected = database => storeContractSelections(files[database]).flatMap(testsOf);
  assert.ok(selected('postgres').includes('postgres_notice_intake_snapshot'));
  assert.ok(selected('postgres').includes('notice_intake_postgres'));
  assert.ok(selected('mysql').includes('mysql_config_provenance'));
});

test('each selected test target belongs to one crate only', () => {
  // `--test <name>` names a target of every package the Cargo call selects. Two crates with a
  // test of the same name (engine-store and engine-server both have `tests/observe.rs`) would
  // make a call ask each for the other's target. The lane selects one package per call, so a
  // name must not be declared for two crates at once.
  const ownerOf = new Map();
  for (const crate of readdirSync(new URL('../packages/engine/crates/', import.meta.url), { withFileTypes: true })) {
    if (!crate.isDirectory()) continue;
    let names;
    try { names = readdirSync(new URL(`../packages/engine/crates/${crate.name}/tests/`, import.meta.url)); } catch { continue; }
    for (const name of names.filter(file => file.endsWith('.rs')).map(file => file.slice(0, -3))) {
      if (ownerOf.has(name)) ownerOf.get(name).push(crate.name); else ownerOf.set(name, [crate.name]);
    }
  }
  for (const database of ['postgres', 'mysql']) {
    for (const selection of storeContractSelections(files[database])) {
      const crate = selection.package.replace(/^anywhere-/, '');
      for (const name of testsOf(selection)) {
        assert.deepEqual(ownerOf.get(name), [crate],
          `${database}: --test ${name} exists in [${ownerOf.get(name)}], so it cannot be selected for ${crate} alone`);
      }
    }
  }
});

test('collects the PostgreSQL wake module through its integration binary once', () => {
  const root = 'packages/engine/crates/engine-store/tests/';
  const [, integration] = storeContractSelections([
    root + 'postgres_run.rs', root + 'support/postgres_wake.rs',
  ]);
  assert.deepEqual(integration, { package: 'anywhere-engine-store',
    targets: ['-p', 'anywhere-engine-store', '--test', 'postgres_run'], filters: [] });
});

test('single-database preflight reports the selected missing executable only', () => {
  const fixture = new URL('../packages/engine/crates/engine-server/tests/cluster_support/run.mjs', import.meta.url);
  const child = spawnSync(process.execPath, [fileURLToPath(fixture), '--store-contracts', '--database=mysql'], {
    encoding: 'utf8',
    env: { ...process.env, ANYWHERE_TEST_POSTGRES_BIN: '/nonexistent/postgres', ANYWHERE_TEST_MYSQL_BASE: '/nonexistent/mysql' },
  });
  assert.equal(child.status, 1, child.stderr);
  assert.match(child.stderr, /^mysql: ANYWHERE_TEST_MYSQL_BASE=.+ npm run setup\r?\n$/);
});

/* A brace inside a string or a comment is not a delimiter. Before this was handled, an inline
 * module whose first string literal held a `}` was cut off at that line and every case after
 * it was lost — and because a module found with no case is not reported, the loss was silent.
 * The synthetic module below has, in order: a `}` inside an ordinary string (escaped quote
 * too), a `}` inside a raw string and a `r#"…"#` one, a `'}'` char literal, a `{` inside a
 * block comment that also holds `/*` nested, and two cases after all of them. Only a scanner
 * that pairs braces outside strings and comments finds exactly those two. */
test('an inline module ends at its real closing brace, not at a brace inside a string or comment', () => {
  const source = [
    'mod tests {',                                     // open = 0
    '    const a = "}" ;',
    '    const b = "said \\"}\\" ok";',
    '    const c = r"}"; const d = r#""}""#; const e = br##"}"##;',
    "    const f = '}'; let g: &'a str = \"x\"; const h = '\\u{7d}';",
    '    const z = b"}"; const y = b\'{\'; const w = br"}";',
    '    /* { /* nested } */ still comment } */',
    '    // } in a line comment',
    '    fn helper() {}',
    '    #[test]',
    '    fn first_case() {}',
    '    #[tokio::test]',
    '    async fn second_case() {}',
    '}',
    '// after the module',
    '#[test]',
    'fn not_in_the_module() {}',
  ];
  const body = inlineModuleBody(source, 0);
  assert.ok(body.includes('second_case'), `the module was cut early:\n${body}`);
  assert.ok(!body.includes('not_in_the_module'), 'the module ran past its closing brace');
  const cases = [...body.matchAll(/^\s*#\[(?:tokio::)?test\]\s*(?:pub\s+)?(?:async\s+)?fn\s+([a-zA-Z_][a-zA-Z0-9_]*)/gm)]
    .map(match => match[1]);
  assert.deepEqual(cases, ['first_case', 'second_case']);
  // The string-awareness is per construct: each of these lines alone must net zero braces.
  const fresh = () => ({ block: 0, rawEnd: null });
  for (const line of source.slice(1, 8)) {
    assert.equal(braceDelta(line, fresh()), 0, `a brace leaked through: ${line}`);
  }
  // The `b` of a byte literal is part of the literal; an identifier before a quote is not.
  assert.equal(braceDelta('let x = b"}"; fn f() {', fresh()), 1, 'b"…" must not leak its brace');
  assert.equal(braceDelta('const y = b\'{\'; }', fresh()), -1, 'b\'…\' must not leak its brace');
  // And a real delimiter still counts, including on a line that also holds a string with `{`.
  assert.equal(braceDelta('fn helper() { let s = "{"; }', fresh()), 0);
  assert.equal(braceDelta('fn helper() { let s = "{";', fresh()), 1);
  assert.equal(braceDelta('}', fresh()), -1);
});
