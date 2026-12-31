---
title: Testing rules
artifact: design
carrier: markdown
---

# Testing rules

English | [中文](testing.zh.md)

This document is the testing standard both repositories follow. Each repository carries its own complete copy; nothing here links to the other repository, so either one can be developed and tested on its own. The repository-specific part is the appendix at the end; everything before it applies to both.

Everything before the appendices is byte-for-byte identical in the two repositories. A change to the common part is made in both repositories in the same change; the pairing gate checks each copy against its translation, and the consistency check compares the two common parts. The appendices may differ.

## Why this exists

Without it, the same mistakes come back every time: a test that ran zero cases is reported as passing, a command in the documentation cannot be run as written, a test run's scratch files end up in a commit, someone "cleans up" a colleague's uncommitted work, or a green run is reported for input that has since changed. Each rule below was learned from one of those.

## 1. Use the existing entries

1. Run the repository's ready-made commands. Do not explore the test framework again, assemble an environment by hand, or edit tests to fit a local path.
2. When a test fails, first decide whether the cause is the environment, the fixture, or the product. Fix the root cause; never make a test pass by skipping, swallowing errors, deleting a still-valid assertion, or raising a timeout.
3. A command written in a document must run as written from the directory the document names. If it does not, that is a documentation defect and must be fixed, not worked around: the next person will hit it too.
4. Before blaming the code, check the environment with the repository's own diagnostic command (see the appendix). A missing service usually shows up as zero cases, not as an error.

## 2. Zero cases is not a pass

1. `running 0 tests` for a test binary means nothing was verified. Find out why before reporting anything.
2. A binary built only for another platform reports zero cases on this host. That is "not verified on this host", never "passed"; the report names the platform.
3. Read counts from the evidence file the test driver writes, not from lines scraped out of the log. Log scraping pairs the wrong header with the wrong summary and reports both false passes and false zeros.

## 3. Read the evidence file correctly

1. The full-suite result has one `outcome`. It is `pass` only when every lane ran and every one passed on the current input.
2. A partial tier (one database, one platform) writes `scope_outcome` for what it ran and still writes an overall `outcome`. That overall value is `fail` whenever the rest of the suite did not run in the same invocation. Report the tier by its `scope_outcome`, `exit_code` and per-file results, and say that it is a partial tier.
3. The result carries a digest of its input. A result whose digest does not match the current input counts as "not run". Any change to source, tests or specification text needs a new run.
4. A review signature is not part of that input. Signing a reviewed constraint does not invalidate a passing run and does not require a new one.

## 4. One input during a run

1. Do not change source, tests, specification text or build inputs while a full run is in progress. A run whose input changed is void.
2. Two runs that rebuild shared outputs must not overlap. Run one repository's final verification to completion before starting the other's.
3. When more than one person or agent works in the same working tree, do not run the full suite until the tree is quiet: another writer's edit in the middle of the run voids it.

## 5. Other people's changes

1. Changes already in the working tree belong to whoever made them. Never `stash`, `restore`, `reset`, `clean` or overwrite them. A stash that is popped a minute later still changed what another running build saw.
2. To look at the committed state, read it with `git show` or `git archive` into a directory outside the working tree. Do not check it out over the tree.

## 6. What may be committed

1. Stage files by name, or by the path you changed. Do not use `git add -A` / `git add .` in a tree where tests have run.
2. Before committing, list the staged files and check each one is part of the change. Test output, error contexts, screenshots, logs, databases and locally installed tools are never part of a change.
3. If a tool writes output outside its ignored directory, delete that output and record the invocation that produced it. The config's output directory is resolved relative to the config file; a command that does not load the config writes to the current directory instead.
4. Run `git diff --check` on the staged change and remove secret-looking lines before pushing. Pushing is not reversible.

## 7. What a report must say

1. State the result first: which commands ran, their real exit codes, how many cases were collected, and whether the outcome is `pass`.
2. Name every verification boundary: the tiers that were not run, the platforms that could not be exercised, and the databases that were not available. "Not verified on this host" is a valid result; leaving it out is not.
3. Distinguish failures caused by the change from failures already present on the base commit. Prove the distinction with evidence, not with an explanation.
4. Give wall-clock times measured from outside the run, and say whether a run was hot or cold cache. A cold first run after changing a low-level crate includes recompilation and is not comparable with a hot run.

## 8. Fixing a bug

1. Write the scenario that reproduces the behaviour first, then the test that binds to it, and confirm the test fails before writing the implementation.
2. Decide whether the defect is in the implementation or in the specification. If the specification was silent, the specification is fixed first; the implementation follows it.
3. A producer states what a thing is in an explicit field. A consumer reads that field and does not infer the same fact from a name, a body, a message, a timing or a missing field. When a rule is stated for one case as an exception, ask whether it should be the general rule instead.

## Appendix A — Engine repository (anywhere-harness)

### Entries

| Purpose | Command (from the repository root) |
|---|---|
| Environment check | `npm run doctor` |
| Standard full run | `npm run test:env`, `npm run check -- --defer-windows` (`--defer-posix` on a Windows host), `npm test`. The flag on `check` is required because no single host can produce both the Windows-only and the POSIX-only evidence: without it the strict check fails every native gap that was not explicitly deferred; with it those scenarios are listed as deferred instead of blocking. Deferred is not passed: report them as "target platform not verified", with their constraint numbers (see the notes). `npm run check` runs the translation pairing gate itself (the `translation-pairing` extension), so `npm run check:i18n`, the standalone "Document pairing" entry of Appendix B, is not part of the standard run. |
| One database tier | `npm test -- --with-cluster=pg` / `--with-cluster=mysql` |
| Full cluster tier | `npm test -- --with-cluster` |
| Targeted Rust test | `npm run cargo -- test -p <crate> --test <target> <name>` |
| Consistency and affected area | `node .agents/skills/develop-harness/scripts/check.mjs --defer-windows` (`--defer-posix` on a Windows host), `…/map.mjs --changed --defer-windows <paths>` (`--defer-posix` likewise) |
| Record a review | `…/map.mjs --review <ID> --by <name>` |

### Where things live

| Path | What | Committed |
|---|---|---|
| `semantic/specs/`, `semantic/scenarios/` | Constraints and the scenarios that prove them | yes |
| `packages/engine/crates/*/tests/`, `src/**/tests.rs` | Rust tests | yes |
| `.harness/results*.json` | Evidence written by the test driver | no |
| `.harness/rust-target-timings.json` | Per-target timings | no |
| `~/.config/anywhere-harness/machine.json` | Where this machine's database tools are | no (outside the repository) |
| `~/tools/pg`, `~/tools/mysql`, `~/tools/redis` | PostgreSQL, MySQL and Redis binaries and data | no (outside the repository) |

### Notes

- `doctor` reports all green as soon as the database tools are in place; it does not need the services to be running. The cluster tiers start isolated instances themselves. Do not start a database by hand for them and do not look for a `*_URL` to set.
- A cluster tier takes several minutes. A full `--with-cluster` run is about 10 minutes (last measured: 10m18s) and reports its own wall-clock time in every hand-over; that figure, not this one, is the evidence.
- Windows-only scenarios cannot run on another host. Report them as "target platform not verified" with their constraint numbers.
- The mirror holds on a Windows host: the POSIX-only scenarios declared under `posix_native_evidence` in `semantic/config.json` (bash, sandbox-exec and macOS tests, and the complete cluster lane) cannot run there. `--defer-posix` lists them as deferred instead of blocking, and only on Windows; report them the same way.
- A deferral covers a test that left no record on this host. A declared-native test that did run there and failed is a failure like any other: it is not deferred, and the consistency check names the scenario and the file with its lane.

## Appendix B — Product repository (anywhere-code)

### Entries

| Purpose | Command (from the repository root) |
|---|---|
| Frontend unit tests, all | `npm --prefix frontend test` |
| Frontend unit tests, subset | `node frontend/tests/run.mjs <name.test.ts>` (matches one file by name) |
| Browser tests, all | `npm --prefix frontend run test:browser` |
| Browser tests, one | `npm --prefix frontend run test:browser -- tests/<name>.spec.mjs` |
| Backend tests | `npm --prefix backend test -- <files>` |
| Frontend lint | `npm --prefix frontend run lint` |
| Frontend types | `cd frontend && npx vue-tsc --noEmit` (from the repository root) |
| Document pairing | `npm run check:i18n` |

### Where things live

| Path | What | Committed |
|---|---|---|
| `backend/src/**/*.test.ts` | Backend tests | yes |
| `frontend/tests/*.test.ts` | Frontend unit tests (run by `tests/run.mjs`) | yes |
| `frontend/tests/*.spec.mjs` | Browser tests (one Playwright test each) | yes |
| `frontend/playwright.config.ts` | Browser test configuration: source server, port, `baseURL` | yes |
| `docs/reference/verification.md` | The verification entries | yes |
| `frontend/test-results/` | Browser test output | no |

### Notes

- Browser tests go through `npm --prefix frontend run test:browser`. `npx --prefix frontend playwright test …` finds the package but keeps the current directory, so it never loads `frontend/playwright.config.ts`: there is no `baseURL`, no source server, every test fails on an invalid URL, and the output lands in `./test-results/` at the repository root, which is not ignored.
- Prettier is not a gate in this repository. Do not reformat files that are not part of the change.
- A command that writes to an untracked directory outside `frontend/` is evidence that the configuration was not loaded.
- `vue-tsc` runs from `frontend/`, where its `tsconfig.json` is. Do not write `npm --prefix frontend exec -- vue-tsc --noEmit`: `npm exec` does not pass the flag on, `vue-tsc` prints its help and exits 0, and no type was checked.
