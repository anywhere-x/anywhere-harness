# Contributing

English | [中文](CONTRIBUTING.zh.md)

This guide tells you how to start developing once you have the Anywhere Harness source: how to set up, how the code is organised, what path a change takes, and how to prove it broke nothing else.

Before proposing a feature, read [What belongs in the engine?](docs/engine-design.md). Describe a normal run and a crash halfway through it. Which decisions belong to the product, and which facts must the engine preserve?

**If you are an agent:** read [AGENTS.md](AGENTS.md) first. It is the construction rulebook for this repository — the test order, the delivery gates and the things that must not be done — and it points to the `develop-harness` skill. This guide is the same workflow written for people.

## First, understand how this repository works

Development here follows one line: **specification → scenario → test → implementation → verification**.

- The **specification** is the only authority on what the engine does. Each constraint is one numbered sentence (such as `R-06`, `TL-02`). The implementation answers to it.
- A **scenario** is a story a person can read — given, when, then — that declares which constraints it proves.
- **Tests** attach to scenarios through the `@scenario` marker.
- The **consistency check** confirms that the specification, the registries, the scenarios and the test markers do not contradict one another.

So changing the engine is not "edit the code". **Work out first which constraints the behaviour you are changing belongs to**, then decide whether this is a specification gap (the spec is missing it or has it wrong) or an implementation deviation (the spec is right, the code is not). The two take different paths.

Enter the specification through the [specification overview](semantic/specs/README.md); the [global principles](semantic/specs/01-foundation/principles.md) explain why the engine is designed the way it is, so read those first.

## Setting up

You need:

- **Node 24.2 or a later 24.x** — `npm run setup` rejects other versions, 24.0 and 24.1 included: the scripts need `import.meta.main`, which arrived in 24.2.0
- **Rust 1.95.0** with `rustfmt` and `clippy` — `packages/engine/rust-toolchain.toml` pins the version, and rustup installs it for you. The repository's own commands find that toolchain whether or not it is on `PATH`; `npm run doctor` says if it cannot
- **Git**
- **PostgreSQL 14 or later, built with `--with-lz4` and `--with-ssl=openssl`** — the database contract tests refuse a server without server-side LZ4 ([server requirements](deploy/configuration.md#server-requirements), constraint AR-17), and the cluster tier's store contracts start the server with `ssl=on` and connect with verify-full, so a build without SSL passes `npm run setup`'s LZ4 check and fails the moment the cluster tier runs. `npm run setup` requires both and names the one that is missing. A distribution's package may not have them: check with `pg_config --configure`.
- **MySQL** — `mysqld` and `mysql`, for the MySQL contract tests
- **Redis** — `redis-server`. `npm test` needs it before it starts anything else and stops with an error when it is missing.

The three databases are yours to install; nothing in this repository downloads or builds them. `npm run setup` only records where they are, moving PostgreSQL out of `/tmp` when it finds it there. Put each one under `~/tools` (`~/tools/pg/bin`, `~/tools/mysql`, `~/tools/redis/bin/redis-server`), or point the environment variable named in the error at wherever it is. When one is missing or unsuitable, `npm run setup` stops and says for each one what it needs, how it is usually installed, and which variable to set.

None of the three needs to run as a persistent service. A green `npm run doctor` means the cluster tiers can run: `npm test -- --with-cluster[=pg|=mysql]` starts isolated instances from the recorded binaries and reclaims them itself, and `ANYWHERE_TEST_POSTGRES_URL` / `ANYWHERE_TEST_MYSQL_URL` are not needed. On Windows it means less: only the Store lanes start there (`--with-cluster=pg` and `--with-cluster=mysql` among them), because the lanes that drive the Rust Device need macOS `sandbox-exec` and refuse to start on any other system, and the Store contracts' PostgreSQL certificate needs OpenSSL on `PATH`, which `npm run doctor` does not check for; the Windows paragraph under "Environment and targeted verification" in [AGENTS.md](AGENTS.md) says which lanes run there. Those two variables matter only when a database contract test is run directly, outside the driver, where an unset variable makes the test run 0 cases silently.

Keep PostgreSQL out of `/tmp`. Its binaries record the absolute paths they were built against, and macOS clears `/tmp` on restart, after which `initdb` aborts and `npm test -- --with-cluster=pg` fails with `harnesses: []`. Check that first: when the build is kept elsewhere but still expects `/tmp` paths, restoring the symbolic links it names is the repair, before looking anywhere else. `npm run setup` itself copies a PostgreSQL it finds under `/tmp` to `~/tools/pg` (its `bin`, `lib` and `share`, checked by running the copy) and records that location instead; it refuses when `~/tools/pg` is already occupied, so set `ANYWHERE_TEST_POSTGRES_BIN` to an installation outside `/tmp` and run it again.

From the repository root: `npm run setup` checks the toolchain, installs Node dependencies and records where the databases are; `npm run doctor` checks the machine item by item and a failure says how to fix it; the last line installs the pre-commit hook, once per clone.

```sh
npm ci
npm run setup
npm run doctor
sh scripts/install-forbidden-text-hook.sh
```

`npm run setup` checks the Node version, checks the Rust toolchain, installs Node dependencies, builds the admin console and records the location of the three databases in `~/.config/anywhere-harness/machine.json`. It downloads nothing and builds no database. It writes inside the repository only `node_modules` and the admin console's `dist`; the databases stay where you put them (except a PostgreSQL under `/tmp`, see above) and a system database is never touched.

The pre-commit hook refuses a commit that carries text the project keeps out of its files, and a change to one side of a paired document whose pairing record was not re-recorded. Each clone installs it for itself, because git does not clone hooks; run the script again after a fresh clone.

<a id="branches-and-releases"></a>

## Branches and releases

Three kinds of branch, and each one is allowed to be in exactly one state.

| Branch | What it holds | Version it carries | Gates on it |
|---|---|---|---|
| `main` | What has been published | Always a version that is on the registry | All of them, always green |
| `develop` | What is being developed, integrated | The last published version until a release starts | All of them, always green |
| `release/<version>` | One release | The version it publishes, from its first commit | All of them; `test:env` reports a version not yet on the registry instead of failing on it |
| any other | One change on its way to `develop` | Whatever `develop` carries | All of them before it is merged |

**Why `main` is only ever published state.** The entry packages name the platform packages by exact version, and `npm run test:env` refuses a lockfile whose platform entry cannot be installed. The moment a version is bumped before its platform packages exist, that checkout can no longer install an engine. `test:env` tells the two apart by the branch it is run on: on `release/<version>` such an entry is reported as *pending this release* and does not block, and on any other branch the same entry blocks, because there a version nobody is publishing was bumped by mistake. So the bump never happens on `main`: it happens on a release branch, the one place that state is allowed, and the report names it.

<a id="a-change"></a>

### A change

1. Branch from `develop`: `<kind>/<what-it-does>`, where kind is `fix`, `feat`, `docs`, `spec`, `ci` or `release`.
2. Take the path in [How a change goes](#how-a-change-goes). Run the gates on your branch.
3. Open a pull request **into `develop`**, never into `main`. It is merged when its gates are green.
4. `develop` is merged into `main` only through a release branch, never on its own.

<a id="a-release"></a>

### A release

1. Branch `release/<version>` from `develop`. Its **first commit** is the version bump: every package moves together, the `@anywhere-x` dependency specs that pin them, the Rust workspace version, and both lockfiles (`cargo update --workspace` and `npm install --package-lock-only`, so no dependency moves). From here on `test:env` on this branch reports the platform packages as *not yet published* and passes.
2. Run the gates. The workflow builds the release branch as you push it: its bundle job rehearses the exact commit that will be tagged, before any tag exists. Then open a pull request **into `main`** and merge it: `main` now carries the version, and its build-and-check workflow runs there.
3. Tag that commit `v<version>` and push the tag. The workflow builds the twelve platform packages, assembles the release bundle — the seven library packages packed beside them, exactly nineteen tarballs at one version with a manifest, `checksums.sha512` and a verification report, in one `release-<version>/` artifact — and publishes that bundle through npm trusted publishing. No credential is stored anywhere; each package's trusted publisher names this repository and the workflow file. The bundle is built once: every pull request assembles and verifies it against the registry before any tag exists, and a publish reads it and never builds.
4. Or let the version go out as a candidate first, before the merge and the tag: push the release branch, and the workflow builds it and assembles the bundle. Dispatch the workflow **on the release branch** with `dist_tag` set to `candidate`: it publishes the nineteen under `candidate`, and `latest` still names the previous release. Install by exact version (`npm install @anywhere-x/engine@<version>`) and check. Then dispatch `publish-release.yml` on the same branch with `mode: promote` and `dist_tag: latest`: it moves the dist-tag to the bundle's versions, one package at a time, and publishes nothing. Then merge into `main` and push the tag as above: the tag run publishes nothing new, because every package is already latest, and succeeds. Moving a dist-tag under trusted publishing requires two things: npm 11.21.0 or later (the workflow installs one for every publish, and a plain publish moves `latest` itself for a package it finds on the registry with these bytes but not yet latest), and *Allow npm dist-tag*, off by default, turned on in each package's trusted publisher settings on npm.
5. After the first publish of a platform that had never been published (the win32 four were the first), configure its trusted publisher on npm. The publish step goes one package at a time in a fixed order and stops at the first name npm refuses — v0.3.1 stopped on the first win32 name — so everything before that package is on the registry and nothing after it. Once that package's publisher is configured, resume the run from the bundle, as step 6 says; the publisher leaves what is already there alone.
6. Delete the release branch. A fix to a released version is a new release: branch it from the tag, fix, bump the patch version, and go through the same steps.
   A version is released only once npm serves it. If the tag's run published nothing at all, the version was never out: fix on the release branch, merge, and move the tag to the new commit. If it published some of the nineteen and stopped, nothing is rebuilt: re-run the failed publish job of that run, or dispatch `publish-release.yml` with the run that built the bundle, and the publisher leaves what is already on the registry with these bytes alone and publishes on from where it stopped. Check what the registry holds before deciding which case it is; a failed publish job alone says nothing about how far it got.

A push to `main` or a pull request builds, assembles the bundle and checks it against the registry, and publishes nothing. Publishing runs from a `v*` tag or by hand.

<a id="what-a-release-is"></a>

### What a release is

Exactly nineteen packages at one version: the twelve platform packages and the seven library packages (`engine`, `device`, `engine-runtime`, `engine-sdk`, `device-protocol`, `conversation-data`, `conversation-skeleton`). They are published together because the entry packages depend on the platform packages by exact version, so a release that carried two versions would install a binary that is not the release's. This is constraint RT-12 in [the runtime chapter](semantic/specs/05-sdk/runtime.md).

## How a change goes

### 1. Align: work out what to change

When a request is vague, or conflicts with an existing constraint, **do not guess the intent**. Read the relevant design, restate what you are about to do in its own words, and confirm you understood before touching anything.

Then judge the impact — which constraints and which open issues this change touches:

`--index` lists the specification; `--changed` gives the affected area and its blockers.

```sh
node .agents/skills/develop-harness/scripts/map.mjs --index
node .agents/skills/develop-harness/scripts/map.mjs --changed <the files you changed…>
```

### 2. Change the specification

If the change alters a behaviour, change the constraint's wording in the specification first, and the edge-scenario table beside it. Constraint numbers are **never reused**: a new constraint gets a new number; a retired one keeps its number and is marked "abolished".

If you hit a question you cannot settle, register it under `semantic/issues/` instead of deciding on your own.

### 3. Write the scenario

Under `semantic/scenarios/`, write the event as given, when, then. The story MUST read as a story, and it declares which constraints it proves.

### 4. Write the failing test first

Mark the test with `@scenario` and confirm it **fails before you touch the implementation** — otherwise it proves nothing.

### 5. Implement

Implement to the scenario. Follow the implementation principles in [AGENTS.md](AGENTS.md).

### 6. Verify

From the repository root, in this order:

In order: the locked dependencies, the specification–scenario consistency check, then the Rust workspace and each Node package.

```sh
npm run test:env
npm run check -- --defer-windows   # on a Windows host: npm run check -- --defer-posix
npm test
```

All three MUST really exit 0. The flag on `check` is the one [docs/testing.md](docs/testing.md) prescribes: once evidence exists for Windows-only scenarios and for POSIX-only ones, no single host can produce both, and the strict check fails every native gap that was not explicitly deferred. `--defer-windows` off Windows and `--defer-posix` on Windows list those scenarios as deferred instead of blocking. Deferred is not passed: write them in the report as "target platform not verified", with their constraint numbers. Then confirm there is no blocker in the area your change touches, with the same flag on `map.mjs`:

```sh
node .agents/skills/develop-harness/scripts/map.mjs --changed --defer-windows <every file you changed…>   # --defer-posix on a Windows host
```

It has passed only when the output says `no blockers`.

A bug fix takes the same path: **write the scenario that reproduces it first**, then decide whether it is a specification gap or an implementation deviation.

## Changing documentation

Public documentation in this repository is maintained in English–Chinese pairs: `foo.md` is English, `foo.zh.md` is Chinese and `foo.i18n.yaml` is the consistency record. A change to either side updates the other, then re-records:

```sh
node .agents/skills/bilingual-docs/scripts/verify-translation-pairing.mjs --write <file>
npm run check:i18n
```

The rules are in [bilingual-docs](.agents/skills/bilingual-docs/SKILL.md). The specifications and scenarios under `semantic/` are paired like everything else, and make up most of the check; the issue register, the project checks and the wording table are kept in Chinese only.

## Command reference

| Command | Effect |
|---|---|
| `npm run setup` | Install tools and dependencies |
| `npm run doctor` | Check that the machine is ready |
| `npm run test:env` | Check the locked Rust dependencies, and that `npm ci` can be planned offline on every platform |
| `npm run check -- --defer-windows` | Specification–scenario consistency (`--defer-posix` on a Windows host); the scenarios this host cannot run are listed as deferred and reported as "target platform not verified" |
| `npm test` | Full test: the Rust workspace, then each Node package |
| `npm run test:dev` | The targeted test entry for development |
| `npm run build` | Sync contracts and build the SDK and admin console |
| `npm run check:i18n` | Bilingual documentation pairing check |
| `npm run build:native` | Build the engine and the device for every target of this host (Linux through zig against glibc 2.28) |
| `npm run release:platforms` | Stage the built executables through the glibc guard and pack one tarball per role per target |
| `npm run pack:engine` | Stage a built engine and pack it as `@anywhere-x/engine-<os>-<cpu>` |
| `npm run pack:device` | Stage a built Device and pack it as `@anywhere-x/device-<os>-<cpu>` |
| `npm run publish:packages` | Publish package tarballs to a registry; `--plan` first shows what would change |
| `node .agents/skills/develop-harness/scripts/serve.mjs` | Open the semantic map: each constraint's status and every open issue |

`npm test` cleans and rebuilds the shared SDK `dist`; **do not run it in parallel with another build that depends on the SDK**.

<a id="building-the-executables"></a>

### Building the executables

`npm run build:native -- --out-dir <empty-dir>` builds `anywhere-engine` and `anywhere-device` into `<empty-dir>/<target>/`, one directory per target. With no `--target` it builds the targets of the host it runs on: both Linux targets on any host, the darwin pair only on macOS and the win32 pair only on Windows, because a darwin or win32 binary is linked by that system's own toolchain. `npm run build:admin` must run first: the engine embeds three admin-console assets that are not tracked.

The Linux pair is cross-built through zig 0.17.1 against **glibc 2.28**, the floor the product's install script promises. The entry downloads the official zig archive for the host, checks its sha256 against the digest recorded in `scripts/build-native.mjs` and only then unpacks it; the zig on `PATH` is never used, and `--zig` names one only when you have a reason to. Rust's final link and the C compiler are both routed through the same zig wrapper — the cc crate reads `CC_<triple>`, rustc reads `CARGO_TARGET_<triple>_LINKER`, and a build that sets only the first is linked by the host's own linker against the host's own glibc, which is the 0.2.0 incident.

Every executable is then staged through `scripts/stage-native-artifacts.mjs`, whose glibc guard (RT-11) reads the highest `GLIBC_` symbol version from the binary itself and refuses a Linux executable that needs more than 2.28, naming the file and the version. The guard is what makes the floor a property of the bytes and not of whichever machine ran the build; `npm run release:platforms` runs the build output through it and packs one tarball per role per target.

`/.github/workflows/platform-packages.yml` runs this on every push to `main` or a release branch and on every pull request that changes more than documentation: three build jobs (one per OS, each starting from a Cargo cache keyed by the lock file, the toolchain pin and the build entry), then a bundle job that waits for all three, packs the seven library packages, and assembles the nineteen tarballs into `release-<version>/` through `scripts/release-bundle.mjs` — exactly the nineteen at one version, each read from its own `package.json`, with the publish plan against the registry in the report — and a publish job that runs only from a tag or by hand, verifies the bundle again and publishes exactly what it verified. Each job installs only the admin console's own dependencies, never the root workspace, so a build never needs the previous release to be on the registry. Publishing uses npm trusted publishing and stores no credential. `.github/workflows/publish-release.yml` publishes the bundle of a given run without building, for a publish that stopped midway; a trusted publisher on npm names one workflow file, so add it beside the build workflow before publishing from it.


A platform package is built from one executable that was built first, and the result is the same bytes for the same executable. `npm run pack:engine` and `npm run pack:device` each take three variables: `BINARY_DIR`, a directory holding `anywhere-engine` or `anywhere-device`; `TARGET`, the Cargo triple such as `aarch64-apple-darwin`; and `STAGING_DIR` and `OUT_DIR`, two empty directories. The version written into the package is read from the Cargo workspace, so the Rust toolchain must be installed; the command finds it where `npm run doctor` does. None of the directories may pass through a symbolic link, because the package is to contain what came from that directory and nothing else: on macOS `/tmp` and `/var` are links to `/private`, so `mktemp -d` is refused, and a directory under the home directory is the place to use.

The last two directories must be empty:

```sh
mkdir -p ~/pack/in ~/pack/stage ~/pack/out
BINARY_DIR=~/pack/in TARGET=aarch64-apple-darwin STAGING_DIR=~/pack/stage OUT_DIR=~/pack/out npm run pack:engine
```

### Publishing

`npm run publish:packages -- --registry <url> <tarball>…` first checks everything that can be checked without touching the registry, then publishes one package at a time, reading each digest back. A plain publish needs no identity from the script: under trusted publishing the identity exists only inside each `npm publish`, and the script never reads or prints it. Only when `--replace` is about to remove a version — the script's own call, which carries no identity — does it first ask npm who it is (`npm whoami`, a login npm has saved in `NPM_CONFIG_USERCONFIG` or the default files), stop when npm has no answer, and print the account name on that one line. Run it with `--plan` to see what it would do; a version that is already on the registry with other bytes is replaced only with `--replace`, which a registry that forbids overwriting needs and a public one does not.

## A few rules to know

- **Changes already in the working tree are not yours.** Do not `stash`, `reset` or `clean` someone else's work.
- **`.harness/` is written by the test tooling only.** Put no hand-made file there.
- **Never make a check green by skipping a test, loosening an assertion or swallowing an exception.** A failure means find the root cause.
- **A flaky failure is still a failure.** "It passed the next time" does not mean the problem is solved.
- **API keys, tokens, private keys and unredacted business data stay out of logs, ordinary responses and the repository.**

The full rules are in [AGENTS.md](AGENTS.md).

## Glossary

| Term | Meaning |
|---|---|
| **release branch** | `release/<version>`: the one branch allowed to carry a version that is not on the registry yet; it starts with the version bump and ends at the tag |
| **published state** | A checkout whose lockfile installs an engine on every published platform: the version it carries is on the registry |
| **library package** | One of the seven workspace packages the product imports, as opposed to a platform package, which carries a binary |
| specification | The only authority on what the engine does; every constraint carries a unique number. |
| constraint number | A unique identifier such as `R-06`; never reused. |
| scenario | A given–when–then story that declares which constraints it proves. |
| impact judgement | Working out which constraints and open issues a change touches. |
| affected area | The constraints, modules and scenarios a change touches directly or indirectly. |
| blocker | An unmet condition inside the affected area; all must be cleared before merge. |
| semantic map | Each constraint's status, computed from the semantic material, test markers and code paths. |
| platform package | An npm package carrying one Rust executable for one operating system and architecture, and nothing else. |
| glibc floor | The oldest glibc the product's install script promises a Linux host has: 2.28. The staging script refuses a Linux executable that needs more. |
| entry package | An npm package with no executable of its own that names the executable of the platform package matching the running machine. |
