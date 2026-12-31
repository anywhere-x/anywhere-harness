---
id: release-one-version
title: A release publishes exactly the nineteen packages at one version, with the library packages built without the root install
proves: [RT-12]
edge: [服务接口：十九个包中有缺失或 tarball 携带的版本不止一个或混有不属于这十九个的包, 服务接口：以根安装构建库包]
---

English | [中文](release-one-version.zh.md)

## Given

The repository's workspace declares seven public library packages next to the platform packages, and every one of them carries the release version. The entry
packages `engine` and `device` name the platform packages by that exact version. The previous release's platform packages are on the registry; this version's are not, until
the release that publishes them has run.

## When

1. `pack-library-packages` is asked to build and pack the seven, with an npm that succeeds for every package.
2. It is asked again, and the npm install of the second package in dependency order (`engine-sdk`) fails.
3. It is asked again, and the build of `conversation-data` fails.
4. It is asked again with an output directory that already holds a tarball.
5. The bundle job of the workflow has laid its tarballs out in one directory and runs `release-bundle assemble` on it: once with all nineteen at one
   version, once with one of them at another version, once with one platform package missing.
6. A developer machine runs it with `--skip-install`, where every package's dependencies are already installed.

## Then

1. Seven tarballs are packed, one per library package, each named with the release version, each packed by npm itself straight into the output directory; the
   five that have a build are built, `engine` and `device` are packed from source; each package's own install runs inside that package and never at the
   repository root, so no previous release's platform package is downloaded, and a package starts only after the one it depends on is packed.
2. Nothing downstream of `engine-sdk` is started, and the refusal names the package and carries npm's own error.
3. `conversation-data` is not packed, and the refusal carries the compiler's message.
4. Nothing is run: a previous run's tarball can never be read as this run's.
5. The first assembles the bundle and names the version; the second is refused before anything is written and names both versions; the third is refused and
   names the missing package.
6. The seven are packed as before, with no install.

## Glossary

- **Library package**: one of the seven workspace packages the product imports, as opposed to a platform package, which carries a binary.
- **Root install**: `npm ci` at the repository root. It resolves the whole workspace, the entry packages' platform dependencies among them, and so fetches whatever platform packages the registry holds.
