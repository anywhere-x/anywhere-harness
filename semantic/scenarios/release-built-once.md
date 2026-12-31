---
id: release-built-once
title: A release is assembled once into a bundle that every publish verifies before it publishes
proves: [RT-12]
edge: [服务接口：十九个包中有缺失或 tarball 携带的版本不止一个或混有不属于这十九个的包]
---

English | [中文](release-built-once.zh.md)

## Given

The three build jobs have uploaded the twelve platform tarballs, the seven library tarballs are packed beside them, and the workflow has laid all of them out in one directory. The registry holds the previous release. A publish that stops midway (as v0.3.1 did, on the first of four names npm refused to create) used to mean building everything again, because the only tarballs were the run's own build artifacts and a re-run rebuilt them.

## When

1. `release-bundle` is asked to assemble the directory into `release-<version>/`, with a registry to plan against.
2. It is asked again without a registry.
3. It is asked again with the plan refused by the registry; with one of the nineteen missing; with a tarball that is not among the nineteen; with one at another version; with one under another name than the package it holds; with a file that is not a tarball; with a tarball that carries no `package.json`.
4. `verify` is asked to read a bundle as written, then one whose tarball was replaced by another of the same name, one with a tarball missing, one with a tampered `checksums.sha512`, one with a shortened manifest and one without a manifest.
5. npm itself packs a package whose file path is longer than ustar's 100 bytes, and the bundle reads that tarball.
6. Run as a program, `assemble` is asked twice for the same output directory.
7. The publisher is run as a program, with npm itself, against a registry of the test's own: two tarballs the registry does not hold, then the same two again; then three where the registry refuses the second, then the same three with the refusal lifted; then `--plan` over one the registry holds and one it does not.
8. Against a registry of the test's own that already holds the previous release as `latest`, the publisher is run with `--tag candidate`, then, after npm has installed the package from that registry by its exact version and without a version, with `--promote latest`, then `--promote latest` again.
9. Ask for the release build by branch and by run id, then from a merge with the same Git tree. Repeat with a different tree, a wrong tag or run, a pull request build, a failed build and a bundle with missing or changed source fields.

## Then

1. `release-<version>/` holds the nineteen tarballs, `manifest.json`, `checksums.sha512` and `verification-report.json`. The manifest lists the nineteen in the release's order, each with its name, version, shasum (the digest the registry reports back), sha512, size and file count; the report carries the checks and the plan's status and output.
2. The report carries the checks and no plan; none was asked for.
3. Nothing is written in any of these cases, and the refusal names the missing package, the stray tarball, both versions, the file, or the registry's own words.
4. The first is accepted and its manifest returned, which is what the publisher reads the tarballs from; each of the other five is refused and names what was broken.
5. Name, version, file count and shasum are read as npm states them.
6. The second is refused: a bundle is written once.
7. npm publishes each tarball and the publisher reads each digest back, and the registry holds the tarball's own shasum; the second run finds every package there with these bytes and writes nothing. The stopped run leaves the first published and the third never attempted, and the next run publishes on from where it stopped, without `--replace`; the plan names what is there and what is not, and publishes nothing.
8. The version lands under `candidate` alone and `latest` still names the previous release; installed by its exact version it is the package npm packed, and an install without a version still installs the previous release. The promote moves `latest` to it and reads that back, publishes nothing, and the same install without a version now installs the release. A promote that would point at a version the registry does not hold with these bytes stops before the first move; a move that fails or does not read back stops at that package and names it; `--replace` is refused beside `--promote`.
9. The matching release push supplies the same nineteen files in each accepted case. The other requests stop before publishing. A release pull request also checks its head commit and the tree of the proposed merge.

## Glossary

- **Bundle**: `release-<version>/`, the nineteen tarballs with their manifest, checksums and verification report, uploaded as one artifact that a publish — the run's own, or a later independent one — downloads and verifies before npm is given anything.
- **Plan**: `publish-packages.mjs --plan`, which asks the registry what it holds and whether npm would publish each tarball, and changes nothing.
- **Candidate**: a release published with `--tag candidate`: on the registry, installable by its exact version, invisible to `npm install <name>` until `--promote latest` moves the dist-tag to it.
