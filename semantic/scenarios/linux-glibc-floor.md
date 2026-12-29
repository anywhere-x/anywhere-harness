---
id: linux-glibc-floor
title: Staging refuses a Linux executable that needs a glibc newer than the floor
proves: [RT-11]
edge: [服务接口：Linux 可执行文件要求的 glibc 高于 2.28]
---

English | [中文](linux-glibc-floor.zh.md)

## Given

The product's install script promises that a Linux host has glibc 2.28 or newer, and the floor the staging script enforces is 2.28. The staging script is the one every packaging path goes through: `npm run pack:engine`, `npm run pack:device` and the two-artifact default.

## When

1. An `anywhere-engine` and an `anywhere-device` are offered whose highest `GLIBC_` symbol version requirement is 2.28 or lower, with `--target x86_64-unknown-linux-gnu`.
2. The same two are offered again, but the device's highest `GLIBC_` requirement is 2.34.
3. The engine alone is offered with `--engine-only`, its highest requirement 2.30.
4. A device alone is offered with `--device-only`, and it names no `GLIBC_` symbol version at all.
5. A Mach-O pair is offered with no `--target`, the device naming `GLIBC_2.34` in the bytes a Linux reader would look at.

## Then

1. Both are staged; the manifest records the two digests and nothing about glibc, because the floor is a refusal and not a fact the package states.
2. Nothing is written to the staging directory and the refusal names `anywhere-device` and `GLIBC_2.34`.
3. Nothing is written and the refusal names `anywhere-engine` and `GLIBC_2.30`.
4. The device is staged: it is not a glibc consumer, so the floor does not apply to it.
5. The pair is staged as darwin: the glibc floor is read only for a Linux executable, and a non-Linux one is outside it whatever its bytes contain.
