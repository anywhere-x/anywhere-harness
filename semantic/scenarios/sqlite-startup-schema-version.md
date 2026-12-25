---
id: sqlite-startup-schema-version
title: On a SQLite version mismatch the actual and required versions are reported
proves: [CF-27]
---

English | [中文](sqlite-startup-schema-version.zh.md)

## Given

The local engine has already generated a SQLite file in an isolated directory. The test writes a different version number into that file.

## When

1. The engine is started with the original deployment configuration.
2. Standard error, the exit status and the database bytes are checked.

## Then

- The engine exits with a non-zero status before becoming ready. Standard error states the actual and the required version numbers and suggests using a compatible engine or backing up before upgrading the database.
- The diagnostic contains no database path. The database bytes stay unchanged.
