---
id: sdk-error-catalog
title: The error code catalogue is closed: one more or one less both fail the contract check
proves: [SK-10]
edge: [服务接口：实现抛出一个不在目录里的码, 服务接口：目录里的码在实现里不存在]
---

# The error code catalogue is closed: one more or one less both fail the contract check

English | [中文](sdk-error-catalog.zh.md)

## Given

The deployed external interface carries an error code catalogue; the openapi comparison in the consistency check matches the routes and the
error code catalogue one to one against the implementation (an over-limit request body goes through `INVALID_ARGUMENT`, SK-10).

## When

1. The implementation raises a code not in the catalogue: the contract check fails — a new code is used without being registered in the catalogue,
   and the gate goes red.
2. A code in the catalogue does not exist in the implementation: the same comparison fails — a code lying in the catalogue that nobody uses
   likewise does not pass.

## Then

- The catalogue and the implementation are pinned to each other: one more or one less both fail.
- Error codes are part of the product-surface contract, and a change must be made on both sides together (the cap rejection of SK-10 also
   uses the same code from the catalogue, creating no other).

## Glossary

- **error code catalogue**: the closed list of all error codes of the external interface; implementation and catalogue correspond one to one.
