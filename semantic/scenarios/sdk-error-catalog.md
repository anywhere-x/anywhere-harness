---
id: sdk-error-catalog
title: The error code catalogue is closed: one more or one less both fail the contract check
proves: [SK-10]
edge: [服务接口：实现抛出一个不在目录里的码, 服务接口：目录里的码在实现里不存在]
---

# The error code catalogue is closed: one more or one less both fail the contract check

English | [中文](sdk-error-catalog.zh.md)

## Given

The external interface carries a closed error-code catalogue in the machine contract `openapi.json` (`x-errors.catalog`). Two things guard it: the engine's own surface test holds the same table — all 37 catalogue codes in catalogue order — and provokes every code but three on the real engine over HTTP, pinning those three by name with their reasons, and the consistency check's `semantic/checks/openapi.mjs` compares the catalogue with the SDK's tables and the spec's route tables with `openapi.json`. A product JSON body has no byte limit, and a paging cap above its ceiling is the catalogue's own `INVALID_ARGUMENT` (SK-10).

## When

1. The implementation emits a code that is not in the catalogue: the surface test fails, naming the emitted code outside the catalogue — a new code used without being registered does not pass.
2. A code in the catalogue is provoked by no probe and is not on the test's pinned remainder list (three codes, each with its reason: `DEVICE_TLS_VERIFICATION_FAILED` needs a TLS server presenting an untrusted certificate, `ENGINE_UNAVAILABLE`'s drain window cannot be entered deterministically over HTTP, and `MODEL_CONFIG_REQUIRED` is raised by no Engine code path — a message submitted without any configuration is accepted and then rejected at the execution point as `INVALID_CONFIG`): the same test fails, naming the catalogue code without a provocation — a code lying in the catalogue that nothing raises likewise does not pass.
3. The SDK's error tables or a route table of the spec disagree with `openapi.json`: the consistency check's `openapi.mjs` fails.

## Then

- The catalogue and the implementation are pinned to each other by the engine's own tests: one more or one less both fail.
- Error codes are part of the product-surface contract, and a change must be made on both sides together (the paging-ceiling rejection of SK-10 also uses the catalogue's own code, creating no other).

## Glossary

- **error code catalogue**: the closed list of all error codes of the external interface; the implementation, the SDK's tables and the spec's route tables each correspond to it one to one.
