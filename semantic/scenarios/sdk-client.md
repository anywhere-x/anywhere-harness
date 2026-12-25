---
id: sdk-client
title: TypeScript SDK: a product's front end and back end go the full chain through the SDK
proves: [SK-01, SK-03, SK-04, SK-05, SK-08, SK-09, SK-10, SV-01, SV-02, SV-03, DO-06, DO-07, DO-09]
edge: [服务接口：产品面请求没带 JWT 或验签失败, 服务接口：同一个阻塞重复答复, 服务接口：读一个 100 MiB 的文件不给 `length`]
---

# TypeScript SDK: a product's front end and back end go the full chain through the SDK

English | [中文](sdk-client.zh.md)

## Given

The product backend holds the product service key (SK-09) and connects to the engine with `AnywhereClient` of `@anywhere-x/engine-sdk`;
the product front end touches no key and connects to the engine through the data layer of `@anywhere-x/engine-sdk/browser` via the product backend's forwarding endpoint.
The model is a mock service (real HTTP), and the device is a local device (a real child process).

## When

1. The backend creates a session with the SDK: giving only the request id and the main agent id (no message and no configuration), with the product providing a stable request id. A retry with the same id and content returns the original `created` receipt.
2. The backend sends the first message with the SDK (body, images and complete configuration), and after receiving `accepted` subscribes to that agent's event stream.
3. The front end reads the target agent's first screen, taking the most recent Run and the observation cursor. After subscribing with the cursor, it applies the complete live preview and the preview changes and committed entries received afterwards.
4. After a disconnect the front end passes back that agent's last confirmed observation cursor in the request body. The server catches up the committed changes after that position. On receiving `reset` it rereads that agent's first screen, then subscribes from the new cursor.
5. The backend withdraws the queued input by the original id with the SDK, and stops the main agent by the observed Run id.
6. The backend does a batch `files/stat` with the SDK, then uses `files/read` omitting `length` to read the first 16 MiB and `X-File-Size`. It uses `files/write` with explicit create-new and checks the same-name conflict, then uses `exec` to run a command and reads the merged output.
7. The backend deliberately makes one call without the key: the SDK translates the 401 into an `EngineError` whose `code` is `UNAUTHORIZED` from the error code catalogue; it responds to the same block twice, the first time getting `recorded` and the second time receiving `BLOCK_NOT_FOUND`.

## Then

- The creation request has `request_id` designated by the product, and a retry with the same id and content keeps the original session. The input receipt echoes the accepted id (SK-01, SK-03).
- The connection delivers `live_snapshot`, live changes and `update`. Previews update by entry identity, and formal entries hide the corresponding previews by their declared `replaces`. Only an applied commit frame advances the observation cursor (SV-03).
- History pages by Run. Paging and standalone Run details use the same entry structure, and live commits merge by entry identity and version (SV-02, SV-01).
- The withdrawal echoes the original input id, the stop echoes the target Run id, and a late response keeps the `BLOCK_NOT_FOUND` error code (SK-04, SK-05, SK-08).
- Device batch operations return errors item by item, a chunked read carries the total length, and an optimistic-lock conflict returns `FILE_CONFLICT` (DO-06, DO-07, DO-09).
- Errors are all `EngineError`, with `code` taken from the closed catalogue; no key carried is `UNAUTHORIZED` (SK-09, SK-10).

## Glossary

- observation cursor: the target agent's observation position confirmed by the client.
- preview: temporary data used to display current progress before a formal entry commits.
