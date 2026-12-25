---
id: sdk-live-snapshot-lifecycle
title: Reconnecting replaces the live preview; a late response of a closed subscription is reclaimed independently
proves: [SV-03, SV-13, MB-06]
edge: [服务接口：重连后收到完整实时预览快照, 服务接口：已关闭订阅的响应或回调迟到]
---

English | [中文](sdk-live-snapshot-lifecycle.zh.md)

## Given

The product has opened the session timeline and then observes the live preview through the SDK. Timeline entries and the preview are applied according to the fields the engine declares, separately.

## When

1. The first connection receives a complete preview and a delete operation, then disconnects.
2. After reconnecting an empty `live_snapshot` is received, followed by new previews and commit updates.
3. In another group of connections, the product cancels a subscription that has not yet returned and immediately opens a new subscription. The new subscription receives the snapshot first, and the old response returns afterwards.
4. The subscription is cancelled inside the ready callback that receives the first valid preview snapshot.

## Then

- The preview snapshot replaces the old preview as a whole, and later single updates apply normally. A commit update keeps the preview that was not superseded, and a preview update keeps the original commit cursor.
- The new subscription can publish state before the old request returns. The old response arriving afterwards releases read resources and publishes no old state, and the new subscription can still go on receiving events.
- When cancelled inside the ready callback, neither the current snapshot nor the later frames within the same response are published any more.

## Glossary

- **Complete preview snapshot**: all the live preview delivered by the current connection, declared through `live_snapshot`.
