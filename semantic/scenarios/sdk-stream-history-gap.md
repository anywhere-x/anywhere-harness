---
id: sdk-stream-history-gap
title: Commits between a history read and the first stream opening are not missed
proves: [SV-03]
---

# Commits between a history read and the first stream opening are not missed

English | [中文](sdk-stream-history-gap.zh.md)

## Given

The SDK has obtained entries and the observation cursor from the session timeline's first screen. Further facts are committed between the first-screen read and the establishment of the subscription.

## When

1. The SDK subscribes carrying the first screen's observation cursor, receiving the live-preview baseline and the gap commits.
2. After receiving one live preview the connection disconnects. The SDK resubscribes, receiving the entries committed after the disconnect.
3. The server declares that the history has changed, and the old connection then still has unconsumed events. The SDK reads a new first screen and continues subscribing.

## Then

- The first subscription passes the first-screen cursor as it is in the request body. The gap commits immediately enter the timeline already present from the first screen.
- The disconnected continuation passes the cursor of the last applied commit as it is. Live previews do not advance the cursor, and the commits after recovery still enter the original timeline.
- After receiving `reset`, the timeline is rebuilt from the new first screen, and the subscription uses the new first-screen cursor. Events buffered on the connection before the rebuild do not enter the new timeline.

## Glossary

- gap commit: a new fact produced after the history read completes and before the event connection is established.
- active resynchronisation: abandoning a position that cannot be continued, and obtaining the current complete state and the missing increments again.
