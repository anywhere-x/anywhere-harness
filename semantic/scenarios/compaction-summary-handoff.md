---
id: compaction-summary-handoff
title: The five-chapter handoff summary and the compaction-point reminder do not override new facts in the retained originals
proves: [CP-04, CP-17, CP-18]
edge: [地基：摘要记录模型 A，保留原文已切换到 B，之后出现压缩点提醒]
---

English | [中文](compaction-summary-handoff.zh.md)

## Given

An earlier environment reminder declares model A, permissions, the current device and working directory, and all available devices. A later environment reminder explicitly switches to model B, followed by one more user request. At compaction time the earlier stretch is folded, and model B's reminder and the user request keep their originals.

## When

1. Compaction is initiated, and the prompt actually sent to the summary model and the folded stretch are checked.
2. The summary model hands back five-chapter Markdown, the environment chapter recording model A as known at the end of the folded stretch.
3. After a successful compaction the model context is read, one more new message is appended, and the context is read again.
4. The model context is rebuilt from the journal, and the summary, the retained originals and the compaction-point reminder are checked again.

## Then

- The engine's default summary prompt uses English, requiring five fixed Markdown level-2 headings, in order `Current Goal and Progress`, `Key Decisions and Constraints`, `Open Items and Next Steps`, `Key References`, `Current Environment`. Where there is no content it writes `None`; it outputs only the body, does not wrap the whole text in code fences, distinguishes completed, planned and unconfirmed, and keeps the facts needed to continue the work.
- The prompt requires the environment baseline to rely only on the model, permissions, current device and working directory, and the available-device list explicitly declared last in the folded stretch. Environment items not explicitly declared in the stretch are omitted, and when there are no environment facts at all it writes only `None`. The model executing the summary call is not treated as a historical fact.
- The prompt states that the state the summary describes reaches only to the end of the folded stretch, and that explicit changes in the retained originals afterwards remain in effect; the actual summary input does not carry model B's reminder and the user request from the retained originals.
- The context order is the summary, model B's retained reminder and the user request, this compaction's compaction-point reminder, and the later added messages; the retained originals are not rewritten, the summary and the reminder are identical to the bodies saved in the compaction result, and they remain so after a rebuild.
- The compaction-point reminder tells the agent directly that the summary is a recollection of an earlier conversation and that the retained originals before the reminder are later experience, to be read in order and judgements updated by explicit new information; this reminder only marks that compaction happened here and does not reset the model or other state, a later-generated summary does not mean an old situation is more up to date, and subsequent new messages are handled normally. The body still provides the original-text retained-file device and path, and displays no diagnostic asides such as entry counts, journal row numbers or trigger reason; the structured trigger kind and cut point are still saved.

## Glossary

| Term | Definition |
|---|---|
| Folded stretch | The original context entries replaced by this summary |
| Compaction-point reminder | The reminder left at the coordinates where compaction happened, stating the summary's scope and where the originals are retained |
