---
id: device-search-hardening
title: Hardening and result quality of the search primitives: ignored directories, two-layer timeouts, line-level hits and the partiality declaration
proves: [DV-22, DV-16, DV-02]
edge: [执行设备环境：搜索原语在巨型树与灾难 pattern 下的有界返回]
---

# Hardening and result quality of the search primitives

English | [中文](device-search-hardening.zh.md)

## Given

Reproduce with one real engine process plus a scripted model service. Device-layer search (search / glob) faces three real risks: mistakenly scanning a giant tree (the user's home directory, the node_modules deep), a catastrophically backtracking pattern hogging a thread, and oversized files and over-long lines dragging down the scan and the model context.

## When

1. Traversal is driven by `os.walk`, checking the total budget and the cancellation flag at directory level and at entry granularity; `rglob`/`iglob` hand back control only when producing a match, so with a pattern that matches nothing the checkpoint never fires on a giant tree, hence they are dropped.
2. Noise directories (node_modules/.git/dist and the like) and the directory patterns of a `.gitignore` inside the search root are pruned during traversal; when the starting point is explicitly set inside an ignored directory that root is still searched — ignoring is a performance optimisation, not an access boundary (DV-16).
3. The two protective layers are orthogonal: a no-progress timeout per file (10 seconds, reset per file progress, checked at line granularity, catastrophic backtracking raising `SearchTimeoutError` as an error) and a total scan budget (30 seconds wall-clock; on exceeding it **no error is raised**, a partial result is returned and `budget_exceeded` is set). The line-level checkpoint checks the total budget first, then the single-file window.
4. Over-long lines (>2048 characters) are truncated before matching: single-line C-level backtracking holds the GIL, and the inter-line checkpoint has no chance to run before `re.search` returns (backtracking over 28 a's alone takes 9 seconds plus); truncation presses the backtracking input down to a bounded size.
5. Files over 10 MB are skipped and recorded in `skipped_oversized`; an over-long hit line is truncated and flagged; when the hit count reaches `max_matches` it is truncated and `truncated` is set.
6. The scan runs in a dedicated thread pool (isolated from the general `to_thread` pool); when the caller cancels, a shared event is set, and the scan thread exits by itself at the next checkpoint.

## Then

- Hits carry a line number and the line content (`{path, line_number, line}`), the path relative to the search starting point.
- When the budget is exhausted the result carries `budget_exceeded: true` and raises no error — the caller (the tool layer) tells the model about the partiality, suggesting a retry with a narrower scope, so the model does not misread "partially no hits" as "indeed no hits".
- A catastrophic pattern raises `SearchTimeoutError` within the single-file window (the pattern is at fault; error semantics); a lawful slow search is closed out by the total budget (partial-return semantics).
- Protocol v9: the response is an object carrying the partiality declaration; a missing field is rejected as `DEVICE_PROTOCOL_VIOLATION`, not silently treated as complete.
