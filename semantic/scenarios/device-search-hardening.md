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

1. Traversal is one explicit walk: each directory's entries are read in one pass through a held directory handle, sorted and visited one by one; the total budget and the cancellation flag are checked while the entries are read, before each child is visited and before each line is matched, so a pattern that matches nothing still passes a checkpoint on every entry of a giant tree.
2. Noise directories (node_modules/.git/dist and the like) and the directory patterns of a `.gitignore` inside the search root are pruned during traversal; when the starting point is explicitly set inside an ignored directory that root is still searched — ignoring is a performance optimisation, not an access boundary (DV-16).
3. The two protective layers are orthogonal: a no-progress window per file (10 seconds, measured on each 64 KiB read and on each line match; exceeding it is a device fault with code `RESOURCE_EXHAUSTED`, outcome `failed`) and a total scan budget (30 seconds wall-clock; on exceeding it **no error is raised**, a partial result is returned and `budget_exceeded` is set). A line-level checkpoint that finds the budget spent or the caller cancelled stops the scan there and sets `budget_exceeded`.
4. The regular expression is compiled by the Rust `regex` engine and matched with a finite automaton, so there is no backtracking to run away; what is bounded is the compiled size, before the scan starts — a program over 1 MiB is refused with `INVALID_ARGUMENT`, and so is a pattern over 4096 bytes. The bound on the complete deterministic automaton (512 KiB) refuses nothing: past it the engine runs the lazy automaton instead. Over-long lines (more than 2048 characters) are cut before matching and the hit carries ` [line truncated]`.
5. Files over 10 MB are skipped and recorded in `skipped_oversized`; an over-long hit line is truncated and flagged; when the hit count reaches `max_matches` it is truncated and `truncated` is set.
6. The scan runs in the device's operation worker, one queued operation among the device's other file operations; a cancelled or over-budget scan ends at its next checkpoint with the result gathered so far.

## Then

- Hits carry a line number and the line content (`{path, line_number, line}`), the path relative to the search starting point.
- When the budget is exhausted the result carries `budget_exceeded: true` and raises no error — the caller (the tool layer) tells the model about the partiality, suggesting a retry with a narrower scope, so the model does not misread "partially no hits" as "indeed no hits".
- A file or an expression that makes no progress for 10 seconds ends the operation with the device fault `RESOURCE_EXHAUSTED` (outcome `failed`; no partial result is returned); a lawful slow search is closed out by the total budget (partial-return semantics). A pattern whose compiled form is too large is refused before anything is read, as `INVALID_ARGUMENT`.
- The response is an object carrying the partiality declaration (`matches`/`paths`, `truncated`, `budget_exceeded`, and for search `skipped_oversized`); a missing field is rejected as `DEVICE_PROTOCOL_VIOLATION`, not silently treated as complete.
