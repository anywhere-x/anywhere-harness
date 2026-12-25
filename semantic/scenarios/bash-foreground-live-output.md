---
id: bash-foreground-live-output
title: Bash shows real command output in the foreground
proves: [EX-05, R-09, DV-18, DV-28, DV-32, SV-13]
---

English | [中文](bash-foreground-live-output.zh.md)

## Given

A user allowed to observe the session expands the Bash card. The command is still within the foreground budget.
The device explicitly declares that it supports foreground output observation.

## When

1. The same command first writes the first segment to standard output. Only after the observer has seen the first
   segment is the command allowed to write the second segment and the pause marker to standard error.
2. The command stops at the second barrier. The observer disconnects and reconnects, and another session tries to
   observe the same device execution. The head the device's byte window has already dropped is requested with a
   too-old cursor.
3. The observer releases the second barrier, and the command writes the end marker and exits. Another independent
   execution crosses the foreground budget, then observation continues from the same background process log.

## Then

- The first segment, the second segment and the pause marker enter the live output of the same tool call in
  order. While stopped at the barrier there is no final result yet.
- After reconnecting, the live output continues from the cursor and text already seen is not repeated. A session
  that is not allowed receives no output. A too-old device cursor gets an explicit byte gap, and reading the
  output does not change the original process.
- The Bash card's committed result replaces the live preview, and the end marker appears only once. A budget move
  to the background is still the original process, and the output of the same execution enters the background log
  by the original cumulative byte position.

## Glossary

- **Foreground output observation**: reading a bounded byte window of an in-progress Bash by call identity.
- **Byte cursor**: the cumulative byte position counted from the original command's first write.
