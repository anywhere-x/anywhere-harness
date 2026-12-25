---
id: windows-shell-profile-redline
title: Writing the PowerShell profile on Windows always needs human approval
proves: [PM-13, PM-21, PM-24, DV-08]
---

English | [中文](windows-shell-profile-redline.zh.md)

## Given

The agent is about to copy a test file to the PowerShell profile on a simulated Windows device. The permission rules allow copying, and the write scope is the whole disk; all paths only take part in the decision, and no real file is accessed.

## When

1. Decide the write using respectively the profile path's original letter case, all lower case, all upper case, and the two kinds of directory separator.
2. Dispose of the same decision by a person being present, unattended, and AI review respectively.

## Then

- Every case and separator variant hits the same sensitive-path red line, and an allow rule cannot remove the red line.
- With a person present it waits for human approval; unattended or under AI review it is denied directly, and the copy is not executed.

## Glossary

- PowerShell profile: the user script file PowerShell reads on startup.
- Red line: a write to a sensitive path MUST be approved by a person.
