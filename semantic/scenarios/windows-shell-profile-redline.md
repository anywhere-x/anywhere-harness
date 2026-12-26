---
id: windows-shell-profile-redline
title: Copying to the PowerShell profile on Windows is decided by the configuration, and a rule's glob is exact about case
proves: [PM-21, PM-24, DV-08]
---

# Copying to the PowerShell profile on Windows is decided by the configuration, and a rule's glob is exact about case

English | [中文](windows-shell-profile-redline.zh.md)

## Given

The agent is about to copy a test file to the PowerShell profile on a simulated Windows device. The write scope is the whole disk; all paths only take part in the decision, and no real file is accessed. The engine keeps no list of sensitive paths of its own, so the profile is a file like any other: what happens to it is the configuration's to say.

## When

1. One rule allows copying. Decide the write for the profile path in its original letter case, all lower case, all upper case, and with both directory separators, and dispose of each by a person being present with `proceed`, unattended with `proceed`, and AI review.
2. Add one rule that denies the profile path exactly as written. Decide the same paths again with a person present and `proceed`.

## Then

- With the rule that allows copying, every case and separator variant is allowed under every disposition. The engine asks about none of them on its own.
- With the denying rule, the path written exactly as the rule writes it is denied. A rule's glob compares letters as they are, so the other spellings of the same name are not matched by it: a configuration that wants every spelling forbidden names every spelling.

## Glossary

- PowerShell profile: the user script file PowerShell reads on startup.
