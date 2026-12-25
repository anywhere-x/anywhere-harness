---
id: patch-replace-text
title: Changing text in a long line requires a whole-line patch
proves: [TL-05, TL-16, PV-03]
---

English | [中文](patch-replace-text.zh.md)

## Given

The model gets only `apply_patch` as its write tool, and the file has long indented lines of Chinese text.

## When

1. Try to change text using `*** Replace` / `*** With`, `==` and a deleted line containing only part of the original, placing an add operation before the erroneous file section.
2. Modify the same passage with a complete deleted line and added line, then use a patch with line prefixes to write body text having the same names as these markers.
3. Check the device file, the change receipt, the tool definition the model receives and the next turn's call record.

## Then

- Non-whole-line expressions are all rejected. Illegal syntax writes nothing in the whole batch; when the syntax is legal but the original text does not match, the already confirmed earlier sections are kept and the current file is unchanged.
- A whole-line modification keeps the indentation and the file's line breaks. Markers with a line prefix are treated as body text.
- The model receives only the line-level patch syntax; the original patch and its result are paired with the call id, and no other write tool is added.

## Glossary

- Whole-line patch: a modification description using a space for context, a minus sign for a deleted line and a plus sign for an added line.
