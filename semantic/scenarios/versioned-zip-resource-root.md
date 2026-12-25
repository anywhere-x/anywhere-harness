---
id: versioned-zip-resource-root
title: The version directory of a system resource directly contains the resource content
proves: [DV-50]
---

# The version directory of a system resource directly contains the resource content

English | [中文](versioned-zip-resource-root.zh.md)

## Given

The system loads skills and STDIO MCP packages from ZIP.

## When

1. Read a ZIP whose content sits directly at the archive root.
2. Read a ZIP whose content sits in a unique top-level wrapper directory.
3. Read a ZIP with two layers of wrapper directories.
4. Read a ZIP containing an out-of-bounds member or a duplicate location.

## Then

- The content of the first two kinds of package is at the same level. The version directory directly contains the skill's or program's content.
- Two wrapper layers strip only the outer one, and the directory structure inside is kept as it is.
- A ZIP containing an illegal member or a duplicate location cannot become a resource package awaiting publication.

## Glossary

- **Version directory**: the resource root located by the resource name and the version identifier.
