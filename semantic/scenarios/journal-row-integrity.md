---
id: journal-row-integrity
title: Journal rows carry a format version and a content checksum, verifiable on read-back
proves: [J-02]
edge: []
---

# Journal rows carry a format version and a content checksum, verifiable on read-back

English | [中文](journal-row-integrity.zh.md)

## Given

Session `s-93`, main agent `m`. Two deployments: the single-machine form (SQLite) and the cluster form (Postgres).

## When

1. The advancer commits a batch of rows: the commit port computes each row's content checksum, stamps the current format version, and lands them in the same transaction as the content.
2. The session is archived and then unarchived: what the archive block holds are rows with these two fields, and they read back as-is after being put back.
3. A fork copies the prefix: the copied rows keep their own format version and checksum (copied verbatim, not recomputed).
4. Reading the journal afterwards (timeline rebuild, takeover recomputation): every row can be verified by its checksum that "the content is as it was when written"; the two implementations compute the same checksum from the same content.

## Then

- The journal tables of both implementations have the format-version and checksum columns, and the commit port is the only writer.
- The same row content yields the same checksum on both implementations (there is only one algorithm; implementations must not each invent their own).

## Glossary

- **Checksum**: a truncated hash of the content, detecting storage corruption on read-back; not an encrypted signature.
