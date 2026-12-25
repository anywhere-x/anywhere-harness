---
id: journal-lease-expired
title: A commit after the lease expires - rejected, this advance abandoned, no re-commit
proves: [C-02, C-09]
edge: [地基：提交时租约已失效]
---

# A commit after the lease expires - rejected, this advance abandoned, no re-commit

English | [中文](journal-lease-expired.zh.md)

## Given

The advancer holds the lease of session `s-c9` and is executing a step. The Store's SQLite, PostgreSQL and MySQL tests each verify an expired credential, and the Runtime test checks that an advancer who has already lost the right attempts only one commit.

## When

1. The lease has expired and has been taken by another node: the original advancer comes to commit with its drafts, and the commit port rejects them as lease expired (C-02, C-09).
2. The rejected advancer abandons this advance and does not re-commit (C-09) — the node taking over will continue by the crash fill-in table, and the original advancer filling in rows would only create a double write.

## Then

- Not a single write under an expired lease lands (C-02).
- The two storage implementations behave the same on "an expired lease rejects the commit" (C-09).

## Glossary

- **Lease**: the credential that alone permits advancing an agent for a period of time; once expired, the write right is lost.
