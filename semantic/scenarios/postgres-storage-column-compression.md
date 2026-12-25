---
id: postgres-storage-column-compression
title: PostgreSQL initialisation declares LZ4 per column and keeps existing data
proves: [AR-17]
edge: [地基：PostgreSQL 创建大文本列或触发存储回收]
---

English | [中文](postgres-storage-column-compression.zh.md)

## Given

An independent PostgreSQL test store is used. The database build running table creation and repeated initialisation supports LZ4, and the existing database holds one journal.

## When

1. A new database is initialised, and the column compression declarations of the journal, timeline, context, run-step recovery views, inbox bodies, cross-agent delivery content and agent state are checked.
2. A long inbox body containing NUL characters and multi-byte Unicode, and one gzip archive byte string, are written and then read back.
3. Initialisation is repeated on the existing database whose columns still use the old compression declaration, then the journal content and the tables' physical file identifiers are checked.

## Then

- The specified columns of the new database all explicitly declare LZ4. The long inbox body actually uses LZ4, and the UTF-8 bytes read back are exactly as written.
- The gzip archive byte-string column follows the database's default column compression declaration, and the gzip bytes read back are exactly as written.
- The existing database's column compression declarations, journal content and the tables' physical file identifiers stay as they are.

## Glossary

- LZ4: a column compression algorithm supported by PostgreSQL.
- Table physical file identifier: the number by which PostgreSQL identifies a table's current storage file, usable for checking whether initialisation rewrote the table.
