---
id: windows-sandbox-host-scope
title: Windows restricted write roots obey the embedded Device's host-directory restriction
proves: [DV-28, DV-41]
---

English | [中文](windows-sandbox-host-scope.zh.md)

## Given

Run the embedded Rust Engine and Local Device on a real Windows machine. The host lists one subdirectory of the workspace in `scope.deny_roots` and explicitly allows unsandboxed commands. The workspace has another sibling directory with the same name prefix.

## When

1. Send a restricted command lacking credentials through the product execution entry.
2. Use valid credentials to apply for the parent directory covering the protected subtree, then switch to authorising only the same-prefix sibling directory and the device's private temporary directory.
3. Use valid credentials to send another unsandboxed request, writing content to a test file in the protected subtree.

## Then

- The product entry refuses the request lacking credentials, and the command does not start.
- When a write root covers the protected subtree, the entry returns `PERMISSION_DENIED` before start. The sibling write root is approved by the actual directory relationship, and the write succeeds.
- The standalone unsandboxed request executes by the system-account permissions after the host's `allow_unsandboxed` authorisation, and writing the test file succeeds. The host's directory protection applies to a restricted command's write-root preparation, in line with DV-12 and DV-41.

## Glossary

- The host-directory restriction is configured by the device host and decided separately from the session's write-denial list.
