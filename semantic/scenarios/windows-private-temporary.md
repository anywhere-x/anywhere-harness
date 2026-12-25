---
id: windows-private-temporary
title: Windows private temporary directory, command environment and write authorisation
proves: [DV-11, DV-13, DV-21, DV-41]
---

English | [中文](windows-private-temporary.zh.md)

## Given

Start two Rust Devices on a real Windows machine and read each device's declared private temporary directory. Use PowerShell and an isolated fixture on NTFS.

## When

1. Read the two Devices' temporary-directory facts. Execute commands against the same Device using different data roots, authorising only that Device's private temporary directory. Check the default TEMP and TMP and the Chinese environment values passed in by the caller.
2. Override TEMP and TMP explicitly, giving the override directory write authorisation and an empty write authorisation respectively. Also use a real external process to check the PowerShell pipe.
3. Create files inside both authorised write roots, then try to change the files' ACL. A later command keeps only one of the write roots and tries to write inside the original write root.
4. Pass in a PSModulePath conflicting with the host's trusted environment, and check whether the command starts.
5. Shut down the Devices whose temporary directory is empty and non-empty respectively. Also create a Device private temporary directory under a parent directory carrying an `OWNER RIGHTS` inheritance entry, verifying that the marker in it can be read out.

## Then

- The two Devices declare different private temporary directories. After the data root changes, the default TEMP and TMP still reference the same Device's private temporary directory. The Chinese environment values stay as they are.
- The TEMP and TMP override values are passed to the command. An explicit authorisation allows writing to the override directory. With an empty write authorisation writing is impossible. The PowerShell pipe keeps the external process's output.
- The restricted command successfully creates files inside the authorised directory, and appending ACL authorisations is refused. The later command goes by this call's write-root authorisation, and the original write root's authorisation does not stay in the new token.
- A PSModulePath conflicting with the host's trusted environment makes the request refused before the command starts.
- On shutdown the Device reclaims an empty private temporary directory and keeps a directory containing command data. Under a parent directory carrying an `OWNER RIGHTS` inheritance entry, the Device's newly created private temporary directory is readable by a restricted command.

## Glossary

- A private temporary directory is a random directory independently owned by one run device and declared to the caller.
- A write root is a directory an explicit request authorises a command to write to.
