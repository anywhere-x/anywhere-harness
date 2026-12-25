---
id: runtime-installed-path
title: The engine starts from an installed path
proves: [RT-02, RT-05, RT-07]
edge: [服务接口：安装目录路径包含空格]
---

English | [中文](runtime-installed-path.zh.md)

## Given

The host installs the SDK outside the repository and puts the target platform's Rust engine into a separate installation directory. The directory path contains spaces.

## When

1. The host calls the launcher from a working directory different from the installation directory, passing in the engine's file path.
2. Read the engine HTTP health status through the returned address, then stop gracefully.
3. Check the installation directory and the automatically created data root.

## Then

- The program started is exactly the engine the host designated, and the connection address comes from the actual ready line.
- Spaces in the path are resolved as they are. The launcher has not treated URL encoding as a file path.
- Run data is written to the data root chosen at startup. The automatic data root is cleaned up after stopping, and the installation directory stays as it was.

## Glossary

- A **file path** is the path the operating system uses to open a local file; spaces are part of the path itself.
