---
id: engine-runtime-launch
title: Launching with the SDK runtime
proves: [RT-01, RT-02, RT-04, RT-05, RT-06, RT-07, RT-08]
edge: [服务接口：子进程启动后超时没打就绪行, 服务接口：引擎启动即退（配置错、端口占用）, 服务接口：`stopEngine` 后 SIGTERM 超时, 服务接口：`stopEngine` 对已退出的进程, 服务接口：没给工作目录, 服务接口：`startEngine` 带了 `config` 又给了 `port` 参数, 服务接口：`config` 里有拼错的段名/端口名]
---

English | [中文](engine-runtime-launch.zh.md)

## Given

The product has installed `@anywhere-x/engine-runtime` and `@anywhere-x/engine-sdk`. The POSIX host delivers the Rust engine executable separately, with no cluster services deployed.

## When

1. The host passes the engine executable as the `executablePath` argument of `startEngine()`, omitting `dataDir` and the deployment configuration. After receiving the ready address it creates a session, sends a message and reads the timeline over HTTP.
2. Request a stop, then stop the same child process again. Another start uses a fixture that does not respond to SIGTERM, verifying the exit mode after timeout.
3. Respectively try making the real Rust engine encounter an occupied port, and making the launch fixture not print the ready line, observing the startup failures.
4. The product explicitly gives `executablePath`, provides a complete `config` containing SQLite, the in-process bus and the local product registration switch, and additionally gives a `port` different from the configuration. Then misspell the section name `components` and attempt to start.

## Then

- The SDK manages the standalone Rust child process provided by the host, and the product uses the HTTP interface through the actual ready address. The npm package contains no engine.
- The default single-machine shape uses SQLite and the in-process bus, connecting to no cluster service. The automatic data root is cleaned up after stopping.
- A readiness timeout reports the timeout and ends the child process. An exit at startup reports the exit status, and the public error contains no raw stderr content.
- A normal stop first sends SIGTERM, and only on timeout terminates forcibly. A repeated stop returns the same exit result.
- The engine reads the configuration written into the data root, uses the explicitly designated port, and opens product registration on the local loopback. On a configuration error it refuses to start, reporting the exit status.
