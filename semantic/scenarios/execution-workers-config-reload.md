---
id: execution-workers-config-reload
title: Loading the same deployment configuration twice or changing the concurrency cap while running
proves: [EW-01, EW-06, N-12]
edge: [运行设施：重复加载配置或运行中修改数量]
---

English | [中文](execution-workers-config-reload.zh.md)

## Given

A local `single` deployment configuration with fixed content, its working directory, database file and listening port isolated beforehand. The configuration sets the in-flight run cap to 1. The model answers through the real HTTP path, and the timing of the answer is controlled by the test.

## When

1. Start the first process with this configuration, wait for it to report readiness, then stop it normally. Without changing the configuration file, start again.
2. While the first process is still running and holds the local deployment guard, start another process with the same data directory.
3. The first process advances a run and brings it to a stop where it waits for the model's answer. At this point change the in-flight run cap in the configuration file on disk from 1 to 4, then send in a second run that needs advancing, and read the readiness diagnostic. Then let the first model answer through.

## Then

- Both startups succeed and report readiness, but each obtains a different node id; identical configuration content does not reuse the previous id.
- The second process is refused by the local deployment guard before it obtains the node lock, exits with a startup failure, publishes no listening address, and adds no node lock file to the data directory.
- The in-flight run cap is read only at process startup: after the configuration file is rewritten, the running process still advances with 1 slot, and the second run does not start before the first yields its slot; the number of runs in flight at the same time in the readiness diagnostic never exceeds 1. The second run continues only after the first completes, and each gets a unique ending.
