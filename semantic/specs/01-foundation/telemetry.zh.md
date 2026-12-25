# 遥测与诊断边界

[English](telemetry.md) | 中文

- **TM-01** 已废除。
- **TM-02** 已废除。
- **TM-03** 已废除。
- **TM-04** 已废除。
- **TM-05** 已废除。

此前的遥测导出与诊断平台已随 `packages/diagnostic-platform` 一并移除；
Engine 不提供遥测导出，配置中出现 `server.telemetry` 段按未知字段拒绝。

<a id="glossary"></a>

## 术语表

- **遥测**：运行期指标采集与导出；本引擎不提供，配置中出现 `server.telemetry` 按未知字段拒绝。
- **诊断平台**：独立的报告接收服务，已移除，与本仓库无关。
