---
id: device-entry-probe
title: 探活：连不上是如实的结果，不是拒绝
proves: [DO-05, RS-02]
edge: [服务接口：探活一台关机的设备]
---

# 探活：连不上是如实的结果，不是拒绝

[English](device-entry-probe.md) | 中文

<a id="given"></a>

## 前提

用一个真实引擎进程加脚本化模型服务复现。产品手里有两个设备定义，
按需随请求给出：`{id: local, type: local, root: <临时目录>}`（本机设备）与
`{id: down-1, type: http, base_url: …, token: <传输信封>}`（传输替身模拟
连接失败——那台机器已经关机）。引擎侧没有设备清单，也没有缓存下来的设备
状态。

<a id="when"></a>

## 经过

1. `POST /v1/devices/probe`，请求体带 `local` 的 `device` 定义：当场查一次
   能力，交回 `reachable: true`、`latency_ms`、`protocol_version`、
   `capabilities`、`system_info` 与 `root`（设备根绝对路径，产品的文件选择器
   从这里开始）。
2. 同一个路由换成 `down-1` 的 `device` 定义：交回 `reachable: false` 加
   `error`（设备侧错误码）与 `detail`——HTTP 200，不是 503、也不是拒绝。
3. `device` 定义缺 `id`，或 `type` 不认识：拒绝 `DEVICE_NOT_FOUND`。引擎没有
   "部署里认得哪些设备"可以对照，判断只在这份请求带来的定义上做。
4. 连续探活两次：两次都真连设备——引擎不缓存探活结果，也不为此起后台轮询
   （RS-02）。
5. 对只授权读取能力的设备发起仅能力探测，再对同一设备发起完整探活。另一次请求把仅能力选项写成字符串。

<a id="then"></a>

## 应该看到

- 探活是"问一句、答一句"：可达性是当场的事实，不是引擎记住的状态
  （DO-05、RS-02）。
- 关机的设备交回 `reachable: false` 与错误码：产品据此在界面上标灰，不需要
  区分"设备坏了"和"引擎坏了"（DO-05）。
- 引擎没有设备清单可列（`GET /v1/devices` 已删除）：产品的设备列表就是它
  自己那一份声明，关机的设备也在里面（DO-05、RS-01）。
- 只读能力时成功交回设备声明的目录，省略系统信息，也不触发系统信息授权检查。完整探活保留系统信息操作的授权结果，非布尔选项按 `INVALID_ARGUMENT` 拒绝（DO-05）。
