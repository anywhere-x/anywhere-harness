---
id: engine-local-runtime
title: EngineHost Local使用受信私有Runtime与真实capability进入统一设备门卫
proves: [CF-13, DV-20, DV-26, DV-28, DV-30, DV-32]
---

[English](engine-local-runtime.md) | 中文

<a id="given"></a>

## 前提

隔离Engine已初始化部署身份并验证产品JWT。生产模式没有legacy开关。受信启动只声明一个私有profile绝对目录及完整scope，设备请求只声明数据根；发布的profile provider来自npm平台包`@anywhere-x/device-<os>-<cpu>`。

<a id="when"></a>

## 经过

1. 未配置受信Runtime、配置provider不可用，以及正常配置私有profile分别启动；尝试Local文件操作。
2. 经Local完整请求执行文件写入与读取，重发同一写请求，尝试访问scope以外的文件，再撤销Local capability重发。
3. 关闭Engine拥有的Runtime并用同一profile重启；替换借入Runtime实例，重新取得同一设备定义的adapter。
4. 用借入binding启动一个隔离后台job，关闭一个借用adapter与Engine，再从仍有效的Runtime观察job，最后显式停止它。
5. 关闭Local部署开关后尝试调用；开启后禁止IP网络连接并执行本机命令与STDIO MCP消息。

<a id="then"></a>

## 应该看到

- 缺受信binding时Local明确unsupported；provider不可用且有启动配置时清晰ConfigError，无Native或checkout fallback。
- 真实Local经过DeviceDispatcher、设备scope与不可序列化capability；设备不创建profile目录、身份文件、锁文件或数据库，不保存请求历史。重复送达可能再次执行，越界和撤销后的操作均拒绝。
- 稳定设备身份保留，重启实例身份改变；缓存区分Runtime实例与真实capability，不能靠相同设备定义或host_binding_id借用旧adapter。
- Engine只关闭自己构建的owner，借入binding不销毁。关闭借用观察adapter或Engine不终止共享Runtime的job，显式终止才结束。
- Engine是原生二进制，自身不声明任何解释器或Node扩展：本机终端是设备执行端的能力（POSIX PTY或Windows伪控制台），与其他本机操作一样经Device使用，不经由Engine声明的任何扩展。
- Local只表示Engine所在主机，不作为远端部署访问桌面设备的别名；不含真实用户数据、进程或凭证。
- Local开关关闭时即使存在受信Runtime也拒绝；开启后命令和MCP只经本机统一门卫，不发起IP网络连接，不依赖产品监听器。

<a id="glossary"></a>

## 术语表

- 私有profile：宿主配置中对Runtime控制对象的引用，不是设备主动写入文件的空间。
- 借入binding：外部host拥有生命周期、Engine仅消费的dispatcher与capability控制对象。
