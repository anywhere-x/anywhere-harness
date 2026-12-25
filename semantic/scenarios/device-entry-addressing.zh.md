---
id: device-entry-addressing
title: 设备操作入口的寻址与边界：设备定义随请求给、路径按设备根、不碰代理状态
proves: [DO-01, DO-02, DO-03, DO-04, DO-05]
edge: [服务接口：请求里没带空间定义（本地设备尤其容易漏）, 服务接口：请求里带 `type: local` 但部署是云端形态（`server.local_devices` 不是 `allow`）, 服务接口：读 `../../etc/passwd` 或数据根外的绝对路径, 服务接口：产品改了代理工作目录里的文件]
---

# 设备操作入口的寻址与边界：设备定义随请求给、路径按设备根、不碰代理状态

[English](device-entry-addressing.md) | 中文

<a id="given"></a>

## 前提

用一个真实引擎进程加脚本化模型服务复现。产品密钥 `pk-admin` 认定
调用方 `admin`。会话 `s-90` 里主代理 `m` 正在设备 `local` 的工作目录
`proj/` 上干活——那份设备状态在代理自己的流水里，产品侧看不到、也不需要看。

产品手里有两个设备定义，按需随请求给出，引擎不留副本：

- `device-a`：`{id: local, type: local, root: <临时目录>}`——本机设备，根是
  临时目录，只在桌面嵌入形态（部署配置写了 `server.local_devices: allow`）
  才允许出现。
- `device-b`：`{id: dev-9, type: http, base_url: http://…, token: <传输信封>}`
  ——另一台机器上的设备服务，令牌是 `$enc` 密文。

<a id="when"></a>

## 经过

1. `POST /v1/devices/files/list`，请求体带 `device` 定义（`device-a`）与
   `paths`：引擎按这份定义当场建连接、查一次目录，用完即弃。
2. 引擎里没有“设备清单”这个对象，也就没有列设备的入口：原来那条
   `GET /v1/devices` 已经删除。产品要知道有哪些设备，只能问它自己——设备
   定义本来就只在它的请求里（DO-05、RS-01）。
3. 同一个路由换一份 `device` 定义（`device-b`）再发一次：引擎连的就是请求
   里这一台。引擎不缓存设备定义、不留任何跨请求的登记。
4. 请求体里没带 `device` 定义：拒绝 `DEVICE_NOT_FOUND`（DO-01）。
5. 请求里带 `type: local` 而部署是云端形态（`server.local_devices` 不是
   `allow`）：拒绝 `DEVICE_UNSUPPORTED`，不静默降级成 http（DO-01、CF-13）。
6. `POST /v1/devices/files/read` 读 `../../etc/passwd`：相对路径按**设备根**
   解析（设备操作没有会话，不按任何代理的工作目录解析），解析出来的就是
   `/etc/passwd`，照常读——这一侧不设路径边界；绝对路径 `/etc/passwd` 同理
   （DO-04）。读不到时由操作系统返回失败。
7. 产品经 `POST /v1/devices/files/write`（multipart：`meta` 带 `device`、
   `path`、`request_id`，`content` 是字节）改了代理工作目录里的
   `proj/app.py`：不写流水、不写收件箱、不写任何视图表；代理 `m` 的设备
   状态不变，也没有任何提醒发给它。代理下次 `Read` 这个文件，看到的就是新
   内容——与真人直接改文件同一口径（DO-03）。
8. 没带产品密钥调 `/v1/devices/**`：401 `UNAUTHORIZED`；拿设备令牌调它同样
   被拒——设备操作入口属产品面，只认产品密钥（DO-02、SK-09）。

<a id="then"></a>

## 应该看到

- 设备定义随每个请求给，引擎不持有设备清单：没有列表入口，也没有“这个
  部署认识哪几台机器”这回事（DO-01、DO-05、RS-01）。
- 引擎不校验调用方与设备的关系：任何持有有效产品凭证的调用方都能连它声明
  的那台设备——一个部署就是一个信任域，谁的请求谁负责（DO-02）。防线是
  部署侧 `server.local_devices`（缺省 `deny`）与产品凭证的发放范围。
- 设备操作不属于任何代理：不经裁决、不写流水、不提醒（DO-03）。
- 路径解析与设备原语同一条规则：相对路径按设备根算、绝对路径原样用，入口
  不另立一套；这一侧不设访问边界——产品是替人在自己的机器上操作（DO-04、
  DV-16）。
