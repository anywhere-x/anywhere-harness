# Anywhere Harness Java SDK

Java 17+ 后端连接已部署的 Anywhere Harness 服务。使用 JDK HTTP 客户端、JCA 和 Jackson，不启动本机引擎、不打包原生程序、不访问产品或引擎数据库。

- [Java 接入与方法对照](../../.agents/skills/product-integration/references/java-sdk.md)
- [不使用 SDK：HTTP API、认证与 SSE](../../.agents/skills/product-integration/references/http-api.md)
- [产品会话目录与授权](../../.agents/skills/product-integration/references/session-flow.md#产品如何管理会话目录)

## 构建与测试

从本目录用 JDK 17 和 Maven 3.9 构建。`mvn clean verify` 运行单元测试并生成主 JAR 和源码 JAR；`mvn install` 另外安装到本地 Maven 仓库。坐标为 `com.anywhere.code:anywhere-harness-sdk:0.1.0`。私服发布由受信构建环境配置目标仓库和凭据，项目不保存认证信息。

## 独立联调

`RemoteEngineIT` 会注册测试产品、创建和修改测试会话。只使用可丢弃的隔离夹具，不指向任何用户或生产实例。测试不启动引擎，需单独提供：

1. 独立数据根的回环测试引擎，允许本地产品注册，配置传输私钥与主密钥环。`HARNESS_JAVA_TEST_ENGINE` 设为其 `http://127.0.0.1:端口` 地址。
2. 仓内 `node ../mock-model/src/server.mjs` 启动的独立模拟模型，`HARNESS_JAVA_TEST_MODEL` 设为其输出的回环地址（含 `/v1`）。模拟模型只用于测试，业务运行不需要 Node。
3. `mvn -Dtest=RemoteEngineIT test` 验证产品认证、创建重试、密钥封装、首发和续发、读取与 SSE 续接、搜索、分叉、回退、归档和恢复。结束后由夹具所有者停止服务并回收临时数据。

## 术语表

| 术语 | 含义 |
|---|---|
| 远程客户端 | 通过服务地址连接已有引擎，不负责其生命周期 |
| 夹具 | 仅供测试的隔离服务、凭据和数据 |
