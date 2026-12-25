# Anywhere Harness Java 后端接入

Java 服务直接访问已有 Anywhere Harness 服务，不依赖 Node、桌面应用或内嵌引擎。只想使用自己的 HTTP 客户端时，参照 [HTTP API 直连手册](http-api.md)，无需安装本包。

## 1. Maven 依赖

使用 JDK 17 或以上版本。构件由接入负责人通过 Maven 私服或离线包交付，不从公共仓库猜测地址。交付包若附带 Java 构件，进入 `assets/java/`（包含 JAR 和配套 POM）后用下方命令安装。构件本身不内嵌第三方依赖，Maven 仍需能从已配置的软件源或缓存解析 Jackson；如果没有构件，直接使用 [HTTP API](http-api.md)，无需引擎工程。

```sh
mvn install:install-file -Dfile=anywhere-harness-sdk-0.1.0.jar -DpomFile=pom.xml
```

```xml
<dependency>
  <groupId>com.anywhere.code</groupId>
  <artifactId>anywhere-harness-sdk</artifactId>
  <version>0.1.0</version>
</dependency>
```

## 2. 建立连接与提交

产品从可信配置读取服务地址、产品编号及 PKCS#8 PEM 签名私钥。`connect` 为指定产品探测当前身份并核对双版本；每次业务请求由客户端签名。一个实例只用于这条已验证连接。除回环测试外使用 HTTPS；不允许自动跳转到其他地址。普通用户不能直接指定这些参数。

下面的方法分别用于建立连接、创建会话和首次输入。将各个请求编号在调用前持久化，创建成功后，先把返回的引擎 `session_id`、`main_agent_id` 和原连接绑定到产品目录，再允许提交。模型参数来自后端已授权的目录，示例选择支持 `openai-responses` 的模型。

```java
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.anywhere.code.harness.AnywhereClient;
import java.net.URI;

class ProductSessions {
    static AnywhereClient connect(URI base, String productId, String privateKeyPem) throws Exception {
        return AnywhereClient.connect(base, productId, privateKeyPem);
    }

    static ObjectNode create(AnywhereClient client, String createId) throws Exception {
        return client.createSession(createId);
    }

    static ObjectNode submit(AnywhereClient client, String sessionId, String inputId, String text,
                             String modelId, String modelName, String modelUrl, String apiKey) throws Exception {
        var request = JsonNodeFactory.instance.objectNode()
                .put("session_id", sessionId).put("request_id", inputId);
        request.putObject("input").put("kind", "message").put("text", text);
        var config = request.putObject("config");
        var agent = config.putObject("agent");
        agent.putObject("model_policy").put("model_id", modelId);
        agent.putArray("tools");
        var model = config.putArray("models").addObject().put("id", modelId)
                .put("provider", "openai-responses").put("name", modelName).put("base_url", modelUrl);
        model.set("api_key", client.sealValue(apiKey));
        config.putObject("permission").put("preset", "readonly");
        return client.submitSessionInput(request);
    }
}
```

Java 接口要求显式 `request_id`。`accepted` 不是执行完成；提交结果不确定时，用 `client.readSessionInput(sessionId, inputId)` 查证，不由 HTTP 拦截器自动重试。续发、压缩、图片、工具和 `config_patch` 按[执行配置](request-config.md)构造同形 JSON。不要把终端用户提供的任意 JSON 当作已授权配置。

## 3. 读取和消费单条 SSE 连接

`readSessionTimeline` 读首屏。下例把首屏及每个事件交给业务回调；回调必须先完成应用或下游写入再返回。`streamSessionUpdates` 是一次连接，不在后台重试。`next()` 阻塞等帧，放在可取消的工作线程上，不能阻塞事件循环。在产品撤权、用户离开或下游断开时，从持有连接的外层调用 `close()` 取消阻塞读取。

```java
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.anywhere.code.harness.AnywhereClient;
import com.anywhere.code.harness.SessionStream;
import java.util.function.Consumer;

class ProductObservation {
    static void observeOnce(AnywhereClient client, String sessionId, String agentId,
                            Consumer<ObjectNode> applyOpening,
                            Consumer<SessionStream.Frame> applyFrame,
                            Consumer<String> saveCursor) throws Exception {
        var page = client.readSessionTimeline(sessionId, agentId, 20, 1);
        applyOpening.accept(page);
        String cursor = page.get("observation_cursor").asText();
        saveCursor.accept(cursor);
        try (var stream = client.streamSessionUpdates(sessionId, agentId, cursor)) {
            for (var frame = stream.next(); frame != null; frame = stream.next()) {
                applyFrame.accept(frame);
                stream.acknowledge(frame);
                if (frame.event().equals("update")) saveCursor.accept(stream.cursor());
                if (frame.event().equals("reset")) saveCursor.accept(null); // 删除旧位置
            }
        }
    }
}
```

`frame.event()` 是事件名，`frame.data()` 是 JSON 对象，只有 `update` 的 `frame.id()` 是新游标。`saveCursor` 要按连接、会话、代理和授权范围隔离。仅保存游标而没有匹配的状态不能恢复，需重读首屏。传输中断可用已应用的游标重新调用 `streamSessionUpdates`，`reset` 重读首屏，`closed` 按 `reason` 处理，撤权不得重连。页面若用浏览器 SDK，Java 后端只转发它请求的那一页或那一条流，**不要再运行上例的独立观察循环**。

## 4. Java 方法与 HTTP 接口对照

除身份探测和传输公钥为 GET，表内操作都为 POST。响应沿用引擎的 `snake_case` JSON，不将回执、配置或帧正文直接写入日志。

| `AnywhereClient` 方法 | 引擎路径 / 用途 |
|---|---|
| `connect`、`identity()`、`sealValue` | `/v1/product-identity`、读取已核验的身份副本、`/v1/transport-key` |
| `createSession(String)` / `createSession(ObjectNode)` | `/sessions/create`；对象形式可带初始背景与元数据 |
| `submitSessionInput`、`readSessionInput`、`withdrawSessionInput` | `/sessions/inputs/submit`、`/sessions/inputs/read`、`/sessions/inputs/withdraw` |
| `readSessionStatuses`、`searchSessions` | `/sessions/status/read`、`/sessions/search`；只传当前用户有权访问的会话编号 |
| `readSessionTimeline`、`readHistory`、`readRun` | `/sessions/timeline/read` 三种读取方式；主代理可传 `null` 省略 `agent_id` |
| `streamSessionUpdates` | `/sessions/updates/subscribe`；返回可关闭的 `SessionStream` |
| `readSessionSubagents`、`stopSubagent` | `/sessions/subagents/read`、`/v1/sessions/subagents/stop` |
| `stopSessionRun`、`respondToSessionBlock`、`readHookDiagnostics` | `/sessions/stop`、`/sessions/blocks/respond`、`/sessions/hooks/diagnostics/read` |
| `forkSession`、`rewindSession` | `/sessions/fork`、`/sessions/rewind`；传对应检查点和请求编号 |
| `archiveSession`、`restoreSession`、`deleteSession` | `/sessions/archive`、`/sessions/restore`、`/sessions/delete`；不是个人隐藏或退出共享 |

## 5. 错误处理

- `EngineException` 是 `IOException` 子类，先捕获它，按 `status()`、`code()` 识别明示拒绝。非结构化网关错误可为 `HTTP_ERROR`，不能据此认定写请求未执行。
- `java.net.ProtocolException` 表示响应形状、目标或回执不符。其他 `IOException` 可能是网络断开。写入无法确定结果时只读查证，参照[恢复规则](errors-and-reliability.md)。
- `GeneralSecurityException` 检查签名密钥与传输公钥配置；不要回退到明文。处理 `InterruptedException` 时继续向上传播或恢复中断标记，关闭流并释放请求资源。

## 术语表

| 术语 | 含义 |
|---|---|
| `ObjectNode` | Jackson 的 JSON 对象，字段沿用引擎的 HTTP 契约 |
| `SessionStream` | 一次观察连接，消费方负责确认进度、关闭与恢复 |
