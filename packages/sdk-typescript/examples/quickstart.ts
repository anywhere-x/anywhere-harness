/* The quickstart example: a product backend using the SDK across the whole chain.
 *
 * Set ANYWHERE_PRODUCT_ID and ANYWHERE_PRODUCT_KEY (the registered product's PEM private key)
 * and ANYWHERE_MODEL_BASE_URL (an OpenAI Responses endpoint). The engine URL defaults to
 * http://127.0.0.1:8787. Set ANYWHERE_DEVICE_AUTHORIZATION_CONTEXT_ID to also try a local
 * device on a deployment that allows local devices.
 * Run from this package after building the SDK: node examples/quickstart.ts */
import {
  EngineError, AnywhereClient, jwtAuth, observationTimeline, probeProductIdentity, sealValue,
} from "../dist/index.js";
import type { DeviceDefinition, WorkspaceDefinition } from "../dist/index.js";

async function main(): Promise<void> {
  const baseUrl = process.env.ANYWHERE_BASE_URL ?? "http://127.0.0.1:8787";
  const productId = process.env.ANYWHERE_PRODUCT_ID;
  const privateKeyPem = process.env.ANYWHERE_PRODUCT_KEY;
  const modelBaseUrl = process.env.ANYWHERE_MODEL_BASE_URL;
  if (!productId || !privateKeyPem || !modelBaseUrl) {
    throw new Error("Set ANYWHERE_PRODUCT_ID, ANYWHERE_PRODUCT_KEY and ANYWHERE_MODEL_BASE_URL");
  }
  const { identity } = await probeProductIdentity({ baseUrl, productId, privateKeyPem });
  const authorizationContextId = process.env.ANYWHERE_DEVICE_AUTHORIZATION_CONTEXT_ID;
  const client = new AnywhereClient({
    baseUrl,
    auth: jwtAuth(privateKeyPem, productId, {
      productAuthVersion: identity.product_auth_version,
      productKeyVersion: identity.product_key_version,
    }),
    authorizationContextId,
  });

  // 1. Liveness check
  const health = await client.health();
  console.log("engine alive:", health.ok, health.components);

  // 2. Create an idle session with an explicit creation request ID.
  const session = await client.createSessionNext({ request_id: crypto.randomUUID() });
  console.log("session:", session.session_id, session.status);

  // 3. Submit the first message and its complete configuration.
  const modelKey = process.env.MODEL_API_KEY;
  const sealedKey = modelKey
    ? sealValue(modelKey, (await client.transportKey()).public_key_pem)
    : undefined;
  const sent = await client.submitSessionInput({
    session_id: session.session_id,
    request_id: crypto.randomUUID(),
    input: { kind: "message", text: "hello", title: "greeting" },
    config: {
      agent: { model_policy: { model_id: "chat" } },
      models: [{
        id: "chat",
        provider: "openai-responses",
        name: process.env.ANYWHERE_MODEL_NAME ?? "one-run-basic",
        base_url: modelBaseUrl,
        ...(sealedKey ? { api_key: sealedKey } : {}),
      }],
      permission: { preset: "workspace_default" },
    },
  });
  console.log("message:", sent.status);

  // 4. Read the first screen and follow updates through the same observer.
  // The observer acknowledges an update after the loop has consumed its whole state.
  const signal = AbortSignal.timeout(60_000);
  const states = client.subscribeSessionUpdates(session.session_id, { signal });
  let completed = false;
  for await (const state of states) {
    const items = observationTimeline(state);
    const input = items.find(item => item.request_id === sent.request_id &&
      (item.kind === "input" || item.kind === "input.rejected"));
    if (input?.kind === "input.rejected") throw new Error("The engine rejected the accepted input");
    if (input?.run_id === undefined) continue;

    const run = items.find(item => item.kind === "run" && item.run_id === input.run_id);
    if (run?.outcome === undefined) continue;
    if (run.outcome !== "completed") throw new Error(`Run ended with outcome ${run.outcome}`);
    for (const item of items) {
      if (item.kind === "assistant_message" && item.run_id === run.run_id && typeof item.text === "string") {
        console.log(item.text);
      }
    }
    completed = true;
    break;
  }
  if (!completed) throw new Error("Timed out waiting for the accepted input's Run to finish");

  // 5. Direct Device operations carry the workspace and Device definition.
  if (authorizationContextId) {
    const device: DeviceDefinition = { id: "dev-1", type: "local", root: process.cwd() };
    const workspace: WorkspaceDefinition = { id: "workspace-1", path: process.cwd(), device };
    const probe = await client.probeDevice(workspace);
    console.log("device reachable:", probe.reachable, probe.root ?? probe.error);
    const ran = await client.exec(workspace, { command: "printf hello" });
    console.log("command output:", ran.output, "exit code:", ran.exit_code);
    const written = await client.filesWrite(workspace, `${process.cwd()}/quickstart.txt`, new TextEncoder().encode("hi"));
    console.log("bytes written:", written.size);
  }

  // 6. Use a known error code to handle a missing Run.
  try {
    await client.readSessionTimeline(session.session_id, { run_id: "no-such-run" });
  } catch (error) {
    if (error instanceof EngineError && error.code === "RUN_NOT_FOUND") {
      console.log("Requested Run was unavailable:", error.code);
    } else {
      throw error;
    }
  }
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});
