import { DEVICE_CONTRACT_DIGEST, requestFingerprint, DeviceContractError,
         type DeviceRequestV11, type V11Facts, type AuthDirectDeviceContext } from "@anywhere-x/device-protocol/v11";
import { DeviceV11Client } from "../dist/device-v11-client.js";

export function context(): AuthDirectDeviceContext {
  return { kind: "direct_device", authorization_context_id: "fixture-explicit-choice" };
}
export function facts(probe: DeviceRequestV11): V11Facts {
  return {
    protocol_version: 11, contract_digest: DEVICE_CONTRACT_DIGEST, device_id: "fixture-device",
    runtime_instance_id: "fixture-instance", runtime_version: "fixture-runtime",
    os: "linux", arch: "fixture-arch", shell: "/bin/sh", directories: { home: "/fixture" },
    directory_status: { home: "available", tmp: "missing", desktop: "unsupported", downloads: "unsupported",
      documents: "missing", pictures: "unknown", music: "error", movies: "unsupported" },
    sandbox: "none", sandbox_reason: "fixture",
    scan_no_follow_symlinks: true, request_dedupe: false, file_create_new: true,
    admission_clock: { domain: "device_runtime_monotonic", clock_id: "fixture-clock", sample_id: "fixture-sample",
      runtime_instance_id: "fixture-instance", probe_request_id: probe.request_id,
      device_sent_at: "2030-01-01T00:00:00.000Z", sample_expires_at: "2030-01-01T00:05:30.000Z",
      precision_ms: 1, max_rate_error_ppm: 1000, default_admission_horizon_ms: 30000, max_admission_horizon_ms: 300000 },
  };
}
export function reply(request: DeviceRequestV11) {
  return { device_id: "fixture-device", runtime_instance_id: "fixture-instance", request_id: request.request_id,
    operation: request.operation, request_fingerprint: requestFingerprint(request), state: "completed", result_certainty: "known",
    result: request.operation === "capabilities" ? facts(request) : { ok: true } };
}
export function fixture(transform?: (request: DeviceRequestV11, response: ReturnType<typeof reply>) => unknown) {
  let time = 0;
  const sent: DeviceRequestV11[] = [];
  const auth = context();
  const client = new DeviceV11Client({ stableDeviceId: "fixture-device", credential: "fixture-device-token",
    authorizationContext: auth, monotonic: () => time,
    dispatch: async request => { sent.push(request); const value = reply(request); return transform ? transform(request, value) : value; },
  });
  return { client, sent, auth, advance: (value: number) => { time += value; } };
}
export const params = () => ({ root: "/fixture", file_mutation: { action: "move" as const, from: "source", to: "target", overwrite: false } });
export function hasCode(code: string) { return (error: unknown) => error instanceof DeviceContractError && error.code === code; }
