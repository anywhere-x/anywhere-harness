import { assertDeviceFactsV11, DeviceContractError, type V11Facts } from "@anywhere-x/device-protocol/v11";
import { FileWriteError, type DeviceExecOptions, type DeviceExecResult, type FileWriteOptions } from "@anywhere-x/device-protocol";
import type { AnywhereClient } from "./client.js";
import { DeviceMutationNotSentError, EngineError, ProtocolError, TransportError, unconfirmedDeviceMutation, type ErrorCode } from "./errors.js";
import { assertFileWriteOptions } from "./file-write-options.js";
import { unconfirmedFileWrite } from "./file-write-receipt.js";
import { newRequestId } from "./request-id.js";
import type { FileEntry, FileStat, FilesWriteResponse, WorkspaceDefinition } from "./types.js";

type ExecOptions = Pick<DeviceExecOptions, "cwd" | "timeoutMs" | "apply_sandbox" | "sandbox_paths" | "outside_sandbox">;

/** The public Device operations available through an Engine-hosted WebSocket device. */
export interface EngineWsDevice {
  capabilities(): Promise<V11Facts>;
  readonly files: {
    list(path: string): Promise<{ entries: FileEntry[] }>;
    stat(path: string, options?: { withHash?: boolean }): Promise<Pick<FileStat, keyof FileStat>>;
    read(path: string, options?: { offset?: number; length?: number }): Promise<{ bytes: Uint8Array; size: number }>;
    write(path: string, bytes: Uint8Array, options?: FileWriteOptions): Promise<Pick<FilesWriteResponse, keyof FilesWriteResponse>>;
    mkdir(path: string): Promise<{ status: string }>;
    delete(path: string): Promise<{ deleted: boolean }>;
    move(from: string, to: string, options?: { overwrite?: boolean }): Promise<{ status: string }>;
  };
  exec(command: string, options?: ExecOptions): Promise<DeviceExecResult>;
}

const MAX_READ_BYTES = 16 * 1024 * 1024;
const MAX_WRITE_BYTES = 50 * 1024 * 1024;

// Batch items and unreachable probe results carry a producer code but have no
// HTTP error status. The statuses mirror the engine catalog column
// (semantic/specs/05-sdk/errors.md): 404 stays reserved for "no such route"
// and 503 for the availability codes, everything else here answers 400.
const DEVICE_ERROR_STATUS: Record<string, number> = {
  AUTHORIZATION_REVOKED: 403,
  FORBIDDEN: 403,
  PERMISSION_DENIED: 403,
  DEVICE_NOT_FOUND: 400,
  PATH_NOT_FOUND: 400,
  NOT_FOUND: 404,
  PATH_EXISTS: 400,
  FILE_CONFLICT: 400,
  CREDENTIAL_INVALID: 502,
  CREDENTIAL_ROTATED: 502,
  DEVICE_UNREACHABLE: 400,
  DEVICE_UNAVAILABLE: 503,
  NOT_A_DIRECTORY: 400,
  NOT_A_FILE: 400,
  INVALID_ARGUMENT: 400,
  DEVICE_UNSUPPORTED: 400,
};

function failDeviceOperation(code: unknown): never {
  if (typeof code !== "string" || !/^[A-Z][A-Z0-9_]{0,79}$/.test(code)) {
    throw new ProtocolError("Engine device response is missing its operation error code");
  }
  const status = Object.hasOwn(DEVICE_ERROR_STATUS, code) ? DEVICE_ERROR_STATUS[code] : 502;
  // Probe and per-path list/stat have no side effects and can be safely requested again after a disconnect.
  const retryable = code === "DEVICE_UNREACHABLE" || code === "DEVICE_UNAVAILABLE";
  throw new EngineError(code as ErrorCode, code, status, { retryable });
}

function singleResult<T extends { path: string; ok: boolean; error?: string }>(results: T[] | undefined, path: string): T {
  const result = results?.[0];
  if (!Array.isArray(results) || results.length !== 1 || result?.path !== path || typeof result?.ok !== "boolean") {
    throw new ProtocolError("Engine file response does not match the requested path");
  }
  if (!result.ok) failDeviceOperation(result.error);
  return result;
}

class EngineWsDeviceTransportError extends TransportError {
  readonly code = "ENGINE_UNAVAILABLE";
  readonly status = 502;

  constructor(error: TransportError) {
    super("The source Engine device operation did not return a result", undefined, error.resendSafety);
  }
}

export function bindEngineWsDevice(
  client: AnywhereClient,
  workspace: WorkspaceDefinition,
  assertCurrent?: () => void | Promise<void>,
): EngineWsDevice {
  const target = structuredClone(workspace);
  if (target?.device?.type !== "ws") throw new ProtocolError("wsDevice requires a WebSocket workspace");

  async function perform<T>(operation: () => Promise<T>): Promise<T> {
    await assertCurrent?.();
    try {
      return await operation();
    } catch (error) {
      if (error instanceof TransportError) throw new EngineWsDeviceTransportError(error);
      if (error instanceof ProtocolError) throw new ProtocolError("Invalid response from the source Engine device API");
      throw error;
    } finally {
      await assertCurrent?.();
    }
  }

  async function performMutation<T>(operation: () => Promise<T>): Promise<T> {
    try {
      await assertCurrent?.();
    } catch (error) {
      const failure = error as { code?: unknown; status?: unknown } | null | undefined;
      const code = typeof failure?.code === "string" && /^[A-Z][A-Z0-9_]{0,79}$/.test(failure.code)
        ? failure.code as ErrorCode : "FORBIDDEN";
      const status = typeof failure?.status === "number" && Number.isInteger(failure.status) && failure.status >= 400 && failure.status <= 599
        ? failure.status : 403;
      throw new DeviceMutationNotSentError(code, "Current Device authorization could not be confirmed before dispatch", status);
    }

    const outcome = await operation().then(
      value => ({ value }),
      (error: unknown) => {
        if (error instanceof DeviceMutationNotSentError) throw error;
        return { error };
      },
    );
    // A producer's not_sent can describe its Device dispatch after our HTTP POST.
    // This second check governs whether we may still release that HTTP outcome.
    try { await assertCurrent?.(); }
    catch { throw unconfirmedDeviceMutation(); }
    if ("error" in outcome) throw outcome.error;
    return outcome.value;
  }

  async function capabilities(): Promise<V11Facts> {
    const response = await perform(() => client.probeDevice(target, { capabilitiesOnly: true }));
    if (response?.reachable === false) failDeviceOperation(response.error);
    if (response?.reachable !== true) throw new ProtocolError("Engine device probe is missing a reachability result");
    const facts: unknown = response.capabilities;
    assertDeviceFactsV11(facts);
    if (response.protocol_version !== facts.protocol_version) {
      throw new DeviceContractError("DEVICE_PROTOCOL_INCOMPATIBLE", "The Device probe returned an incompatible protocol version");
    }
    return facts;
  }

  return {
    capabilities,
    files: {
      async list(path) {
        const response = await perform(() => client.filesList(target, [path]));
        const { entries } = singleResult(response?.results, path);
        if (!Array.isArray(entries)) throw new ProtocolError("Engine file list is missing entries");
        return { entries };
      },
      async stat(path, options) {
        const response = await perform(() => client.filesStat(target, [path], options?.withHash));
        const { stat } = singleResult(response?.results, path);
        if (typeof stat?.exists !== "boolean" || typeof stat.resolved_path !== "string" || !stat.resolved_path) {
          throw new ProtocolError("Engine file stat is missing path facts");
        }
        return { ...stat };
      },
      async read(path, options) {
        const offset = options?.offset ?? 0;
        const length = Math.min(options?.length ?? MAX_READ_BYTES, MAX_READ_BYTES);
        const { bytes, fileSize } = await perform(() => client.filesRead(target, path, offset, length));
        if (bytes.length > Math.min(length, Math.max(0, fileSize - offset))) {
          throw new ProtocolError("Engine file read returned an inconsistent byte range");
        }
        return { bytes, size: fileSize };
      },
      async write(path, bytes, options) {
        assertFileWriteOptions(options);
        if (bytes.byteLength > MAX_WRITE_BYTES) {
          throw new EngineError("PAYLOAD_TOO_LARGE", "The source Engine accepts at most 50 MiB per file write", 413);
        }
        const captured = { ...options, requestId: options?.requestId ?? newRequestId() };
        const payload = Uint8Array.from(bytes);
        if (captured.createNew === true && (await capabilities()).file_create_new !== true) {
          throw new EngineError("DEVICE_UNSUPPORTED", "Atomic exclusive file creation is unavailable", 400,
            { dispatch_stage: "not_sent", result_certainty: "not_executed" });
        }
        await assertCurrent?.();
        let sent = false;
        try {
          const receipt = await client.filesWrite(target, path, payload, captured);
          sent = true;
          return receipt;
        } catch (error) {
          sent = (error instanceof FileWriteError || error instanceof EngineError) && error.dispatch_stage === "sent";
          throw error;
        } finally {
          try { await assertCurrent?.(); }
          catch (error) {
            if (sent) throw unconfirmedFileWrite({ request_id: captured.requestId });
            throw error;
          }
        }
      },
      mkdir: path => performMutation(() => client.filesMkdir(target, path)),
      delete: path => performMutation(() => client.filesDelete(target, path)),
      move(from, to, options) {
        const overwrite = options?.overwrite;
        return performMutation(() => client.filesMove(target, from, to, { overwrite }));
      },
    },
    exec(command, { cwd, timeoutMs, apply_sandbox, sandbox_paths, outside_sandbox } = {}) {
      return performMutation(() => client.exec(target,
        { command, cwd, timeout_ms: timeoutMs, apply_sandbox, sandbox_paths, outside_sandbox }));
    },
  };
}
