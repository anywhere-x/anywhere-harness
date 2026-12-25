/* The @anywhere-x/engine-sdk main entry: for a product backend. The frontend data layer lives in ./browser (it never touches keys). */
export { EngineError, TransportError, ProtocolError, ERROR_CODES } from "./errors.js";
export type { ErrorCode, ErrorCategory, ErrorRecovery, DispatchStage, ResultCertainty, ResendSafety } from "./errors.js";
export { AnywhereClient, type SessionSearchHit } from "./client.js";
export type { EngineWsDevice } from "./engine-ws-device.js";
export { validateRequestConfig, assertValidRequestConfig, RequestConfigValidationError } from "./request-config.js";
export type { RequestConfigIssue, RequestConfigValidationResult } from "./request-config.js";
export type * from "./generated/request-config-types.js";
export { DeviceClient, connectDevice, DeviceOperationError } from "./device-client.js";
export { connectLocalDevice } from "./device-local.js";
export type { ConnectLocalDeviceOptions, LocalDevice, LocalDeviceFiles, LocalDeviceReady } from "./device-local.js";
export { assertDeviceFactsV11, DeviceContractError, DEVICE_CONTRACT_DIGEST } from "@anywhere-x/device-protocol/v11";
export { DeviceV11Client, connectDeviceV11, deviceV11HttpDispatch, DeviceV11HttpError, DeviceV11TransportError } from "./device-v11-client.js";
export type { DeviceV11Options, DeviceV11HttpOptions, DeviceV11Dispatch, PreparedDeviceV11Request } from "./device-v11-client.js";
export type { AuthAuthContext, AuthAuthorizationEnvelope, DeviceRequestV11, DeviceResponseV11,
              DeviceParamsByOperation, DeviceResultsByOperation, V11Facts } from "@anywhere-x/device-protocol/v11";
export type { Device, DeviceFiles, FileWriteOptions, FileWriteIdentity, TerminalOpenOptions, TerminalInputOptions, TerminalOutputOptions, TerminalStatusResult, TerminalStreamEvent, DeviceFacts } from "@anywhere-x/device-protocol";
export { DeviceProtocolError, FileWriteError } from "@anywhere-x/device-protocol";
export { createRustReverseDevice, createIndependentDevice, type IndependentDeviceOptions } from "./reverse-device.js";
export { IpcError, PrivateRpc } from "./reverse-ipc.js";
export type { RustReverseDeviceOptions } from "./rust-reverse-runtime.js";
export type { OwnerScope, ReverseDeviceOptions, ReverseDeviceConnection, ReverseDeviceBridge } from "./reverse-device.js";
export type { DeviceClientOptions, ConnectDeviceOptions, DeviceExecOptions, DeviceExecResult } from "./device-client.js";
export { prepareProductKeyRotation, ProductKeyRotationError } from "./product-rotation.js";
export type { ProductKeyRotationRequest, ProductKeyRotationResponse, ProductMutationReceipt, RotateProductKeyInput } from "./product-rotation.js";
export { signProductJwt, createProductIdentityProbe, fetchProductIdentity, probeProductIdentity, EngineIdentityError } from "./engine-identity.js";
export type { ProductJwtInput, IdentityProbeInput, FetchProductIdentityInput, ProbeProductIdentityInput,
              EngineTransportDiscovery, ProductIdentity, ProductIdentityProbeResponse, IdentityProtocolCode } from "./engine-identity.js";
export { bearerAuth, noAuth, jwtAuth } from "./http.js";
export type { AuthInjector, ClientOptions } from "./http.js";
export { newRequestId } from "./request-id.js";
export {
  registerProduct,
  rotateProductKey,
  fetchTransportKey,
  signJwt,
  sealValue,
  openValue,
  generateKeyPair,
  JWT_AUDIENCE,
} from "./product-auth.js";
export type { ProductRegistration, ProductJwtOptions } from "./product-auth.js";
export { SseParser, connectProcessLog, AGENT_STREAM_LIMITS } from "./stream.js";
export type { ConnectOptions, ProcessLogOptions, SessionObservationCloseReason, SseConnection } from "./stream.js";
export { SessionObservationClosedError } from "./session-observer.js";
export { emptyLiveDocument, applyLiveOp, TOOL_OUTPUT_TAIL } from "./live.js";
export type { LiveApplyResult } from "./live.js";
export { emptyObservation, applyObservationOpening, applyObservationHistoryPage, applyObservationFrame,
         observationHistoryRequest, observationTimeline, observationPreviews, observationCursor } from "./observation.js";
export type { ObservationState, ObservationSnapshot, ObservationAgent, ObservationSubagent, ObservationSubagentPage, ObservationItem, ObservationOpening, ObservationHistoryPage, ObservationHistoryReset,
              ObservationRunDetail, ObservationUpdate, ObservationPreview, ObservationFrame, ObservationResult, ObservationReject } from "./observation.js";
export * from "./types.js";
export type { McpCallMeta } from "./mcp-context.js";

export { deviceFileUri, parseDeviceFileUri } from "./resource-locator.js";
