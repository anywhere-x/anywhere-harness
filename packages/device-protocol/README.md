# `@anywhere-x/device-protocol`

TypeScript bindings for the Device protocol: the request and response types generated from the
contract, schema validation, canonical JSON and the client interfaces shared by SDKs. The package
does not execute anything on a Device; it validates what crosses the wire.

## Install

```sh
npm install @anywhere-x/device-protocol
```

Runtime dependencies are `ajv`, `ajv-formats`, `json-canonicalize` and `jsonc-parser`. Most callers
get this package transitively: `@anywhere-x/engine-sdk` depends on it.

## Usage

Import from the root for the generated types and the validators. The protocol version is not typed in
by hand: the package exports the version its contracts are written for, and a request that names
another version is refused as incompatible before anything else is looked at.

```ts
import {
  assertDeviceRequest,
  DEVICE_PROTOCOL_VERSION,
  requestFingerprint,
} from "@anywhere-x/device-protocol";

const request = {
  protocol_version: DEVICE_PROTOCOL_VERSION,
  device_id: "test-device",
  runtime_instance_id: "instance",
  request_id: "r",
  operation: "exec",
  authorization: {
    stage: "device_dispatch",
    transport: "http",
    auth_context: { kind: "direct_device", authorization_context_id: "choice" },
    device_auth: { scheme: "bearer", credential: "TEST_ONLY" },
  },
  admission_clock_id: "clock",
  admission_sample_id: "sample",
  admission_deadline_at: "2030-01-01T00:00:30.000Z",
  params: {
    root: "/tmp/fixture",
    cwd: "/tmp/fixture",
    command: "true",
    timeout_ms: 1000,
    max_output_bytes: 10,
    background_on_budget: true,
    policy: { apply_sandbox: false, outside_sandbox: false },
  },
};

// Throws DeviceContractError with a `code` when the request violates the contract.
assertDeviceRequest(request);

// Stable identity of a request, derived from its protocol-level fields.
const fingerprint = requestFingerprint(request);

// A Device and an Engine pair on two numbers, the protocol version and the local IPC version.
// This is the first; the contracts manifest names both.
console.log(DEVICE_PROTOCOL_VERSION, fingerprint);
```

The JSON Schemas the validators are compiled from ship in `contracts/` and are importable through
`@anywhere-x/device-protocol/contracts/*`.

## Documentation

- [Integration handbook](https://github.com/anywhere-x/anywhere-harness/blob/main/docs/integration/README.md)
- [Device protocol contracts](https://github.com/anywhere-x/anywhere-harness/blob/main/semantic/specs/04-device/contracts)
