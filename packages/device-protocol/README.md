# `@anywhere-x/device-protocol`

TypeScript bindings for the Device v11 protocol: the request and response types generated from the
contract, schema validation, canonical JSON and the client interfaces shared by SDKs. The package
does not execute anything on a Device; it validates what crosses the wire.

## Install

```sh
npm install @anywhere-x/device-protocol
```

Runtime dependencies are `ajv`, `ajv-formats`, `json-canonicalize` and `jsonc-parser`. Most callers
get this package transitively: `@anywhere-x/engine-sdk` depends on it.

## Usage

Import from the root for the generated types and the validators, or from `/v11` for the same surface
under the versioned entry:

```ts
import {
  assertDeviceRequestV11,
  DEVICE_CONTRACT_DIGEST,
  requestFingerprint,
} from "@anywhere-x/device-protocol/v11";

const request = {
  protocol_version: 11,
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
assertDeviceRequestV11(request);

// Stable identity of a request, derived from its protocol-level fields.
const fingerprint = requestFingerprint(request);

// A Device reports its own contract digest; a value that differs from
// DEVICE_CONTRACT_DIGEST means the two sides do not speak the same contract.
console.log(DEVICE_CONTRACT_DIGEST, fingerprint);
```

The JSON Schemas the validators are compiled from ship in `contracts/` and are importable through
`@anywhere-x/device-protocol/contracts/*`.

## Documentation

- [Integration handbook](https://github.com/anywhere-x/anywhere-harness/blob/main/docs/integration/README.md)
- [Device protocol contracts](https://github.com/anywhere-x/anywhere-harness/blob/main/semantic/specs/04-device/contracts)
