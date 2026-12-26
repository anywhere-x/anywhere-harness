import { DeviceContractError } from './protocol.js';
import type { FileWriteIdentity } from './device.js';

/** The wire contract defines absent publication evidence as unknown. */
export function fileWriteCertainty(response: { state?:string; result_certainty?: 'not_executed' | 'known' | 'unknown' }) {
  if (['accepted','running','unknown','cancelled'].includes(response.state??'')) return 'unknown';
  return response.result_certainty ?? 'unknown';
}
export class FileWriteError extends DeviceContractError implements FileWriteIdentity {
  readonly retryable = false;
  readonly request_id: string;
  readonly device_id?: string;
  readonly runtime_instance_id?: string;
  constructor(code: string, detail: string, identity: FileWriteIdentity,
    readonly dispatch_stage: 'not_sent' | 'sent',
    readonly result_certainty: 'not_executed' | 'known' | 'unknown') {
    super(code, detail);
    this.name = 'FileWriteError';
    this.request_id = identity.request_id;
    this.device_id = identity.device_id;
    this.runtime_instance_id = identity.runtime_instance_id;
  }
}
