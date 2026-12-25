import { createHash } from 'node:crypto';
import { FileWriteError, type FileWriteIdentity } from '@anywhere-x/device-protocol';

export function matchesFileWriteContent(receipt: { size: number; content_hash: string }, bytes: Uint8Array): boolean {
  return receipt.size === bytes.byteLength && receipt.content_hash === createHash('sha256').update(bytes).digest('hex');
}

export function unconfirmedFileWrite(identity: FileWriteIdentity): FileWriteError {
  return new FileWriteError('RESULT_UNKNOWN', 'File publication is unconfirmed. Check the Device before another write.',
    identity, 'sent', 'unknown');
}
