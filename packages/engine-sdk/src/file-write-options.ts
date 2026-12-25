import { DeviceContractError, validateDeviceDefinition } from '@anywhere-x/device-protocol/v11';

/** Reject obsolete or misspelled options before they could turn into an overwrite. */
export function assertFileWriteOptions(options: unknown, allowSignal = false): void {
  if (options === undefined) return;
  const fields = allowSignal ? ['createNew', 'requestId', 'root', 'signal'] : ['createNew', 'requestId', 'root'];
  if (!options || typeof options !== 'object' || ![Object.prototype, null].includes(Object.getPrototypeOf(options))
    || Reflect.ownKeys(options).some(key => {
      const field = Object.getOwnPropertyDescriptor(options, key);
      return typeof key !== 'string' || !fields.includes(key) || !field?.enumerable || !Object.hasOwn(field, 'value');
    })) {
    throw new DeviceContractError('INVALID_ARGUMENT', 'Invalid file write options');
  }
  const { createNew, requestId, root } = options as Record<string, unknown>;
  if ((createNew !== undefined && typeof createNew !== 'boolean')
    || (requestId !== undefined && !validateDeviceDefinition('id', requestId))
    || (root !== undefined && !validateDeviceDefinition('absolute_path', root))) {
    throw new DeviceContractError('INVALID_ARGUMENT', 'Invalid file write options');
  }
}
