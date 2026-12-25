// Diagnostics may cross the detached host boundary or reach stderr, but never
// include raw credentials or unredacted private connection material.
export class ConfigError extends Error {}

export class DeviceDiagnosticError extends Error {
  constructor(code, message) {
    super(message);
    this.name = 'DeviceDiagnosticError';
    this.code = code;
  }
}

export class PlaintextConfirmationRequired extends ConfigError {
  constructor(host) {
    super('Remote WS is unencrypted. Use HTTPS/WSS, confirm interactively or pass --allow-insecure-ws.');
    this.host = host;
  }
}

const CODE = /^[A-Z][A-Z0-9_]{1,63}$/;
const MAX_MESSAGE = 2000;

function safeCode(error, fallback) {
  const code = error?.code;
  return typeof code === 'string' && CODE.test(code) ? code : fallback;
}

/**
 * Keep useful operational errors while removing values that can be credentials.
 * Error messages are diagnostic input, not a trusted response payload.
 */
function redact(message) {
  return String(message || 'Unknown device error')
    .replace(/\bBearer\s+[^\s,;]+/gi, 'Bearer [redacted]')
    .replace(/\b(?:eyJ[A-Za-z0-9_-]{8,}\.?[A-Za-z0-9_-]*\.?[A-Za-z0-9_-]*)\b/g, '[redacted]')
    .replace(/([?&](?:token|secret|credential|authorization|password|key)=)[^&\s]+/gi, '$1[redacted]')
    .replace(/\b(token|secret|credential|authorization|password|private[_ -]?key)\s*[:=]\s*[^\s,;]+/gi, (_, name) => `${name}=[redacted]`)
    .slice(0, MAX_MESSAGE);
}

export function diagnostic(error, fallback = 'DEVICE_UNAVAILABLE') {
  if (error instanceof DeviceDiagnosticError) {
    return { code: safeCode(error, fallback), message: redact(error.message) };
  }
  if (error instanceof ConfigError) {
    return { code: 'CONFIG_INVALID', message: redact(error.message) };
  }
  return {
    code: safeCode(error, fallback),
    message: redact(error?.message || error),
  };
}

export function diagnosticError(value, fallback = 'DEVICE_UNAVAILABLE') {
  const item = value && typeof value === 'object' ? value : {};
  const detail = diagnostic(
    { code: typeof item.code === 'string' ? item.code : fallback, message: item.message },
    fallback,
  );
  return new DeviceDiagnosticError(detail.code, detail.message);
}

export function formatDiagnostic(error) {
  const detail = diagnostic(error);
  return `anywhere-device failed [${detail.code}]: ${detail.message}\n`;
}
