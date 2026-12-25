/** A Device reference and an absolute path use the Engine's file URI form. */
export function deviceFileUri(device: string, path: string): string {
  const windows = /^[A-Za-z]:[\\/]/.test(path) || /^\\\\[^\\]+\\[^\\]+/.test(path);
  const absolute = windows ? path.replace(/\\/g, "/") : path;
  if (!/^[A-Za-z0-9._~-]+$/.test(device) || /\x00/.test(path) ||
      (!absolute.startsWith("/") && !/^[A-Za-z]:\//.test(absolute))) {
    throw new TypeError("Expected a Device reference and absolute path");
  }
  const wirePath = (absolute.startsWith("/") ? absolute : `/${absolute}`).split("/")
    .map((part, index) => index === 1 && windows && /^[A-Za-z]:$/.test(part)
      ? part
      : encodeURIComponent(part).replace(/[!'()*]/g, value => `%${value.charCodeAt(0).toString(16).toUpperCase()}`))
    .join("/");
  const uri = `file://${device}${wirePath}`;
  if (uri.length > 4096) throw new TypeError("Device resource URI is too long");
  return uri;
}

/** Decode a Device URI emitted by the Engine. Keep the configured device's exact case. */
export function parseDeviceFileUri(uri: string): { device: string; path: string } | null {
  if (uri.length > 4096) return null;
  const parts = /^file:\/\/([A-Za-z0-9._~-]+)(\/[^?#\\\s]*)$/u.exec(uri);
  if (!parts) return null;
  try {
    const segments = parts[2].split("/").map(decodeURIComponent);
    if (segments.some(segment => /[/\x00]/.test(segment))) return null;
    const absolute = segments.join("/");
    const path = /^\/[A-Za-z]:\//.test(parts[2]) ? absolute.slice(1) : absolute;
    return { device: parts[1], path };
  } catch {
    return null;
  }
}
