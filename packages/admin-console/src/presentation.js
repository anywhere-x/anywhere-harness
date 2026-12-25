const date = new Intl.DateTimeFormat('zh-CN', {
  year: 'numeric', month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit', hourCycle: 'h23',
});

export function formatDate(milliseconds) {
  return Number.isFinite(milliseconds) ? date.format(milliseconds) : '—';
}

export async function copyText(text, existingField) {
  if (navigator.clipboard?.writeText) {
    try {
      await navigator.clipboard.writeText(text);
      return true;
    } catch {
      // A selected text field remains available when clipboard permission is denied.
    }
  }
  if (existingField && (!existingField.isConnected || existingField.value !== text)) return false;
  const field = existingField ?? document.createElement('textarea');
  if (!existingField) {
    field.value = text;
    field.readOnly = true;
    field.className = 'clipboard-field';
    document.body.append(field);
  }
  field.select();
  try {
    return document.execCommand('copy');
  } catch {
    return false;
  } finally {
    if (!existingField) field.remove();
  }
}
