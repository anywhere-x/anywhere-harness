const storageKey = 'anywhere.admin.pending-operation';
const id = /^[A-Za-z0-9_.:@-]{1,128}$/;
const version = /^[1-9][0-9]*$/;

// Store only the operation's public arguments in this tab. A new page can check
// its receipt even if the browser left before the original response arrived.
function operationBody(operation, body) {
  if (!body || typeof body.request_id !== 'string' || !id.test(body.request_id)) return null;
  const { request_id, name, product_id, status } = body;
  if (operation === 'products/create') {
    return typeof name === 'string' && name.trim() && name.length <= 200 ? { request_id, name } : null;
  }
  if (operation !== 'products/set-status' && operation !== 'products/recover-key') return null;
  if (typeof product_id !== 'string' || !id.test(product_id)) return null;
  const result = { request_id, product_id };
  for (const field of ['expected_product_auth_version', 'expected_product_key_version', 'expected_product_revision']) {
    if (typeof body[field] !== 'string' || !version.test(body[field])) return null;
    result[field] = body[field];
  }
  if (operation === 'products/set-status') {
    if (status !== 'enabled' && status !== 'disabled') return null;
    result.status = status;
  }
  return result;
}

export function loadPending(adminId) {
  try {
    const value = JSON.parse(sessionStorage.getItem(storageKey));
    if (!value || value.adminId !== adminId) return null;
    const body = operationBody(value.operation, value.body);
    return body ? { operation: value.operation, body } : null;
  } catch {
    return null;
  }
}

export function logoutPending() {
  try {
    return sessionStorage.getItem('anywhere.admin.logout-pending') === '1';
  } catch {
    return false;
  }
}

export function setLogoutPending(pending) {
  try {
    if (pending) sessionStorage.setItem('anywhere.admin.logout-pending', '1');
    else sessionStorage.removeItem('anywhere.admin.logout-pending');
  } catch {
    // The current page remains locked during an unconfirmed logout.
  }
}

export function savePending(adminId, pending) {
  try {
    if (!pending) {
      sessionStorage.removeItem(storageKey);
    } else {
      const body = operationBody(pending.operation, pending.body);
      if (body) sessionStorage.setItem(storageKey, JSON.stringify({ adminId, operation: pending.operation, body }));
    }
  } catch {
    // Tabs that disallow storage can still retry from the in-memory operation.
  }
}
