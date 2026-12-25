import { onMounted, onUnmounted, ref, shallowRef } from 'vue';
import { AdminApiError, createAdminApi, errorMessage, requestId } from './admin-api.js';
import { loadPending, logoutPending, savePending, setLogoutPending } from './pending-operation.js';

const views = new Set(['overview', 'products', 'audit', 'settings']);
function route() {
  const name = location.hash.slice(1);
  return views.has(name) ? name : 'overview';
}

function listState() {
  return ref({ items: [], currentPage: 1, cursors: [null], loaded: false });
}

export function useConsole() {
  const api = createAdminApi();
  const screen = ref('loading');
  const page = ref(route());
  const busy = ref(false);
  const feedback = ref(null);
  const account = shallowRef(null);
  const dialog = shallowRef(null);
  const oneTimeKey = shallowRef(null);
  const pending = shallowRef(null);
  const products = listState();
  const audit = listState();
  let epoch = 0;

  function message(text, type = 'success') {
    feedback.value = { text, type };
  }

  function clearKey() {
    // Keep the field empty even if the browser freezes the DOM before Vue renders.
    const field = document.getElementById('private-key');
    if (field) field.value = '';
    oneTimeKey.value = null;
  }

  function reset(nextScreen) {
    clearKey();
    api.clear();
    account.value = null;
    pending.value = null;
    dialog.value = null;
    products.value = listState().value;
    audit.value = listState().value;
    screen.value = nextScreen;
  }

  async function run(work) {
    if (busy.value) return;
    const activeEpoch = epoch;
    busy.value = true;
    document.body.classList.add('busy');
    feedback.value = null;
    try {
      await work(() => activeEpoch === epoch);
    } catch (error) {
      if (activeEpoch !== epoch) return;
      if (error instanceof AdminApiError && error.status === 401 && screen.value !== 'login') {
        // Password checks and expired sessions share the 401 code. Ask the session API.
        try {
          await api.post('me');
        } catch (probe) {
          if (activeEpoch === epoch && probe.status === 401) {
            reset('login');
            message('登录已过期，请重新登录。', 'warning');
            return;
          }
        }
      }
      if (activeEpoch === epoch) message(errorMessage(error), 'error');
    } finally {
      if (activeEpoch === epoch) {
        busy.value = false;
        document.body.classList.remove('busy');
      }
    }
  }

  async function load(list, endpoint, target, current) {
    const refresh = target === 'first';
    const currentPage = refresh ? 1 : target;
    const cursors = refresh ? [null] : list.value.cursors;
    if (!Number.isInteger(currentPage) || currentPage < 1 || currentPage > cursors.length) return;

    const { items, next_cursor: nextCursor } = await api.post(endpoint, { cursor: cursors[currentPage - 1], limit: 25 });
    if (!current()) return;
    if (!Array.isArray(items) || (nextCursor !== null && (typeof nextCursor !== 'string' || nextCursor === ''))) {
      throw new AdminApiError('INVALID_RESPONSE', 0);
    }

    // Returning to a page preserves known later pages only while the next cursor matches.
    let availableCursors = cursors;
    if (nextCursor === null || nextCursor !== cursors[currentPage]) {
      availableCursors = cursors.slice(0, currentPage);
      if (nextCursor !== null) availableCursors.push(nextCursor);
    }
    list.value = { items, currentPage, cursors: availableCursors, loaded: true };
  }

  function refreshProducts(target, current) {
    return load(products, 'products/list', target, current);
  }

  function refreshAudit(target, current) {
    return load(audit, 'audit/list', target, current);
  }

  function refreshPage(current) {
    return page.value === 'audit' ? refreshAudit('first', current)
      : page.value === 'settings' ? Promise.resolve() : refreshProducts('first', current);
  }

  function updatePending(operation) {
    pending.value = operation;
    if (account.value) savePending(account.value.admin_id, operation);
  }

  async function acceptSession(me, current) {
    if (!current()) return;
    account.value = me;
    if (me.password_setup_required) {
      screen.value = 'setup';
      return;
    }
    screen.value = 'ready';
    pending.value = loadPending(me.admin_id);
    if (pending.value) await checkReceipt(pending.value, current);
    if (current()) await refreshPage(current);
  }

  async function initialize(current) {
    if (logoutPending()) {
      screen.value = 'logging-out';
      await completeLogout(current);
      return;
    }
    let me;
    try {
      await api.prepare();
      if (!current()) return;
      me = await api.post('me');
    } catch (error) {
      if (error.status !== 401) throw error;
      if (current()) screen.value = 'login';
      return;
    }
    await acceptSession(me, current);
  }

  function start() {
    return run(async current => {
      try {
        await initialize(current);
      } finally {
        if (current() && screen.value === 'loading') screen.value = 'login';
      }
    });
  }

  function login(password) {
    return run(async current => {
      await api.prepare(true);
      if (!current()) return;
      const me = await api.post('login', { username: 'admin', password });
      await acceptSession(me, current);
    });
  }

  function commitPassword(operation, body, successMessage) {
    return run(async current => {
      try {
        await api.post(operation, body);
      } catch (error) {
        if (!current() || (error.status !== 0 && error.status < 500)) throw error;
        try {
          await api.post('me');
        } catch (probe) {
          if (current() && probe.status === 401) {
            reset('login');
            message('会话已结束，请尝试用新密码登录。', 'info');
            return;
          }
        }
        throw error;
      }
      if (!current()) return;
      reset('login');
      message(successMessage);
    });
  }

  function setup(password) {
    return commitPassword('set-password', { new_password: password }, '正式密码已设置，请重新登录。');
  }

  function changePassword(password, newPassword) {
    return commitPassword('change-password', { password, new_password: newPassword }, '密码已更新，请重新登录。');
  }

  async function completeLogout(current) {
    try {
      if (!api.prepared()) await api.prepare();
      if (!current()) return;
      await api.post('logout');
    } catch (error) {
      if (error.status !== 401) {
        if (current()) message('暂时无法确认退出结果，请重试退出。', 'warning');
        return;
      }
    }
    if (!current()) return;
    setLogoutPending(false);
    reset('login');
    message('已退出登录。');
  }

  function logout() {
    return run(current => {
      clearKey();
      dialog.value = null;
      screen.value = 'logging-out';
      setLogoutPending(true);
      return completeLogout(current);
    });
  }

  function navigate(event, name) {
    event.preventDefault();
    if (busy.value || oneTimeKey.value || dialog.value || name === page.value) return;
    location.hash = name;
  }

  function onHashChange() {
    const next = route();
    if (next === page.value) return;
    if (screen.value === 'ready' && (busy.value || dialog.value || oneTimeKey.value)) {
      history.replaceState(null, '', `#${page.value}`);
      return;
    }
    page.value = next;
    if (screen.value === 'ready') void run(refreshPage);
  }

  function newProduct() {
    if (!pending.value && !oneTimeKey.value && !busy.value) dialog.value = { mode: 'create' };
  }

  function productDetails(product) {
    return run(async current => {
      const data = await api.post('products/detail', { product_id: product.id });
      if (current()) dialog.value = { mode: 'detail', product: data.product };
    });
  }

  function confirm(product, operation) {
    if (!pending.value && !oneTimeKey.value && !busy.value) dialog.value = { mode: 'confirm', product, operation };
  }

  function closeDialog() {
    if (busy.value) return;
    if (dialog.value?.canCancelOperation) updatePending(null);
    dialog.value = null;
  }

  function acceptReceipt(operation, receipt) {
    if (!receipt || receipt.request_id !== operation.body.request_id || typeof receipt.result_code !== 'string') {
      throw new AdminApiError('INVALID_RESPONSE', 0);
    }
    updatePending(null);
    dialog.value = null;
    const applied = receipt.result_code === 'OK';
    if (!applied) message(errorMessage({ code: receipt.result_code }), 'error');
    return applied;
  }

  async function checkReceipt(operation, current) {
    let response;
    try {
      response = await api.post('requests/get', { request_id: operation.body.request_id });
    } catch (error) {
      if (error.status === 0 || error.status >= 500 || error.code === 'ADMIN_REQUEST_NOT_FOUND') return false;
      throw error;
    }
    if (!current() || pending.value !== operation) return false;
    if (acceptReceipt(operation, response.receipt)) {
      message(operation.operation === 'products/set-status' ? '已确认产品状态更新。'
        : '已确认操作成功。私钥只在首次响应交付，需要时可从产品列表恢复私钥。', 'info');
    }
    return true;
  }

  async function sendPending(current, newOperation = false) {
    const operation = pending.value;
    let response;
    try {
      response = await api.post(operation.operation, operation.body);
      if (!response.receipt || response.receipt.request_id !== operation.body.request_id) {
        throw new AdminApiError('INVALID_RESPONSE', 0);
      }
    } catch (error) {
      if (!current()) return;
      if (error.code === 'ADMIN_REAUTH_REQUIRED') {
        dialog.value = { mode: 'reauth', canCancelOperation: newOperation };
        return;
      }
      dialog.value = null;
      if (error.receipt) {
        acceptReceipt(operation, error.receipt);
        if (error.code === 'VERSION_CONFLICT' || error.code === 'PRODUCT_NOT_FOUND') {
          await refreshProducts('first', current);
        }
        return;
      }
      if (error.status === 0 || error.status >= 500) {
        if (await checkReceipt(operation, current)) await refreshProducts('first', current);
        return;
      }
      // A reject on a retry says nothing about a previous attempt whose result was unknown.
      if (newOperation && error.status >= 400 && error.status < 500 && error.status !== 401 && error.status !== 429) {
        updatePending(null);
      }
      throw error;
    }
    if (!current()) return;
    if (!acceptReceipt(operation, response.receipt)) {
      await refreshProducts('first', current);
      return;
    }
    if (response.private_key_pem) {
      oneTimeKey.value = { pem: response.private_key_pem, productId: response.receipt.product_id };
      return; // Present the key before doing further network work that may fail.
    }
    message(operation.operation === 'products/set-status' ? '产品状态已更新。'
      : '已确认操作成功。需要新凭据时，请从产品列表恢复私钥。');
    await refreshProducts('first', current);
  }

  function mutate(operation, body) {
    if (pending.value || oneTimeKey.value) return;
    return run(async current => {
      updatePending({ operation, body: { ...body, request_id: requestId() } });
      await sendPending(current, true);
    });
  }

  function createProduct(name) {
    return mutate('products/create', { name });
  }

  function submitConfirmation() {
    const { operation, product } = dialog.value;
    const body = {
      product_id: product.id,
      expected_product_auth_version: product.product_auth_version,
      expected_product_key_version: product.product_key_version,
      expected_product_revision: product.product_revision,
    };
    if (operation === 'products/set-status') body.status = product.enabled ? 'disabled' : 'enabled';
    return mutate(operation, body);
  }

  function reauthenticate(password) {
    return run(async current => {
      const canCancelOperation = dialog.value?.canCancelOperation === true;
      await api.post('reauthenticate', { password });
      if (current()) await sendPending(current, canCancelOperation);
    });
  }

  function retry() {
    if (!pending.value) return;
    return run(async current => {
      const confirmed = await checkReceipt(pending.value, current);
      if (!current()) return;
      if (confirmed) await refreshProducts('first', current);
      else await sendPending(current);
    });
  }

  function dismissKey() {
    clearKey();
    return run(async current => {
      message('私钥展示已关闭。');
      await refreshProducts('first', current);
    });
  }

  function pageHidden() {
    epoch++;
    for (const id of ['login-password', 'setup-password', 'setup-confirm', 'reauth-password', 'current-password', 'new-password', 'confirm-password']) {
      const field = document.getElementById(id);
      if (field) field.value = '';
    }
    reset('loading');
    feedback.value = null;
    busy.value = false;
    document.body.classList.remove('busy');
  }

  function pageShown(event) {
    if (event.persisted) void start();
  }

  onMounted(() => {
    window.addEventListener('hashchange', onHashChange);
    window.addEventListener('pagehide', pageHidden);
    window.addEventListener('pageshow', pageShown);
    void start();
  });
  onUnmounted(() => {
    window.removeEventListener('hashchange', onHashChange);
    window.removeEventListener('pagehide', pageHidden);
    window.removeEventListener('pageshow', pageShown);
    pageHidden();
  });

  return {
    screen, page, busy, feedback, account, dialog, oneTimeKey, pending, products, audit,
    message, login, setup, changePassword, logout, navigate, newProduct, productDetails, confirm, closeDialog,
    createProduct, submitConfirmation, reauthenticate, retry, dismissKey,
    browseProducts: target => run(current => refreshProducts(target, current)),
    browseAudit: target => run(current => refreshAudit(target, current)),
  };
}
