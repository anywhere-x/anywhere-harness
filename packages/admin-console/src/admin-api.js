// getRandomValues is available on intranet HTTP, where randomUUID need not be.
export function requestId() {
  return Array.from(crypto.getRandomValues(new Uint8Array(16)), byte => byte.toString(16).padStart(2, '0')).join('');
}

export class AdminApiError extends Error {
  constructor(code, status, receipt) {
    super(code);
    this.code = code;
    this.status = status;
    this.receipt = receipt;
  }
}

const messages = {
  NETWORK: '暂时无法连接引擎，请重试。',
  INVALID_RESPONSE: '引擎返回了无法识别的结果，请稍后重试。',
  ADMIN_UNAUTHORIZED: '登录信息无效，请确认密码后重试。',
  ADMIN_RATE_LIMITED: '尝试次数过多，请稍后再试。',
  ADMIN_INVALID_PASSWORD: '请设置符合要求的密码。',
  ADMIN_INVALID_ARGUMENT: '请检查填写的内容。',
  ADMIN_CSRF_REJECTED: '会话验证未完成，请刷新页面后重试。',
  ADMIN_ORIGIN_REJECTED: '请从引擎配置的管理地址打开控制台。',
  ADMIN_TLS_REQUIRED: '请使用引擎配置的安全管理地址。',
  ADMIN_REAUTH_REQUIRED: '继续操作前，请确认管理员密码。',
  ADMIN_PASSWORD_ALREADY_SET: '正式密码已设置，请重新登录。',
  ADMIN_PASSWORD_SETUP_REQUIRED: '请先设置正式密码。',
  ADMIN_REQUEST_CONFLICT: '无法确认这次操作，请刷新产品列表后检查。',
  ADMIN_PRODUCT_NOT_FOUND: '找不到此产品，请刷新列表。',
  PRODUCT_NOT_FOUND: '找不到此产品，请刷新列表。',
  VERSION_CONFLICT: '此产品已被更新。请核对列表中的最新状态后再操作。',
  ADMIN_STORE_UNAVAILABLE: '引擎暂时无法读取管理数据，请稍后重试。',
  ADMIN_AUDIT_UNAVAILABLE: '无法写入审计日志，操作没有完成。',
};

export function errorMessage(error) {
  return messages[error?.code] ?? '操作未完成，请重试。';
}

export function createAdminApi() {
  let csrf = '';
  let generation = 0;
  const options = { credentials: 'same-origin', cache: 'no-store', redirect: 'error', mode: 'same-origin' };

  async function json(path, init) {
    let response;
    try {
      response = await fetch(`/admin/v1/${path}`, { ...options, ...init, signal: AbortSignal.timeout(12000) });
    } catch {
      throw new AdminApiError('NETWORK', 0);
    }
    let data;
    try {
      data = await response.json();
      if (!data || typeof data !== 'object' || Array.isArray(data)) throw new Error();
    } catch {
      throw new AdminApiError('INVALID_RESPONSE', 0);
    }
    if (!response.ok) {
      throw new AdminApiError(data.error ?? data.receipt?.result_code, response.status, data.receipt);
    }
    return data;
  }

  async function prepare(login = false) {
    const started = generation;
    const data = await (login ? json('csrf') : json('session-csrf', { headers: { 'X-Anywhere-Admin-Session': 'restore' } }));
    if (typeof data.csrf_token !== 'string' || !data.csrf_token) throw new AdminApiError('INVALID_RESPONSE', 0);
    if (started === generation) csrf = data.csrf_token;
  }

  async function post(operation, body = {}) {
    const started = generation;
    const send = () => json(operation, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'X-CSRF-Token': csrf },
      body: JSON.stringify(body),
    });
    let data;
    try {
      data = await send();
    } catch (error) {
      // An explicit CSRF rejection occurs before dispatch. This replay uses the same body and ID.
      if (error.code !== 'ADMIN_CSRF_REJECTED' || started !== generation) throw error;
      await prepare(operation === 'login');
      if (started !== generation) throw error;
      data = await send();
    }
    if (operation === 'login' && started === generation) csrf = data.csrf_token;
    return data;
  }

  return { prepare, post, prepared: () => Boolean(csrf), clear() { generation++; csrf = ''; } };
}
