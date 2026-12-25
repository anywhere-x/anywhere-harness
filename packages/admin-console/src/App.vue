<script setup>
import { computed, ref, watch } from 'vue';
import { ElAlert } from 'element-plus/es/components/alert/index.mjs';
import { ElButton } from 'element-plus/es/components/button/index.mjs';
import { ElConfigProvider } from 'element-plus/es/components/config-provider/index.mjs';
import { ElIcon } from 'element-plus/es/components/icon/index.mjs';
import { ElInput } from 'element-plus/es/components/input/index.mjs';
import { ElTable, ElTableColumn } from 'element-plus/es/components/table/index.mjs';
import { ElTag } from 'element-plus/es/components/tag/index.mjs';
import zhCn from 'element-plus/es/locale/lang/zh-cn';
import { ArrowRight, Box, Connection, CopyDocument, Document, Grid, Lock, Plus, RefreshRight, Setting, SwitchButton } from '@element-plus/icons-vue';
import AuthView from './AuthView.vue';
import CursorPagination from './CursorPagination.vue';
import OperationDialogs from './OperationDialogs.vue';
import { useConsole } from './use-console.js';
import { copyText, formatDate } from './presentation.js';

const actions = useConsole();
const { screen, page, busy, account, products, audit, feedback, pending, dialog, oneTimeKey } = actions;
const menu = {
  overview: { label: '总览', icon: Grid },
  products: { label: '产品管理', icon: Box },
  audit: { label: '审计日志', icon: Document },
  settings: { label: '账户设置', icon: Setting },
};
const auditActions = {
  initialize: '初始化管理员', 'initial-reset': '重置初始口令', login: '登录', logout: '退出登录',
  'set-password': '设置正式密码', 'change-password': '修改密码', reauthenticate: '密码验证',
  create: '创建产品', 'set-status': '更改产品状态', 'recover-key': '恢复私钥', 'rotate-key': '轮换私钥',
  'products/list': '查看产品列表', list: '查看列表', get: '核对操作结果', detail: '查看详情',
};
const auditResults = {
  OK: '成功', VERSION_CONFLICT: '版本冲突', PRODUCT_NOT_FOUND: '产品不存在', ADMIN_UNAUTHORIZED: '身份验证失败',
  ADMIN_CSRF_REJECTED: '会话验证失败', ADMIN_RATE_LIMITED: '触发限速', ADMIN_REQUEST_NOT_FOUND: '未找到操作结果',
};
const overviewProducts = computed(() => products.value.items.slice(0, 5));
const pendingLabel = computed(() => {
  const operation = pending.value;
  if (!operation) return '';
  const { name, product_id, status } = operation.body;
  if (operation.operation === 'products/create') return `创建「${name}」的结果待确认`;
  const product = products.value.items.find(item => item.id === product_id);
  const action = operation.operation === 'products/recover-key' ? '恢复私钥' : status === 'enabled' ? '启用' : '禁用';
  return `「${product?.name ?? product_id}」${action}的结果待确认`;
});
const apiOrigin = location.origin;
const currentPassword = ref('');
const newPassword = ref('');
const confirmPassword = ref('');

function actorLabel(actor) {
  if (actor === 'anonymous') return '未登录';
  if (actor === `admin:${account.value?.admin_id}`) return '管理员';
  return actor;
}

function updatePassword() {
  if (newPassword.value !== confirmPassword.value) {
    actions.message('两次输入的新密码不一致。', 'error');
    return;
  }
  const original = currentPassword.value;
  const next = newPassword.value;
  currentPassword.value = newPassword.value = confirmPassword.value = '';
  void actions.changePassword(original, next);
}

async function copyAddress() {
  actions.message(await copyText(apiOrigin) ? '接口地址已复制。' : '请选中并复制接口地址。', 'info');
}

function clearPasswordFields() {
  currentPassword.value = newPassword.value = confirmPassword.value = '';
}

watch(screen, value => { if (value !== 'ready') clearPasswordFields(); }, { flush: 'sync' });
watch(page, () => clearPasswordFields());

function signOut() {
  clearPasswordFields();
  void actions.logout();
}
</script>

<template>
  <ElConfigProvider :locale="zhCn">
    <AuthView v-if="screen !== 'ready'" :key="screen" :screen="screen" :busy="busy" :feedback="feedback"
      @login="actions.login" @setup="actions.setup" @logout="signOut" @input-error="actions.message($event, 'error')" />

    <div v-else id="dashboard" class="console-shell">
      <aside class="sidebar">
        <div class="brand"><span class="brand-mark" aria-hidden="true">a</span><div><strong>anywhere</strong><small>引擎管理</small></div></div>
        <nav class="side-nav" aria-label="控制台菜单">
          <a v-for="(entry, name) in menu" :key="name" class="nav-button" :href="`#${name}`" :data-page="name"
            :aria-current="page === name ? 'page' : undefined" @click="actions.navigate($event, name)">
            <ElIcon><component :is="entry.icon" /></ElIcon><span>{{ entry.label }}</span>
          </a>
        </nav>
        <div class="account-bar">
          <span class="avatar" aria-hidden="true">A</span>
          <div class="account-name"><strong>{{ account.username }}</strong><small>管理员</small></div>
          <ElButton id="logout" class="sidebar-logout" :icon="SwitchButton" text aria-label="退出登录" :disabled="busy" @click="signOut">退出</ElButton>
        </div>
      </aside>

      <main class="main-area">
        <div class="workspace">
          <header class="page-header">
            <h1>{{ menu[page].label }}</h1>
            <div v-if="page === 'overview' || page === 'products'" class="page-actions">
              <ElButton v-if="page === 'products'" id="reload-products" :icon="RefreshRight" :disabled="busy" @click="actions.browseProducts('first')">刷新</ElButton>
              <ElButton id="new-product" type="primary" :icon="Plus" :disabled="busy || !!pending || !!oneTimeKey" @click="actions.newProduct">创建产品</ElButton>
            </div>
            <ElButton v-if="page === 'audit'" id="reload-audit" :icon="RefreshRight" :disabled="busy" @click="actions.browseAudit('first')">刷新</ElButton>
          </header>

          <ElAlert v-if="feedback && !dialog" id="notice" class="workspace-alert" :title="feedback.text" :type="feedback.type" :closable="false" show-icon role="status" />
          <div v-if="pending && !dialog && !busy" class="pending-bar" role="status">
            <div><strong>{{ pendingLabel }}</strong><p>重试时会先检查结果，再决定是否重发。</p></div>
            <ElButton id="retry-operation" :icon="RefreshRight" @click="actions.retry">重试原操作</ElButton>
          </div>

          <div v-if="page === 'overview'" class="overview-stack">
            <section class="surface endpoint" aria-labelledby="endpoint-title">
              <span class="row-icon" aria-hidden="true"><ElIcon><Connection /></ElIcon></span>
              <h2 id="endpoint-title">引擎接入地址</h2>
              <div class="endpoint-value">
                <code>{{ apiOrigin }}</code>
                <ElButton :icon="CopyDocument" aria-label="复制接入地址" @click="copyAddress">复制</ElButton>
              </div>
            </section>
            <section class="surface" aria-labelledby="overview-products">
              <div class="surface-heading"><h2 id="overview-products">接入产品</h2>
                <ElButton text type="primary" :icon="ArrowRight" @click="actions.navigate($event, 'products')">查看全部</ElButton>
              </div>
              <div v-if="overviewProducts.length" class="product-preview">
                <div v-for="product in overviewProducts" :key="product.id" class="preview-row">
                  <span class="row-icon"><ElIcon><Box /></ElIcon></span>
                  <div class="product-title"><strong>{{ product.name }}</strong><small class="mono">{{ product.id }}</small></div>
                  <ElTag round size="small" effect="light" :type="product.enabled ? 'success' : 'info'">{{ product.enabled ? '启用' : '禁用' }}</ElTag>
                </div>
              </div>
              <div v-else class="empty-state">
                <span class="empty-icon"><ElIcon><Box /></ElIcon></span>
                <strong>{{ products.loaded ? '尚无产品' : '等待加载产品' }}</strong>
                <p v-if="products.loaded">创建产品后，即可获取接入所需的编号和私钥。</p>
              </div>
            </section>
          </div>

          <section v-else-if="page === 'products'" class="surface data-surface" aria-label="接入产品列表">
            <ElTable id="products" class="data-table" role="region" aria-label="产品列表" :aria-busy="busy"
              :data="products.items" row-key="id" table-layout="auto" :scrollbar-tabindex="0" scrollbar-always-on>
              <ElTableColumn label="产品" :min-width="235" :resizable="false">
                <template #default="{ row }">
                  <strong class="table-product">{{ row.name }}</strong>
                  <small class="record-id mono" :title="row.id">{{ row.id }}</small>
                </template>
              </ElTableColumn>
              <ElTableColumn label="状态" :width="92" :resizable="false">
                <template #default="{ row }">
                  <ElTag round size="small" effect="light" :type="row.enabled ? 'success' : 'info'">{{ row.enabled ? '启用' : '禁用' }}</ElTag>
                </template>
              </ElTableColumn>
              <ElTableColumn label="创建时间" :width="160" :resizable="false">
                <template #default="{ row }"><span class="record-date">{{ formatDate(Date.parse(row.created_at)) }}</span></template>
              </ElTableColumn>
              <ElTableColumn label="操作" :width="180" :resizable="false">
                <template #default="{ row }">
                  <div class="row-actions">
                    <ElButton link type="primary" :disabled="busy" @click="actions.productDetails(row)">详情</ElButton>
                    <ElButton link :type="row.enabled ? 'danger' : 'primary'" :disabled="busy || !!pending" @click="actions.confirm(row, 'products/set-status')">{{ row.enabled ? '禁用' : '启用' }}</ElButton>
                    <ElButton link type="primary" :disabled="busy || !!pending" @click="actions.confirm(row, 'products/recover-key')">恢复私钥</ElButton>
                  </div>
                </template>
              </ElTableColumn>
              <template #empty>
                <div class="empty-state">
                  <span class="empty-icon"><ElIcon><Box /></ElIcon></span>
                  <strong>{{ products.loaded ? '尚无产品' : '等待加载产品' }}</strong>
                </div>
              </template>
            </ElTable>
            <CursorPagination v-if="products.loaded" aria-label="产品列表分页" :current-page="products.currentPage"
              :reachable-pages="products.cursors.length" :disabled="busy" @navigate="actions.browseProducts" />
          </section>

          <section v-else-if="page === 'audit'" class="surface data-surface" aria-label="审计日志列表">
            <ElTable id="audit" class="data-table" role="region" aria-label="审计日志" :aria-busy="busy"
              :data="audit.items" row-key="event_id" table-layout="auto" :scrollbar-tabindex="0" scrollbar-always-on>
              <ElTableColumn label="操作" :min-width="135" :resizable="false">
                <template #default="{ row }"><strong :title="row.action">{{ auditActions[row.action] ?? row.action }}</strong></template>
              </ElTableColumn>
              <ElTableColumn label="结果" :min-width="155" :resizable="false">
                <template #default="{ row }">
                  <ElTag round size="small" effect="light" :title="row.result_code" :type="row.result_code === 'OK' ? 'success' : 'warning'">{{ auditResults[row.result_code] ?? row.result_code }}</ElTag>
                </template>
              </ElTableColumn>
              <ElTableColumn label="操作者" :min-width="125" :resizable="false">
                <template #default="{ row }"><span :title="row.actor_id">{{ actorLabel(row.actor_id) }}</span></template>
              </ElTableColumn>
              <ElTableColumn label="时间" :width="160" :resizable="false">
                <template #default="{ row }"><span class="record-date">{{ formatDate(row.occurred_at * 1000) }}</span></template>
              </ElTableColumn>
              <ElTableColumn label="关联产品" :min-width="190" :resizable="false">
                <template #default="{ row }"><span class="mono record-id">{{ row.target_product_id ?? '—' }}</span></template>
              </ElTableColumn>
              <template #empty>
                <div class="empty-state">
                  <span class="empty-icon"><ElIcon><Document /></ElIcon></span>
                  <strong>{{ audit.loaded ? '暂无日志' : '等待加载日志' }}</strong>
                </div>
              </template>
            </ElTable>
            <CursorPagination v-if="audit.loaded" aria-label="审计日志分页" :current-page="audit.currentPage"
              :reachable-pages="audit.cursors.length" :disabled="busy" @navigate="actions.browseAudit" />
          </section>

          <section v-else class="surface settings-surface" aria-labelledby="settings-password">
            <div class="settings-title"><span class="row-icon"><ElIcon><Lock /></ElIcon></span><div><h2 id="settings-password">修改管理员密码</h2><p>保存后，所有管理员会话都需要重新登录。</p></div></div>
            <form id="password-form" class="field-stack settings-form" @submit.prevent="updatePassword">
              <input type="hidden" name="username" :value="account.username" autocomplete="username">
              <div class="field"><label for="current-password">当前密码</label><ElInput id="current-password" v-model="currentPassword" type="password" autocomplete="current-password" :maxlength="1024" required /></div>
              <div class="field"><label for="new-password">新密码</label><ElInput id="new-password" v-model="newPassword" type="password" autocomplete="new-password" :minlength="12" :maxlength="1024" placeholder="至少 12 个字符" required /></div>
              <div class="field"><label for="confirm-password">确认新密码</label><ElInput id="confirm-password" v-model="confirmPassword" type="password" autocomplete="new-password" :minlength="12" :maxlength="1024" required /></div>
              <ElButton type="primary" native-type="submit" :loading="busy">保存密码</ElButton>
            </form>
          </section>
        </div>
      </main>

      <OperationDialogs :busy="busy" :dialog="dialog" :one-time-key="oneTimeKey" :feedback="feedback" :username="account.username"
        @close="actions.closeDialog" @create="actions.createProduct" @confirm="actions.submitConfirmation"
        @reauthenticate="actions.reauthenticate" @clear-key="actions.dismissKey" @logout="signOut" @message="actions.message" />
    </div>
  </ElConfigProvider>
</template>
