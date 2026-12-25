<script setup>
import { ref, watch } from 'vue';
import { ElAlert } from 'element-plus/es/components/alert/index.mjs';
import { ElButton } from 'element-plus/es/components/button/index.mjs';
import { ElDialog } from 'element-plus/es/components/dialog/index.mjs';
import { ElInput } from 'element-plus/es/components/input/index.mjs';
import { CopyDocument, Download } from '@element-plus/icons-vue';
import { copyText, formatDate } from './presentation.js';

const props = defineProps({ dialog: Object, oneTimeKey: Object, busy: Boolean, feedback: Object, username: String });
const emit = defineEmits(['close', 'create', 'confirm', 'reauthenticate', 'clear-key', 'logout', 'message']);
const productName = ref('');
const password = ref('');
const keyCopied = ref(false);
const title = () => {
  if (props.dialog.mode === 'create') return '创建产品';
  if (props.dialog.mode === 'detail') return '产品详情';
  if (props.dialog.mode === 'reauth') return '验证管理员密码';
  if (props.dialog.operation === 'products/recover-key') return '恢复私钥';
  return props.dialog.product.enabled ? '禁用产品' : '启用产品';
};

watch(() => props.dialog, () => { productName.value = ''; password.value = ''; });
watch(() => props.oneTimeKey, () => { keyCopied.value = false; });

function create() {
  const name = productName.value.trim();
  if (!name) {
    emit('message', '请填写产品名称。', 'error');
    return;
  }
  emit('create', name);
}

function verify() {
  const value = password.value;
  password.value = '';
  emit('reauthenticate', value);
}

async function copyKey() {
  const key = props.oneTimeKey;
  const field = document.getElementById('private-key');
  if (!key || !field) return;
  const copied = await copyText(key.pem, field);
  if (props.oneTimeKey !== key) return;
  keyCopied.value = copied;
  if (!copied) emit('message', '请选中并复制完整私钥，或下载 PEM。', 'info');
}

function downloadKey() {
  const { pem, productId } = props.oneTimeKey;
  const url = URL.createObjectURL(new Blob([pem], { type: 'application/x-pem-file' }));
  const link = document.createElement('a');
  link.href = url;
  link.download = `${productId}.pem`;
  link.click();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}
</script>

<template>
  <ElDialog v-if="dialog" :model-value="true" class="admin-dialog" :title="title()" align-center
    :close-on-click-modal="false" :close-on-press-escape="!busy" :show-close="!busy" @update:model-value="$emit('close')">
    <ElAlert v-if="feedback && feedback.type === 'error'" id="notice" class="dialog-alert" :title="feedback.text" :type="feedback.type" :closable="false" show-icon role="status" />
    <form v-if="dialog.mode === 'create'" id="create-form" class="field-stack" @submit.prevent="create">
      <div class="field">
        <label for="product-name">产品名称</label>
        <ElInput id="product-name" v-model="productName" placeholder="例如 Anywhere 桌面端" :maxlength="200" required autocomplete="off" />
        <small>创建完成后可下载此产品的私钥。</small>
      </div>
      <div class="dialog-buttons">
        <ElButton :disabled="busy" @click="$emit('close')">取消</ElButton>
        <ElButton id="create-product" type="primary" native-type="submit" :loading="busy">创建产品</ElButton>
      </div>
    </form>
    <form v-else-if="dialog.mode === 'reauth'" id="reauth-form" class="field-stack" @submit.prevent="verify">
      <input type="hidden" name="username" :value="username" autocomplete="username">
      <div class="field"><label for="reauth-password">管理员密码</label><ElInput id="reauth-password" v-model="password" type="password" autocomplete="current-password" :maxlength="1024" required /></div>
      <div class="dialog-buttons"><ElButton :disabled="busy" @click="$emit('close')">稍后操作</ElButton><ElButton type="primary" native-type="submit" :loading="busy">验证并继续</ElButton></div>
    </form>
    <template v-else-if="dialog.mode === 'confirm'">
      <p class="confirm-text"><strong>{{ dialog.product.name }}</strong></p>
      <p v-if="dialog.operation === 'products/recover-key'" class="confirm-text">恢复后旧私钥将失效。请将新的私钥配置到此产品。</p>
      <p v-else-if="dialog.product.enabled" class="confirm-text">禁用后，引擎将拒绝该产品发起的新请求。已接收的工作继续执行。</p>
      <p v-else class="confirm-text">允许该产品使用当前凭据发起新请求。</p>
      <div class="dialog-buttons"><ElButton :disabled="busy" @click="$emit('close')">取消</ElButton>
        <ElButton id="confirm-operation" :type="dialog.product.enabled || dialog.operation === 'products/recover-key' ? 'danger' : 'primary'" :loading="busy" @click="$emit('confirm')">{{ title() }}</ElButton>
      </div>
    </template>
    <template v-else>
      <dl class="product-facts">
        <div><dt>产品名称</dt><dd>{{ dialog.product.name }}</dd></div>
        <div><dt>产品编号</dt><dd class="mono">{{ dialog.product.id }}</dd></div>
        <div><dt>状态</dt><dd>{{ dialog.product.enabled ? '启用' : '禁用' }}</dd></div>
        <div><dt>创建时间</dt><dd>{{ formatDate(Date.parse(dialog.product.created_at)) }}</dd></div>
        <div><dt>私钥版本</dt><dd>{{ dialog.product.product_key_version }}</dd></div>
        <div><dt>公钥指纹</dt><dd class="mono">{{ dialog.product.public_key_fingerprint }}</dd></div>
      </dl>
      <div class="dialog-buttons"><ElButton @click="$emit('close')">关闭</ElButton></div>
    </template>
  </ElDialog>

  <ElDialog v-if="oneTimeKey" :model-value="true" class="admin-dialog key-dialog" title="保存接入凭据" align-center
    :close-on-click-modal="false" :close-on-press-escape="false" :show-close="false">
    <section id="key-panel" class="field-stack">
      <ElAlert title="私钥只显示这一次。请保存完整 PEM 文件，再关闭窗口。" type="warning" :closable="false" show-icon />
      <div class="field"><label for="key-product">产品编号</label><ElInput id="key-product" :model-value="oneTimeKey.productId" readonly /></div>
      <div class="field key-field"><label for="private-key">私钥（PEM）</label><ElInput id="private-key" :model-value="oneTimeKey.pem" type="textarea" :rows="7" readonly autocomplete="off" :spellcheck="false" /></div>
      <p v-if="keyCopied" class="small-status" role="status">完整私钥已复制。</p>
      <p v-else-if="feedback" class="small-status" role="status">{{ feedback.text }}</p>
      <div class="key-buttons">
        <ElButton id="copy-key" :icon="CopyDocument" @click="copyKey">复制私钥</ElButton>
        <ElButton id="download-key" :icon="Download" @click="downloadKey">下载 PEM</ElButton>
      </div>
      <div class="dialog-buttons key-footer">
        <ElButton id="key-logout" text :disabled="busy" @click="$emit('logout')">退出登录</ElButton>
        <ElButton id="clear-key" type="primary" :disabled="busy" @click="$emit('clear-key')">我已保存</ElButton>
      </div>
    </section>
  </ElDialog>
</template>
