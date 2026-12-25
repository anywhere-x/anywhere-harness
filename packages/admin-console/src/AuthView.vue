<script setup>
import { ref } from 'vue';
import { ElAlert } from 'element-plus/es/components/alert/index.mjs';
import { ElButton } from 'element-plus/es/components/button/index.mjs';
import { ElInput } from 'element-plus/es/components/input/index.mjs';

const props = defineProps({ screen: String, busy: Boolean, feedback: Object });
const emit = defineEmits(['login', 'setup', 'logout', 'input-error']);
const username = 'admin';
const password = ref('');
const confirmation = ref('');

function submit() {
  if (props.screen === 'setup' && password.value !== confirmation.value) {
    emit('input-error', '两次输入的密码不一致。');
    return;
  }
  const value = password.value;
  password.value = '';
  confirmation.value = '';
  emit(props.screen === 'setup' ? 'setup' : 'login', value);
}
</script>

<template>
  <main class="auth-screen">
    <aside class="auth-brand-pane" aria-label="anywhere 引擎控制台">
      <div class="brand"><span class="brand-mark" aria-hidden="true">a</span><strong>anywhere</strong></div>
      <div class="auth-brand-copy">
        <p class="auth-brand-title">引擎管理</p>
        <p class="auth-brand-description">管理接入产品、私钥和审计日志。</p>
      </div>
    </aside>
    <div class="auth-content">
      <section v-if="screen === 'loading'" class="auth-panel loading-panel" aria-live="polite">正在打开控制台…</section>
      <section v-else-if="screen === 'logging-out'" class="auth-panel loading-panel" aria-live="polite">
        <p>{{ feedback?.text ?? '正在退出登录…' }}</p>
        <ElButton v-if="!busy" class="logout-retry" type="primary" @click="$emit('logout')">重试退出</ElButton>
      </section>
      <section v-else :id="screen === 'setup' ? 'setup-panel' : 'login-panel'" class="auth-panel" aria-labelledby="auth-title">
        <div class="auth-heading">
          <h1 id="auth-title">{{ screen === 'setup' ? '设置正式密码' : '管理员登录' }}</h1>
          <p v-if="screen === 'setup'">保存后，请使用新密码重新登录。</p>
        </div>
        <ElAlert v-if="feedback" id="notice" class="auth-feedback" :title="feedback.text" :type="feedback.type" :closable="false" show-icon role="status" />
        <form :id="screen === 'setup' ? 'setup-form' : 'login-form'" class="field-stack" @submit.prevent="submit">
          <div v-if="screen === 'login'" class="field auth-account">
            <label for="username">用户名</label>
            <ElInput id="username" name="username" :model-value="username" readonly autocomplete="username" />
          </div>
          <div class="field">
            <label :for="screen === 'setup' ? 'setup-password' : 'login-password'">{{ screen === 'setup' ? '正式密码' : '密码' }}</label>
            <ElInput :key="screen" :id="screen === 'setup' ? 'setup-password' : 'login-password'" v-model="password" name="password" type="password"
              :autocomplete="screen === 'setup' ? 'new-password' : 'current-password'" :minlength="screen === 'setup' ? 12 : undefined" :maxlength="1024" required
              :placeholder="screen === 'setup' ? '至少 12 个字符' : '输入管理员密码'" />
          </div>
          <div v-if="screen === 'setup'" class="field">
            <label for="setup-confirm">确认密码</label>
            <ElInput id="setup-confirm" v-model="confirmation" type="password" autocomplete="new-password" :minlength="12" :maxlength="1024" required />
          </div>
          <ElButton class="auth-submit" type="primary" native-type="submit" :loading="busy">{{ screen === 'setup' ? '保存密码' : '登录' }}</ElButton>
        </form>
        <ElButton v-if="screen === 'setup'" id="setup-logout" text :disabled="busy" @click="$emit('logout')">退出登录</ElButton>
      </section>
    </div>
  </main>
</template>
