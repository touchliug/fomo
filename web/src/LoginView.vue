<script setup>
import { ref } from 'vue'

const emit = defineEmits(['logged-in'])

const username = ref('')
const password = ref('')
const showPwd = ref(false)
const submitting = ref(false)
const errorMsg = ref('')

async function onSubmit() {
  if (!username.value.trim() || !password.value) {
    errorMsg.value = '请输入用户名和密码'
    return
  }
  submitting.value = true
  errorMsg.value = ''
  try {
    const res = await fetch('/api/auth/login', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        username: username.value.trim(),
        password: password.value,
      }),
    })
    const data = await res.json().catch(() => ({}))
    if (!res.ok) {
      errorMsg.value = data.error || `登录失败 (HTTP ${res.status})`
      return
    }
    password.value = ''
    emit('logged-in', data.username || username.value.trim())
  } catch (e) {
    errorMsg.value = '无法连接到 FOMO 后端服务，请确认服务已启动'
  } finally {
    submitting.value = false
  }
}
</script>

<template>
  <div class="login-page">
    <div class="login-glow"></div>
    <form class="login-card" @submit.prevent="onSubmit">
      <div class="login-head">
        <div class="brand-mark login-mark">F</div>
        <div>
          <h1>FOMO 永续合约控制台</h1>
          <p>Binance USDⓈ-M 实时监控与风控终端</p>
        </div>
      </div>

      <div class="login-field">
        <label for="login-user">用户名</label>
        <input
          id="login-user"
          v-model="username"
          type="text"
          autocomplete="username"
          placeholder="请输入用户名"
          :disabled="submitting"
          autofocus
        />
      </div>

      <div class="login-field">
        <label for="login-pass">密码</label>
        <div class="pwd-wrap">
          <input
            id="login-pass"
            v-model="password"
            :type="showPwd ? 'text' : 'password'"
            autocomplete="current-password"
            placeholder="请输入登录密码"
            :disabled="submitting"
          />
          <button
            type="button"
            class="pwd-eye"
            @click="showPwd = !showPwd"
            :title="showPwd ? '隐藏密码' : '显示密码'"
          >
            {{ showPwd ? '隐藏' : '显示' }}
          </button>
        </div>
      </div>

      <div v-if="errorMsg" class="login-error">{{ errorMsg }}</div>

      <button type="submit" class="primary login-submit" :disabled="submitting">
        {{ submitting ? '正在验证...' : '登录控制台' }}
      </button>

      <div class="login-foot">
        可在 <code>configs/config.yaml</code> 的 <code>api.username / api.password</code> 或环境变量修改账号密码
      </div>
    </form>
  </div>
</template>
