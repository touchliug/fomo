<script setup>
import { ref, computed, onMounted, onUnmounted } from 'vue'
import LoginView from './LoginView.vue'

// Auth state
const authChecked = ref(false)
const authEnabled = ref(true)
const authenticated = ref(false)
const currentUser = ref('')

const status = ref(null)
const positions = ref([])
const limits = ref([])
const signals = ref([])
const orders = ref([])
const loading = ref(false)
const connError = ref('')
const lastSync = ref('')

const activeTab = ref('signals')
const autoRefresh = ref(true)
const signalFilter = ref('all')
const signalSearch = ref('')
const expandedSignalId = ref(null)

// Settings form
const formSL = ref('')
const formTP = ref('')
const formTier1 = ref('')
const formTier2 = ref('')
const formNeg = ref('')
const formMaxOrder = ref('')
const formLimitRise = ref('')
const formVolDropUSDT = ref('')
const formEthSpread = ref('')
const formEthQty = ref('')
const formEthLimitSpread = ref('')
const formEthLimitQty = ref('')
const newWatchSym = ref('')
const rawCommand = ref('/status')
const commandOutput = ref('')
const apiToken = ref(localStorage.getItem('fomo_api_token') || '')
let lastConfigSig = ''

// Live mode 2-step confirm modal
const liveModal = ref({ show: false, prompt: '', code: '' })

// Toast
const toast = ref({ show: false, text: '', error: false })
let toastTimer = null
let pollTimer = null

function showToast(text, error = false) {
  toast.value = { show: true, text, error }
  clearTimeout(toastTimer)
  toastTimer = setTimeout(() => {
    toast.value.show = false
  }, 4500)
}

async function checkAuth() {
  try {
    const res = await fetch('/api/auth/me')
    if (res.ok) {
      const data = await res.json()
      authEnabled.value = Boolean(data.auth_enabled)
      authenticated.value = Boolean(data.authenticated)
      currentUser.value = data.username || ''
    }
  } catch {
    // Keep login screen or show connection banner
  } finally {
    authChecked.value = true
  }
}

async function onLoggedIn(user) {
  authenticated.value = true
  currentUser.value = user
  lastConfigSig = ''
  await fetchAll()
  startPolling()
}

async function logout() {
  stopPolling()
  try {
    await fetch('/api/auth/logout', { method: 'POST' })
  } catch {
    // ignore
  }
  authenticated.value = false
  currentUser.value = ''
  status.value = null
  positions.value = []
  limits.value = []
  signals.value = []
  orders.value = []
}

function startPolling() {
  stopPolling()
  pollTimer = setInterval(() => {
    if (autoRefresh.value && authenticated.value) fetchAll()
  }, 3000)
}

function stopPolling() {
  clearInterval(pollTimer)
  pollTimer = null
}

async function fetchAll() {
  if (loading.value || !authenticated.value) return
  loading.value = true
  try {
    const [stRes, posRes, limRes, sigRes, ordRes] = await Promise.all([
      fetch('/api/status'),
      fetch('/api/positions'),
      fetch('/api/limits'),
      fetch('/api/signals?limit=100'),
      fetch('/api/orders?limit=100'),
    ])
    if (stRes.status === 401) {
      authenticated.value = false
      stopPolling()
      return
    }
    if (!stRes.ok) throw new Error(`HTTP ${stRes.status}`)
    status.value = await stRes.json()
    positions.value = (await posRes.json()) || []
    limits.value = (await limRes.json()) || []
    signals.value = (await sigRes.json()) || []
    orders.value = (await ordRes.json()) || []
    connError.value = ''
    lastSync.value = new Date().toLocaleTimeString('zh-CN', { hour12: false })

    if (status.value?.config) {
      const sig = configSignature(status.value.config)
      const editingInput = document.activeElement && document.activeElement.tagName === 'INPUT'
      if (sig !== lastConfigSig && !editingInput) {
        syncFormFromConfig(status.value.config)
        lastConfigSig = sig
      }
    }
  } catch (e) {
    connError.value = e.message || '连接后端失败'
  } finally {
    loading.value = false
  }
}

function configSignature(cfg) {
  return JSON.stringify([
    cfg.trading?.stop_loss_pct,
    cfg.trading?.take_profit_pct,
    cfg.trading?.pin?.tier1_order_usdt,
    cfg.trading?.pin?.tier2_order_usdt,
    cfg.trading?.pin?.max_negative_stars,
    cfg.risk?.max_single_order_usdt,
    cfg.trading?.daily_watchlist?.auto_limit_rise_pct,
    cfg.trading?.daily_watchlist?.volume_drop_order_usdt,
    cfg.trading?.eth?.unilateral_spread_usdt,
    cfg.trading?.eth?.order_qty_eth,
    cfg.trading?.eth?.manual_close_rise_spread_usdt,
    cfg.trading?.eth?.manual_close_limit_qty_eth,
  ])
}

function saveApiToken() {
  localStorage.setItem('fomo_api_token', apiToken.value.trim())
  showToast(apiToken.value.trim() ? '已保存本地 API Token' : '已清除本地 API Token')
}

function syncFormFromConfig(cfg) {
  formSL.value = cfg.trading?.stop_loss_pct ?? 2.5
  formTP.value = cfg.trading?.take_profit_pct ?? 0
  formTier1.value = cfg.trading?.pin?.tier1_order_usdt ?? 200
  formTier2.value = cfg.trading?.pin?.tier2_order_usdt ?? 400
  formNeg.value = cfg.trading?.pin?.max_negative_stars ?? -1
  formMaxOrder.value = cfg.risk?.max_single_order_usdt ?? 1000
  formLimitRise.value = cfg.trading?.daily_watchlist?.auto_limit_rise_pct ?? 15
  formVolDropUSDT.value = cfg.trading?.daily_watchlist?.volume_drop_order_usdt ?? 200
  formEthSpread.value = cfg.trading?.eth?.unilateral_spread_usdt ?? 100
  formEthQty.value = cfg.trading?.eth?.order_qty_eth ?? 10
  formEthLimitSpread.value = cfg.trading?.eth?.manual_close_rise_spread_usdt ?? 25
  formEthLimitQty.value = cfg.trading?.eth?.manual_close_limit_qty_eth ?? 2
}

async function sendCommand(cmd, silent = false) {
  const text = cmd.trim()
  if (!text) return ''
  try {
    const headers = { 'Content-Type': 'application/json' }
    if (apiToken.value.trim()) {
      headers['X-API-Token'] = apiToken.value.trim()
    }
    const res = await fetch('/api/command', {
      method: 'POST',
      headers,
      body: JSON.stringify({ command: text }),
    })
    const data = await res.json()
    if (res.status === 401) {
      authenticated.value = false
      stopPolling()
      showToast('登录已过期，请重新登录', true)
      return ''
    }
    if (!res.ok) throw new Error(data.error || `HTTP ${res.status}`)
    commandOutput.value = data.reply || '已执行'
    if (!silent) showToast(data.reply || '已执行')
    await fetchAll()
    if (status.value?.config && text.startsWith('/set')) {
      syncFormFromConfig(status.value.config)
    }
    return data.reply || ''
  } catch (e) {
    const msg = `指令失败: ${e.message}`
    commandOutput.value = msg
    showToast(msg, true)
    return ''
  }
}

async function requestLiveMode() {
  if (runMode.value === 'live') return
  const reply = await sendCommand('/mode live', true)
  if (!reply) return
  if (reply.includes('/mode live confirm')) {
    liveModal.value = { show: true, prompt: reply, code: '' }
  } else {
    showToast(reply, true)
  }
}

async function confirmLiveMode() {
  const code = liveModal.value.code.trim().toUpperCase()
  if (!code) return
  const reply = await sendCommand(`/mode live confirm ${code}`)
  if (reply && reply.includes('LIVE')) {
    liveModal.value.show = false
  }
}

const cfg = computed(() => status.value?.config || null)
const runMode = computed(() => (cfg.value?.run_mode || 'paper').toLowerCase())
const autoOrder = computed(() => Boolean(cfg.value?.auto_order))
const watchlist = computed(() => cfg.value?.trading?.daily_watchlist?.symbols || [])
const dailyLimitOn = computed(() => Boolean(cfg.value?.trading?.daily_watchlist?.auto_limit_tier2_enabled))
const volDropOn = computed(() => Boolean(cfg.value?.trading?.daily_watchlist?.volume_drop_short_enabled))
const ethOn = computed(() => Boolean(cfg.value?.trading?.eth?.enabled))
const ethLimitOn = computed(() => Boolean(cfg.value?.trading?.eth?.manual_close_limit_enabled))

const wsDelaySec = computed(() => {
  const raw = status.value?.last_ws_update
  if (!raw) return null
  const dt = new Date(raw).getTime()
  if (!dt || Number.isNaN(dt) || dt < 0) return null
  return Math.max(0, (Date.now() - dt) / 1000)
})

const wsState = computed(() => {
  if (connError.value) return { cls: 'err', label: 'API 断开' }
  const d = wsDelaySec.value
  if (d === null) return { cls: 'warn', label: '等待 WS' }
  if (d <= 5) return { cls: 'ok', label: `WS 正常 (${d.toFixed(1)}s)` }
  return { cls: 'warn', label: `WS 延迟 ${d.toFixed(1)}s` }
})

const readyPct = computed(() => {
  const t = status.value?.tracked_count || 0
  const r = status.value?.ready_20d || 0
  if (!t) return 0
  return Math.min(100, (r / t) * 100)
})

const winRate = computed(() => {
  const total = status.value?.daily_closed || 0
  const wins = status.value?.daily_wins || 0
  if (!total) return 0
  return (wins / total) * 100
})

const totalUnrealized = computed(() =>
  positions.value.reduce((acc, p) => acc + (p.unrealized_pnl || 0), 0)
)

const filteredSignals = computed(() => {
  const q = signalSearch.value.trim().toUpperCase()
  return signals.value
    .filter((s) => {
      if (q && !s.symbol.toUpperCase().includes(q)) return false
      if (signalFilter.value === 'pin') return s.signal_type?.startsWith('PIN_')
      if (signalFilter.value === 'phase2') return s.signal_type?.startsWith('ETH_') || s.signal_type === 'DAILY_VOL_DROP_SHORT'
      if (signalFilter.value === 'aux') return s.direction === 'WATCH'
      if (signalFilter.value === 'ordered') return s.action === 'ORDERED'
      if (signalFilter.value === 'paused') return s.action === 'PAUSED'
      return true
    })
    .map((s) => ({
      ...s,
      detail: parseDetail(s.detail_json),
    }))
})

function parseDetail(jsonStr) {
  if (!jsonStr) return null
  try {
    return JSON.parse(jsonStr)
  } catch {
    return null
  }
}

function toggleSignal(id) {
  expandedSignalId.value = expandedSignalId.value === id ? null : id
}

function fmtPx(p) {
  if (p === null || p === undefined || Number.isNaN(Number(p))) return '-'
  const n = Number(p)
  if (n >= 1000) return n.toFixed(2)
  if (n >= 10) return n.toFixed(4)
  if (n >= 1) return n.toFixed(5)
  return n.toFixed(7)
}

function fmtTime(raw) {
  if (!raw) return '-'
  const d = new Date(raw)
  if (Number.isNaN(d.getTime())) return raw
  return d.toLocaleString('zh-CN', {
    hour12: false,
    month: '2-digit',
    day: '2-digit',
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
  })
}

function fmtSigned(n, digits = 2) {
  const v = Number(n || 0)
  return `${v >= 0 ? '+' : ''}${v.toFixed(digits)}`
}

function actionBadge(action) {
  if (action === 'ORDERED') return { cls: 'green', label: '已下单' }
  if (action === 'PAUSED') return { cls: 'amber', label: '已暂停' }
  return { cls: 'gray', label: '仅观察' }
}

function sideBadge(side) {
  if (side === 'BUY') return { cls: 'green', label: '做多 BUY' }
  if (side === 'SELL') return { cls: 'red', label: '做空 SELL' }
  return { cls: 'blue', label: '观察 WATCH' }
}

async function addWatchSymbol() {
  const sym = newWatchSym.value.trim().toUpperCase()
  if (!sym) return
  await sendCommand(`/watch add ${sym}`)
  newWatchSym.value = ''
}

onMounted(async () => {
  await checkAuth()
  if (authenticated.value) {
    await fetchAll()
    startPolling()
  }
})

onUnmounted(() => {
  stopPolling()
  clearTimeout(toastTimer)
})
</script>

<template>
  <div v-if="!authChecked" class="login-page">
    <div class="muted">正在加载 FOMO 控制台...</div>
  </div>
  <LoginView v-else-if="authEnabled && !authenticated" @logged-in="onLoggedIn" />
  <div v-else class="app-shell">
    <!-- Top Header -->
    <header class="topbar">
      <div class="brand">
        <div class="brand-mark">F</div>
        <div>
          <div class="brand-title">FOMO 永续合约控制台</div>
          <div class="brand-sub">
            <span class="dot" :class="wsState.cls"></span>
            <span>{{ wsState.label }}</span>
            <span v-if="lastSync">· 同步 {{ lastSync }}</span>
            <span>· 双向持仓 (Hedge)</span>
          </div>
        </div>
      </div>

      <div class="topbar-controls">
        <div class="seg" title="切换运行模式">
          <button :class="{ active: runMode === 'paper' }" @click="sendCommand('/mode paper')">
            PAPER 模拟盘
          </button>
          <button :class="{ active: runMode === 'alert' }" @click="sendCommand('/mode alert')">
            ALERT 仅警报
          </button>
          <button
            :class="{ 'live-active': runMode === 'live' }"
            @click="requestLiveMode"
            title="切入 Binance 实盘（需配置 API Key 且二次确认）"
          >
            LIVE 实盘
          </button>
        </div>

        <button
          class="toggle-btn"
          :class="autoOrder ? 'on' : 'off'"
          @click="sendCommand(autoOrder ? '/auto off' : '/auto on')"
        >
          <span class="dot" :class="autoOrder ? 'ok' : ''"></span>
          自动下单: {{ autoOrder ? '开启' : '关闭' }}
        </button>

        <button class="ghost" @click="autoRefresh = !autoRefresh">
          {{ autoRefresh ? '⏸ 暂停刷新' : '▶ 自动刷新' }}
        </button>
        <button @click="fetchAll" :disabled="loading">刷新</button>
        <template v-if="authEnabled">
          <span class="user-pill">👤 {{ currentUser || 'admin' }}</span>
          <button class="ghost" @click="logout" title="退出当前登录">退出</button>
        </template>
      </div>
    </header>

    <!-- Connection / Live Warning Banners -->
    <div v-if="connError" class="panel" style="padding: 12px 16px; border-color: var(--red); color: var(--red);">
      无法连接到后端 API ({{ connError }})，请确认 <code>fomo.exe</code> 已启动并监听 <code>127.0.0.1:8080</code>。
    </div>
    <div v-if="runMode === 'live'" class="panel" style="padding: 10px 16px; border-color: var(--red); background: var(--red-bg); color: var(--red); font-weight: 600;">
      🔴 当前处于 LIVE 实盘交易模式（双向持仓）· 单笔硬上限 {{ cfg?.risk?.max_single_order_usdt ?? 1000 }} USDT · 默认止损 {{ cfg?.trading?.stop_loss_pct ?? 2.5 }}%
    </div>

    <!-- KPI Row -->
    <section class="kpi-grid">
      <div class="kpi-card">
        <div class="kpi-label">
          <span>跟踪合约 / 20日预热</span>
          <span class="mono">{{ readyPct.toFixed(0) }}%</span>
        </div>
        <div class="kpi-value mono">
          {{ status?.ready_20d ?? 0 }}
          <span class="muted" style="font-size: 14px; font-weight: 500;">/ {{ status?.tracked_count ?? 0 }}</span>
        </div>
        <div class="progress"><span :style="{ width: readyPct + '%' }"></span></div>
      </div>

      <div class="kpi-card">
        <div class="kpi-label">
          <span>当前持仓 / 活跃挂单</span>
          <span>上限 {{ cfg?.risk?.max_open_positions ?? 5 }}</span>
        </div>
        <div class="kpi-value mono">
          {{ positions.length }}
          <span class="muted" style="font-size: 14px; font-weight: 500;">仓 · {{ limits.length }} 挂单</span>
        </div>
        <div class="kpi-foot mono">
          浮动盈亏:
          <span :class="totalUnrealized >= 0 ? 'pos' : 'neg'">{{ fmtSigned(totalUnrealized) }} USDT</span>
        </div>
      </div>

      <div class="kpi-card">
        <div class="kpi-label">
          <span>今日已实现盈亏</span>
          <span class="muted">熔断 -{{ cfg?.risk?.daily_max_loss_usdt ?? 500 }}U</span>
        </div>
        <div class="kpi-value mono" :class="(status?.daily_pnl ?? 0) >= 0 ? 'pos' : 'neg'">
          {{ fmtSigned(status?.daily_pnl ?? 0) }}
          <span style="font-size: 13px; font-weight: 500;">USDT</span>
        </div>
        <div class="kpi-foot">模式: {{ runMode.toUpperCase() }} · 单笔上限 {{ cfg?.risk?.max_single_order_usdt ?? 1000 }}U</div>
      </div>

      <div class="kpi-card">
        <div class="kpi-label">
          <span>今日平仓 / 胜率</span>
          <span class="mono">{{ status?.daily_wins ?? 0 }} 胜</span>
        </div>
        <div class="kpi-value mono">
          {{ status?.daily_closed ?? 0 }}
          <span class="muted" style="font-size: 14px; font-weight: 500;">笔 · {{ winRate.toFixed(1) }}%</span>
        </div>
        <div class="kpi-foot mono">
          止损 {{ cfg?.trading?.stop_loss_pct ?? 2.5 }}% · 负星门槛 {{ cfg?.trading?.pin?.max_negative_stars ?? -1 }}
        </div>
      </div>

      <div class="kpi-card">
        <div class="kpi-label">
          <span>接针仓位档位</span>
          <span>{{ cfg?.trading?.sizing_mode === 'margin' ? '保证金' : '名义价值' }}</span>
        </div>
        <div class="kpi-value mono">
          {{ cfg?.trading?.pin?.tier1_order_usdt ?? 200 }}
          <span class="muted" style="font-size: 14px; font-weight: 500;">/ {{ cfg?.trading?.pin?.tier2_order_usdt ?? 400 }} U</span>
        </div>
        <div class="kpi-foot">8–25% / 25%+ · 高价币(&gt;30U) 1%起步</div>
      </div>
    </section>

    <!-- Main Tabbed Panel -->
    <section class="panel">
      <div class="tabs">
        <div class="tab-list">
          <button class="tab" :class="{ active: activeTab === 'signals' }" @click="activeTab = 'signals'">
            实时信号 <span class="tab-badge">{{ signals.length }}</span>
          </button>
          <button class="tab" :class="{ active: activeTab === 'positions' }" @click="activeTab = 'positions'">
            当前持仓 <span class="tab-badge">{{ positions.length }}</span>
          </button>
          <button class="tab" :class="{ active: activeTab === 'limits' }" @click="activeTab = 'limits'">
            活跃挂单 <span class="tab-badge">{{ limits.length }}</span>
          </button>
          <button class="tab" :class="{ active: activeTab === 'orders' }" @click="activeTab = 'orders'">
            历史订单 <span class="tab-badge">{{ orders.length }}</span>
          </button>
          <button class="tab" :class="{ active: activeTab === 'settings' }" @click="activeTab = 'settings'">
            参数与名单
          </button>
        </div>

        <div class="panel-tools" v-if="activeTab === 'signals'">
          <input v-model="signalSearch" placeholder="搜索币种如 AGT" style="width: 130px; padding: 4px 8px;" />
          <button class="chip" :class="{ active: signalFilter === 'all' }" @click="signalFilter = 'all'">全部</button>
          <button class="chip" :class="{ active: signalFilter === 'pin' }" @click="signalFilter = 'pin'">PIN 接针</button>
          <button class="chip" :class="{ active: signalFilter === 'phase2' }" @click="signalFilter = 'phase2'">ETH / 放量空</button>
          <button class="chip" :class="{ active: signalFilter === 'aux' }" @click="signalFilter = 'aux'">辅助雷达</button>
          <button class="chip" :class="{ active: signalFilter === 'ordered' }" @click="signalFilter = 'ordered'">已下单</button>
          <button class="chip" :class="{ active: signalFilter === 'paused' }" @click="signalFilter = 'paused'">已暂停</button>
        </div>

        <div class="panel-tools" v-if="activeTab === 'positions' && positions.length > 0">
          <button class="danger" @click="sendCommand('/closeall')">一键全平</button>
        </div>

        <div class="panel-tools" v-if="activeTab === 'limits' && limits.length > 0">
          <button class="danger" @click="sendCommand('/cancellimits')">全部撤单</button>
        </div>
      </div>

      <!-- TAB: Signals -->
      <div v-if="activeTab === 'signals'" class="table-wrap">
        <table v-if="filteredSignals.length > 0">
          <thead>
            <tr>
              <th>时间</th>
              <th>币种</th>
              <th>信号类型</th>
              <th>方向</th>
              <th>现价</th>
              <th>振幅</th>
              <th>观察星级 (+X/-Y)</th>
              <th>执行状态</th>
            </tr>
          </thead>
          <tbody>
            <template v-for="s in filteredSignals" :key="s.id">
              <tr class="clickable" @click="toggleSignal(s.id)">
                <td class="mono muted">{{ fmtTime(s.timestamp) }}</td>
                <td><strong>{{ s.symbol }}</strong></td>
                <td>
                  <span class="pill" :class="s.signal_type?.startsWith('PIN_') ? 'amber' : (s.direction === 'WATCH' ? 'blue' : 'red')">
                    {{ s.summary || s.signal_type }}
                  </span>
                </td>
                <td>
                  <span class="pill" :class="sideBadge(s.direction).cls">{{ sideBadge(s.direction).label }}</span>
                </td>
                <td class="mono">{{ fmtPx(s.price) }}</td>
                <td class="mono">{{ s.amplitude ? s.amplitude.toFixed(2) + '%' : '-' }}</td>
                <td class="stars">
                  <template v-if="s.signal_type?.startsWith('PIN_')">
                    <span class="pos">+{{ s.pos_stars }}</span>
                    <span class="muted"> / </span>
                    <span :class="s.neg_stars <= -2 ? 'neg' : 'muted'">{{ s.neg_stars }}</span>
                  </template>
                  <span v-else class="muted">-</span>
                </td>
                <td>
                  <span class="pill" :class="actionBadge(s.action).cls">{{ actionBadge(s.action).label }}</span>
                </td>
              </tr>
              <tr v-if="expandedSignalId === s.id" class="detail-row">
                <td colspan="8">
                  <template v-if="s.detail">
                    <div class="detail-grid">
                      <div class="detail-item">
                        <span class="detail-label">24h / 今日涨跌</span>
                        <span class="mono">
                          {{ fmtSigned(s.detail.change_24h_pct) }}% /
                          {{ fmtSigned(s.detail.today_change_pct) }}%
                        </span>
                      </div>
                      <div class="detail-item">
                        <span class="detail-label">针尖位置 / 成交重心</span>
                        <span class="mono">
                          {{ (s.detail.pin_tip_pos ?? 0).toFixed(3) }} /
                          {{ (s.detail.vol_center_pct ?? 0).toFixed(1) }}%
                        </span>
                      </div>
                      <div class="detail-item">
                        <span class="detail-label">20日高 / 低</span>
                        <span class="mono">
                          <template v-if="s.detail.has_20d_history">
                            {{ fmtPx(s.detail.high_20d) }} / {{ fmtPx(s.detail.low_20d) }}
                          </template>
                          <template v-else>历史预热中</template>
                        </span>
                      </div>
                      <div class="detail-item">
                        <span class="detail-label">30m 支撑 / 压力</span>
                        <span class="mono">
                          {{ s.detail.support_30m ? `${fmtPx(s.detail.support_30m.price)} (${s.detail.support_30m.confirmations}次)` : '暂无' }}
                          /
                          {{ s.detail.resistance_30m ? `${fmtPx(s.detail.resistance_30m.price)} (${s.detail.resistance_30m.confirmations}次)` : '暂无' }}
                        </span>
                      </div>
                      <div class="detail-item" v-if="s.detail.pause_reason">
                        <span class="detail-label">暂停原因</span>
                        <span style="color: var(--amber);">{{ s.detail.pause_reason }}</span>
                      </div>
                    </div>
                    <div
                      v-if="(s.detail.reasons?.length || 0) + (s.detail.hints?.length || 0) > 0"
                      class="reasons-list"
                    >
                      <div v-for="(r, idx) in s.detail.reasons" :key="'r' + idx">• {{ r }}</div>
                      <div v-for="(h, idx) in s.detail.hints" :key="'h' + idx" class="muted">ⓘ {{ h }}</div>
                    </div>
                  </template>
                  <div v-else class="muted">暂无详细信息</div>
                </td>
              </tr>
            </template>
          </tbody>
        </table>
        <div v-else class="empty">暂无符合条件的信号记录</div>
      </div>

      <!-- TAB: Positions -->
      <div v-if="activeTab === 'positions'" class="table-wrap">
        <table v-if="positions.length > 0">
          <thead>
            <tr>
              <th>币种</th>
              <th>方向 / 持仓</th>
              <th>策略</th>
              <th>开仓均价</th>
              <th>现价</th>
              <th>仓位 (USDT)</th>
              <th>止损价</th>
              <th>浮动盈亏</th>
              <th>开仓时间</th>
              <th>操作</th>
            </tr>
          </thead>
          <tbody>
            <tr v-for="p in positions" :key="p.order_id">
              <td>
                <strong>{{ p.symbol }}</strong>
                <span v-if="p.manual_close" class="pill amber" style="margin-left: 6px;">手动平仓</span>
              </td>
              <td>
                <span class="pill" :class="sideBadge(p.side).cls">{{ p.side }} · {{ p.position_side || (p.side === 'BUY' ? 'LONG' : 'SHORT') }}</span>
              </td>
              <td class="muted">{{ p.strategy }}</td>
              <td class="mono">{{ fmtPx(p.entry_price) }}</td>
              <td class="mono">{{ fmtPx(p.mark_price) }}</td>
              <td class="mono">{{ p.notional_usdt.toFixed(0) }}</td>
              <td class="mono neg">{{ fmtPx(p.stop_loss) }}</td>
              <td class="mono" :class="p.unrealized_pnl >= 0 ? 'pos' : 'neg'">
                {{ fmtSigned(p.unrealized_pnl) }} U ({{ fmtSigned(p.unrealized_pct) }}%)
              </td>
              <td class="mono muted">{{ fmtTime(p.opened_at) }}</td>
              <td>
                <button class="danger" style="padding: 4px 10px;" @click="sendCommand(`/close ${p.symbol}`)">
                  平仓
                </button>
              </td>
            </tr>
          </tbody>
        </table>
        <div v-else class="empty">当前无持仓</div>
      </div>

      <!-- TAB: Active Moving Limit Orders -->
      <div v-if="activeTab === 'limits'" class="table-wrap">
        <table v-if="limits.length > 0">
          <thead>
            <tr>
              <th>币种</th>
              <th>方向 / 持仓</th>
              <th>策略</th>
              <th>挂单价</th>
              <th>现价</th>
              <th>距现价</th>
              <th>数量</th>
              <th>名义价值 (U)</th>
              <th>刷新时间</th>
              <th>操作</th>
            </tr>
          </thead>
          <tbody>
            <tr v-for="lo in limits" :key="lo.order_id">
              <td>
                <strong>{{ lo.symbol }}</strong>
                <span v-if="lo.manual_close" class="pill amber" style="margin-left: 6px;">手动平仓</span>
              </td>
              <td><span class="pill" :class="sideBadge(lo.side).cls">{{ lo.side }} · {{ lo.position_side }}</span></td>
              <td class="muted">{{ lo.strategy }}</td>
              <td class="mono">{{ fmtPx(lo.price) }}</td>
              <td class="mono">{{ fmtPx(lo.mark_price) }}</td>
              <td class="mono" :class="lo.distance_pct >= 0 ? 'pos' : 'neg'">{{ fmtSigned(lo.distance_pct) }}%</td>
              <td class="mono">{{ Number(lo.quantity || 0).toFixed(4) }}</td>
              <td class="mono">{{ Number(lo.notional_usdt || 0).toFixed(0) }}</td>
              <td class="mono muted">{{ fmtTime(lo.updated_at) }}</td>
              <td>
                <button class="danger" style="padding: 4px 10px;" @click="sendCommand(`/cancellimit ${lo.symbol}`)">
                  撤单
                </button>
              </td>
            </tr>
          </tbody>
        </table>
        <div v-else class="empty">当前无活跃移动限价挂单（可在「参数与名单」中开启日K档位2或ETH移动挂单）</div>
      </div>

      <!-- TAB: Orders -->
      <div v-if="activeTab === 'orders'" class="table-wrap">
        <table v-if="orders.length > 0">
          <thead>
            <tr>
              <th>模式 / 状态</th>
              <th>币种</th>
              <th>方向</th>
              <th>策略</th>
              <th>开仓价</th>
              <th>平仓价</th>
              <th>仓位 (U)</th>
              <th>净盈亏 (U)</th>
              <th>手续费</th>
              <th>平仓原因</th>
              <th>开仓时间</th>
            </tr>
          </thead>
          <tbody>
            <tr v-for="o in orders" :key="o.order_id">
              <td>
                <span class="pill" :class="o.mode === 'live' ? 'red' : 'blue'" style="margin-right: 4px;">{{ (o.mode || 'paper').toUpperCase() }}</span>
                <span class="pill" :class="o.status === 'OPEN' ? 'amber' : 'gray'">{{ o.status }}</span>
              </td>
              <td><strong>{{ o.symbol }}</strong></td>
              <td><span class="pill" :class="sideBadge(o.side).cls">{{ o.side }}</span></td>
              <td class="muted">{{ o.strategy }}</td>
              <td class="mono">{{ fmtPx(o.entry_price) }}</td>
              <td class="mono">{{ o.close_price ? fmtPx(o.close_price) : '-' }}</td>
              <td class="mono">{{ o.notional_usdt.toFixed(0) }}</td>
              <td class="mono" :class="o.status === 'CLOSED' ? (o.realized_pnl >= 0 ? 'pos' : 'neg') : 'muted'">
                {{ o.status === 'CLOSED' ? fmtSigned(o.realized_pnl) : '-' }}
              </td>
              <td class="mono muted">{{ (o.fee_usdt || 0).toFixed(2) }}</td>
              <td class="muted">{{ o.close_reason || '-' }}</td>
              <td class="mono muted">{{ fmtTime(o.opened_at) }}</td>
            </tr>
          </tbody>
        </table>
        <div v-else class="empty">暂无历史订单记录</div>
      </div>

      <!-- TAB: Settings & Watchlist -->
      <div v-if="activeTab === 'settings'" class="settings-grid">
        <div class="card-box">
          <h3>基础交易与风控参数</h3>

          <div class="form-row">
            <label>默认硬止损 (%)</label>
            <div class="form-inputs">
              <input v-model="formSL" type="number" step="0.1" />
              <button @click="sendCommand(`/set sl ${formSL}`)">应用</button>
            </div>
          </div>

          <div class="form-row">
            <label>固定止盈 (%, 0=手动)</label>
            <div class="form-inputs">
              <input v-model="formTP" type="number" step="0.1" />
              <button @click="sendCommand(`/set tp ${formTP}`)">应用</button>
            </div>
          </div>

          <div class="form-row">
            <label>接针两档金额 (8-25% / 25%+)</label>
            <div class="form-inputs">
              <input v-model="formTier1" type="number" step="10" style="width: 72px;" />
              <input v-model="formTier2" type="number" step="10" style="width: 72px;" />
              <button @click="sendCommand(`/set pin ${formTier1} ${formTier2}`)">应用</button>
            </div>
          </div>

          <div class="form-row">
            <label>负星放行门槛</label>
            <div class="form-inputs">
              <input v-model="formNeg" type="number" step="1" max="0" />
              <button @click="sendCommand(`/set neg ${formNeg}`)">应用</button>
            </div>
          </div>

          <div class="form-row">
            <label>单笔下单硬上限 (USDT, 0=不限)</label>
            <div class="form-inputs">
              <input v-model="formMaxOrder" type="number" step="100" />
              <button @click="sendCommand(`/set maxorder ${formMaxOrder}`)">应用</button>
            </div>
          </div>

          <div class="form-row">
            <label>API Token (可选，仅存本机浏览器)</label>
            <div class="form-inputs">
              <input v-model="apiToken" type="password" placeholder="留空表示免密" style="width: 120px; text-align: left;" />
              <button @click="saveApiToken">保存</button>
            </div>
          </div>
        </div>

        <div class="card-box">
          <h3>自动移动挂单与二期策略</h3>

          <div class="form-row">
            <label>日K名单 · 档位2移动挂空 (+%)</label>
            <div class="form-inputs">
              <button
                class="toggle-btn"
                :class="dailyLimitOn ? 'on' : 'off'"
                @click="sendCommand(`/set limit ${dailyLimitOn ? 'off' : 'on'} ${formLimitRise}`)"
              >
                {{ dailyLimitOn ? '开' : '关' }}
              </button>
              <input v-model="formLimitRise" type="number" step="1" style="width: 64px;" />
              <button @click="sendCommand(`/set limit ${dailyLimitOn ? 'on' : 'off'} ${formLimitRise}`)">改幅</button>
            </div>
          </div>

          <div class="form-row">
            <label>日K · 5m放量下跌市价追空 (U)</label>
            <div class="form-inputs">
              <button
                class="toggle-btn"
                :class="volDropOn ? 'on' : 'off'"
                @click="sendCommand(`/set voldrop ${volDropOn ? 'off' : 'on'} ${formVolDropUSDT}`)"
              >
                {{ volDropOn ? '开' : '关' }}
              </button>
              <input v-model="formVolDropUSDT" type="number" step="10" style="width: 72px;" />
              <button @click="sendCommand(`/set voldrop ${volDropOn ? 'on' : 'off'} ${formVolDropUSDT}`)">应用</button>
            </div>
          </div>

          <div class="form-row">
            <label>ETH 5m单边价差逆势接针</label>
            <div class="form-inputs">
              <button
                class="toggle-btn"
                :class="ethOn ? 'on' : 'off'"
                @click="sendCommand(`/set eth_on ${ethOn ? 'off' : 'on'}`)"
              >
                {{ ethOn ? '开' : '关' }}
              </button>
              <input v-model="formEthSpread" type="number" step="5" style="width: 64px;" title="价差USDT" />
              <input v-model="formEthQty" type="number" step="0.5" style="width: 56px;" title="数量ETH" />
              <button @click="sendCommand(`/set eth ${formEthSpread} ${formEthQty}`)">应用</button>
            </div>
          </div>

          <div class="form-row">
            <label>ETH 手动平仓移动挂空 (+U / ETH)</label>
            <div class="form-inputs">
              <button
                class="toggle-btn"
                :class="ethLimitOn ? 'on' : 'off'"
                @click="sendCommand(`/set eth_limit ${ethLimitOn ? 'off' : 'on'} ${formEthLimitSpread} ${formEthLimitQty}`)"
              >
                {{ ethLimitOn ? '开' : '关' }}
              </button>
              <input v-model="formEthLimitSpread" type="number" step="1" style="width: 60px;" title="上涨价差USDT" />
              <input v-model="formEthLimitQty" type="number" step="0.5" style="width: 56px;" title="数量ETH" />
              <button @click="sendCommand(`/set eth_limit ${ethLimitOn ? 'on' : 'off'} ${formEthLimitSpread} ${formEthLimitQty}`)">应用</button>
            </div>
          </div>
        </div>

        <div class="card-box">
          <h3>日 K 监控名单 ({{ watchlist.length }})</h3>
          <div class="watch-tags">
            <span v-for="sym in watchlist" :key="sym" class="watch-tag">
              {{ sym }}
              <button title="移除" @click="sendCommand(`/watch del ${sym}`)">×</button>
            </span>
            <span v-if="!watchlist.length" class="muted">暂无监控币种</span>
          </div>
          <div class="cmd-box" style="margin-top: 4px;">
            <input
              v-model="newWatchSym"
              placeholder="输入币种，如 SOLUSDT 或 SOL"
              @keyup.enter="addWatchSymbol"
            />
            <button class="primary" @click="addWatchSymbol">添加</button>
          </div>
          <div class="muted" style="font-size: 11px;">
            新添加币种自动动态订阅 WS 并后台补拉历史，重启保留。
          </div>
        </div>

        <div class="card-box" style="grid-column: 1 / -1;">
          <h3>Bot 指令控制台</h3>
          <div class="cmd-box">
            <input
              v-model="rawCommand"
              class="mono"
              placeholder="输入指令，如 /status /limits /watchlist /positions /help"
              @keyup.enter="sendCommand(rawCommand, true)"
            />
            <button class="primary" @click="sendCommand(rawCommand, true)">发送</button>
          </div>
          <pre v-if="commandOutput" class="cmd-output">{{ commandOutput }}</pre>
        </div>
      </div>
    </section>

    <!-- Live Mode Confirmation Modal -->
    <div v-if="liveModal.show" class="modal-mask" @click.self="liveModal.show = false">
      <div class="modal-card">
        <h3>🔴 实盘模式二次确认 (Binance 双向持仓)</h3>
        <pre class="modal-pre">{{ liveModal.prompt }}</pre>
        <div class="cmd-box">
          <input
            v-model="liveModal.code"
            class="mono"
            placeholder="输入上方 4 位确认码 (如 A3F9)"
            @keyup.enter="confirmLiveMode"
          />
          <button class="danger" @click="confirmLiveMode">确认切入 LIVE</button>
        </div>
        <div class="modal-actions">
          <button @click="liveModal.show = false">取消</button>
        </div>
      </div>
    </div>

    <div v-if="toast.show" class="toast" :class="{ error: toast.error }">{{ toast.text }}</div>
  </div>
</template>
