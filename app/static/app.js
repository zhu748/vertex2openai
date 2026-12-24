/* =====================================================================
   agentplatform2api · Production Console Frontend (100% Offline, Zero CDN)
   ===================================================================== */
(function () {
  'use strict';

  const $ = (id) => document.getElementById(id);
  const T = window.AP2A_THEMES;

  const TAB_TITLES = {
    overview: '数据概览',
    channel: '通道与凭证',
    proxies: '代理管理',
    params: '模型参数',
    logs: '运行日志'
  };
  const TAB_ORDER = { overview: 0, channel: 1, proxies: 2, params: 3, logs: 4 };

  let currentTab = 'overview';
  let channelSubMode = 'config';
  let paramsSubMode = 'model';
  let logsSubMode = 'terminal';

  function getCurrentSceneKey() {
    if (currentTab === 'channel')
      return channelSubMode === 'test' ? 'channel-test' : 'channel-config';
    if (currentTab === 'params')
      return paramsSubMode === 'global' ? 'params-global' : 'params-model';
    if (currentTab === 'logs') return logsSubMode === 'terminal' ? 'logs-terminal' : 'logs-records';
    return 'overview';
  }

  const DATE_FMT = new Intl.DateTimeFormat('zh-CN', {
    month: '2-digit',
    day: '2-digit',
    hour: '2-digit',
    minute: '2-digit',
    hour12: false
  });
  const NUM_FMT = new Intl.NumberFormat('zh-CN');

  /* ── Shared Utilities ── */
  const escHtml = window.esc;

  function fmtNum(n) {
    return NUM_FMT.format(Number(n || 0));
  }

  function fmtTok(n) {
    const v = Number(n || 0);
    if (v >= 1e6) return (v / 1e6).toFixed(2) + 'M';
    if (v >= 1e3) return (v / 1e3).toFixed(1) + 'K';
    return String(v);
  }

  /* Error toasts stay until dismissed (WCAG 2.2.1); info toasts auto-dismiss cleanly */
  function showToast(msg, opts) {
    const host = $('toastHost');
    if (!host) return;
    const isErr = Boolean(opts && opts.type === 'error');
    const el = document.createElement('div');
    el.className = 'toast' + (isErr ? ' toast-error' : '');
    if (isErr) el.setAttribute('role', 'alert');

    const text = document.createElement('span');
    text.textContent = String(msg || '');
    el.appendChild(text);

    const dismiss = () => {
      el.classList.add('is-leaving');
      setTimeout(() => el.remove(), 170);
    };

    if (isErr) {
      const btn = document.createElement('button');
      btn.type = 'button';
      btn.className = 'toast-close';
      btn.setAttribute('aria-label', '关闭提示');
      btn.innerHTML = `<svg aria-hidden="true" viewBox="0 0 24 24" width="14" height="14" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><line x1="18" y1="6" x2="6" y2="18"/><line x1="6" y1="6" x2="18" y2="18"/></svg>`;
      btn.addEventListener('click', dismiss);
      el.appendChild(btn);
    }

    host.appendChild(el);
    const duration = typeof opts?.duration === 'number' ? opts.duration : isErr ? 0 : 2400;
    if (duration > 0) {
      setTimeout(dismiss, duration);
    }
  }

  /* Network Status Banner */
  let consecutiveNetErrors = 0;
  function markNetOk() {
    consecutiveNetErrors = 0;
    const b = $('netStatusBanner');
    if (b) b.classList.add('is-hidden');
  }
  function markNetFail(detail) {
    consecutiveNetErrors++;
    if (consecutiveNetErrors < 2) return;
    const b = $('netStatusBanner');
    const txt = $('netStatusText');
    if (txt) txt.textContent = detail || '连接后台服务失败，请检查服务进程与网络后重试。';
    if (b) b.classList.remove('is-hidden');
  }

  async function apiFetch(url, opts) {
    try {
      const r = await fetch(url, opts || {});
      if (r.status === 401) {
        location.href = '/';
        throw new Error('unauthorized');
      }
      markNetOk();
      return r;
    } catch (e) {
      if (!e || (e.name !== 'AbortError' && e.message !== 'unauthorized')) {
        markNetFail('无法连接后台接口，请确认服务正在运行后点击重试。');
      }
      throw e;
    }
  }

  function retryAllFetches() {
    markNetOk();
    fetchStats();
    fetchLive();
    fetchRecords();
    reloadConfiguration();
  }

  /* ── Reusable Destructive Confirm Dialog (Focus Restoration Included) ── */
  let confirmCallback = null;
  let confirmTriggerEl = null;

  function openConfirmModal(opts) {
    const dlg = $('confirmModal');
    if (!dlg) return;
    confirmTriggerEl =
      document.activeElement instanceof HTMLElement ? document.activeElement : null;
    confirmCallback = typeof opts.onConfirm === 'function' ? opts.onConfirm : null;
    if ($('confirmModalTitle')) $('confirmModalTitle').textContent = opts.title || '确认操作';
    if ($('confirmModalDesc')) $('confirmModalDesc').textContent = opts.desc || '';
    if ($('confirmOkBtn')) $('confirmOkBtn').textContent = opts.confirmLabel || '确认执行';
    if (typeof dlg.showModal === 'function') {
      if (!dlg.open) dlg.showModal();
    } else {
      dlg.classList.add('open');
    }
    if ($('confirmCancelBtn')) $('confirmCancelBtn').focus();
  }

  function closeConfirmModal() {
    confirmCallback = null;
    const dlg = $('confirmModal');
    if (dlg) {
      if (typeof dlg.close === 'function' && dlg.open) dlg.close();
      dlg.classList.remove('open');
    }
    if (confirmTriggerEl && document.contains(confirmTriggerEl)) {
      confirmTriggerEl.focus();
    }
    confirmTriggerEl = null;
  }

  async function runConfirmModalAction() {
    const fn = confirmCallback;
    closeConfirmModal();
    if (fn) await fn();
  }

  if ($('confirmModal')) {
    $('confirmModal').addEventListener('close', () => {
      confirmCallback = null;
      if (confirmTriggerEl && document.contains(confirmTriggerEl)) {
        confirmTriggerEl.focus();
      }
      confirmTriggerEl = null;
    });
  }

  /* =====================================================================
     1. THEME SYSTEM, AMBIENT FX PAUSE & OPTIONAL SFX
     ===================================================================== */
  let currentTheme = T.normalizeTheme(
    document.documentElement.getAttribute('data-theme') || T.resolveInitialTheme()
  );
  document.documentElement.setAttribute('data-theme', currentTheme);
  T.syncThemeColorMeta(currentTheme);

  let fxPaused = T.isFxPaused();
  function syncFxUi() {
    const pauseIcon = `<svg aria-hidden="true" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.75" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="9"/><path d="M10 9v6m4-6v6"/></svg>`;
    const playIcon = `<svg aria-hidden="true" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.75" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="9"/><polygon points="10 8 16 12 10 16 10 8"/></svg>`;
    const sBtn = $('sideFxBtn');
    if (sBtn) {
      const label = `氛围动效：${fxPaused ? '静' : '开'}`;
      sBtn.classList.toggle('sfx-on', fxPaused);
      sBtn.setAttribute('aria-pressed', fxPaused ? 'true' : 'false');
      sBtn.setAttribute('aria-label', label);
      sBtn.setAttribute('title', label);
      sBtn.innerHTML = `${fxPaused ? playIcon : pauseIcon}<span class="sr-only" id="sideFxText">${label}</span>`;
    }
    const mSheetBtn = $('mobSheetFxBtn');
    if (mSheetBtn) {
      const fxOn = !fxPaused;
      mSheetBtn.classList.toggle('is-on', fxOn);
      mSheetBtn.setAttribute('aria-pressed', fxPaused ? 'true' : 'false');
      mSheetBtn.innerHTML = `${fxPaused ? playIcon : pauseIcon}<span id="mobSheetFxText">氛围动效：${fxPaused ? '静' : '开'}</span>`;
    }
  }

  function toggleFxPaused() {
    fxPaused = T.applyFxPaused(!fxPaused);
    syncFxUi();
  }

  function renderThemePickers() {
    const sideEl = $('sideThemeGrid');
    if (sideEl)
      sideEl.innerHTML = T.renderThemePickerHtml(currentTheme, { layout: 'sidebar-compact' });
    const mobEl = $('mobThemeGrid');
    if (mobEl) mobEl.innerHTML = T.renderThemePickerHtml(currentTheme);
    const active = T.getThemeMeta(currentTheme);
    if ($('mobThemeName') && active) $('mobThemeName').textContent = active.name;
    if ($('mobThemeShort') && active)
      $('mobThemeShort').textContent = active.short || active.name.slice(0, 2);
    if ($('mobThemeOrb') && active)
      $('mobThemeOrb').className = `theme-swatch ${active.swatch} mob-theme-orb`;
    if ($('sideThemeDesc') && active) $('sideThemeDesc').textContent = active.name;
    T.renderThemeFx(currentTheme, { tab: getCurrentSceneKey() });
    T.renderHeroStages(currentTheme);
    window.AP2A_ICONS?.applyThemeIcons(currentTheme);
  }

  let mobSheetOpen = false;
  function openMobileThemeSheet() {
    const sheet = $('mobileThemeSheet');
    const scrim = $('mobSheetScrim');
    const btn = $('mobThemeBtn');
    if (!sheet) return;
    mobSheetOpen = true;
    sheet.classList.add('open');
    sheet.setAttribute('aria-hidden', 'false');
    if (scrim) scrim.classList.add('open');
    if (btn) btn.setAttribute('aria-expanded', 'true');
    document.body.classList.add('mob-sheet-open');
  }

  function closeMobileThemeSheet() {
    const sheet = $('mobileThemeSheet');
    const scrim = $('mobSheetScrim');
    const btn = $('mobThemeBtn');
    if (!sheet) return;
    mobSheetOpen = false;
    sheet.classList.remove('open');
    sheet.setAttribute('aria-hidden', 'true');
    if (scrim) scrim.classList.remove('open');
    if (btn) btn.setAttribute('aria-expanded', 'false');
    document.body.classList.remove('mob-sheet-open');
  }

  function toggleMobileThemeSheet() {
    if (mobSheetOpen) closeMobileThemeSheet();
    else openMobileThemeSheet();
  }

  function closeMobileThemePopover() {
    closeMobileThemeSheet();
  }

  document.addEventListener('keydown', (e) => {
    if (e.key === 'Escape' && mobSheetOpen) {
      closeMobileThemeSheet();
      if ($('mobThemeBtn')) $('mobThemeBtn').focus();
    }
  });

  const SFX_CLICK_SEL = "button, summary.record-head, .channel-choice, .log-line, [role='tab']";
  document.addEventListener(
    'pointerdown',
    (e) => {
      if (currentTheme !== 'glass-day' && currentTheme !== 'glass-night') return;
      if (fxPaused || window.matchMedia('(prefers-reduced-motion: reduce)').matches) return;
      const el = e.target.closest?.(SFX_CLICK_SEL);
      if (!el || el.disabled || e.button !== 0) return;
      let host = $('themeTapHost');
      if (!host) {
        host = document.createElement('div');
        host.id = 'themeTapHost';
        host.className = 'lg-tap-host';
        host.setAttribute('aria-hidden', 'true');
        document.body.appendChild(host);
      }
      while (host.childElementCount >= 6) host.firstElementChild.remove();
      const mode = currentTheme === 'glass-day' ? 'is-day' : 'is-night';
      for (const [effect, lifetime] of [
        ['ring', 600],
        ['wave', 800]
      ]) {
        const wave = document.createElement('span');
        wave.className = `lg-tap-${effect} ${mode}`;
        wave.style.left = `${e.clientX}px`;
        wave.style.top = `${e.clientY}px`;
        host.appendChild(wave);
        setTimeout(() => wave.remove(), lifetime);
      }
    },
    { passive: true }
  );
  document.addEventListener('click', (e) => {
    const el = e.target && e.target.closest ? e.target.closest(SFX_CLICK_SEL) : null;
    if (!el || el.disabled) return;
    if (
      el.id === 'sideSfxBtn' ||
      el.id === 'mobSheetSfxBtn' ||
      el.classList.contains('theme-card-3')
    )
      return;
    const kind = el.hasAttribute('data-tab')
      ? 'tab'
      : el.classList.contains('btn-primary')
        ? 'main'
        : 'light';
    window.consoleAudio?.play(currentTheme, kind);
  });
  document.addEventListener('change', (e) => {
    if (
      e.target &&
      e.target.matches &&
      e.target.matches(".switch input[type='checkbox'], select.field-select")
    ) {
      window.consoleAudio?.play(currentTheme, 'toggle');
    }
  });

  function setTheme(id, ev) {
    const norm = T.normalizeTheme(id);
    if (norm === currentTheme && document.documentElement.getAttribute('data-theme') === norm) {
      closeMobileThemePopover();
      return;
    }
    window.consoleAudio?.play(norm, 'theme');
    T.transitionTheme(norm, ev, (applied) => {
      currentTheme = applied;
      renderThemePickers();
      if (lastStatsPayload) renderOverview(lastStatsPayload);
      closeMobileThemePopover();
    });
  }

  /* =====================================================================
     2. OVERVIEW & LIVE STREAM X-RAY PULSE (6 DISTINCT DATA VIZ STYLES)
     ===================================================================== */
  let currentRange = 'today';
  let modelSort = 'calls';
  let showAllModels = false;
  let lastStatsPayload = null;
  let lastStatsSig = '';
  let overviewDirty = false;
  let lastLiveCount = 0;
  let liveLoading = false;
  const dismissedPulse = new Set();
  const liveActionPending = new Set();
  const statsPoll = window.createConsolePoll('概览', apiFetch);
  const livePoll = window.createConsolePoll('实时监控', apiFetch);
  let expandedStatsModel = '';
  let expandedStatsResponse = null;
  let modelDetailRequest = 0;

  function setRange(range, skipUrl) {
    currentRange = range === '7d' || range === 'all' ? range : 'today';
    expandedStatsResponse = null;
    if (expandedStatsModel) loadModelDetail(expandedStatsModel);
    lastStatsSig = '';
    document.querySelectorAll('[data-range]').forEach((b) => {
      const on = b.dataset.range === currentRange;
      b.classList.toggle('active', on);
      b.setAttribute('aria-pressed', on ? 'true' : 'false');
    });
    if (!skipUrl) syncUrlHash();
    fetchStats();
  }

  function setModelSort(sort) {
    modelSort = sort === 'tokens' ? 'tokens' : 'calls';
    document.querySelectorAll('[data-sort]').forEach((b) => {
      const on = b.dataset.sort === modelSort;
      b.classList.toggle('active', on);
      b.setAttribute('aria-pressed', on ? 'true' : 'false');
    });
    if (lastStatsPayload) renderModelStats(lastStatsPayload.models || []);
  }

  function toggleShowAllModels() {
    showAllModels = !showAllModels;
    if (lastStatsPayload) renderModelStats(lastStatsPayload.models || []);
  }

  function fetchStats() {
    if (currentTab !== 'overview') return Promise.resolve();
    const url = '/api/console/overview?range=' + encodeURIComponent(currentRange);
    return statsPoll.load(url, (d) => {
      window.requestMonitor?.summary(d.requests);
      const coverage = $('overviewCoverage');
      if (coverage)
        coverage.textContent =
          d.storage_available === false
            ? '历史存储不可用，当前显示进程统计'
            : d.dropped
              ? `SQLite 历史统计 · 有 ${fmtNum(d.dropped)} 条摘要未写入`
              : '已完成调用、用量和分模型趋势 · SQLite 历史统计';
      const uptimeH = (Number(d.uptime || 0) / 3600).toFixed(1);
      if ($('sideUptimeText')) $('sideUptimeText').textContent = `已运行 ${uptimeH} h`;
      if ($('mobUptimeText')) $('mobUptimeText').textContent = `服务已运行 ${uptimeH} h`;

      const sig = JSON.stringify([
        currentRange,
        d.total,
        d.success,
        d.retries,
        d.error,
        d.prompt_tokens,
        d.cached_tokens,
        d.completion_tokens,
        d.thought_tokens,
        d.output_tokens,
        d.records_version,
        d.models ? d.models.length : 0
      ]);
      if (sig !== lastStatsSig || (overviewDirty && currentTab === 'overview')) {
        if (currentTab === 'overview') {
          renderOverview(d);
          if (expandedStatsModel) loadModelDetail(expandedStatsModel);
          overviewDirty = false;
        } else {
          overviewDirty = true;
        }
      }
      lastStatsPayload = d;
      lastStatsSig = sig;
      if (
        isRecordsPollFailed() ||
        (typeof d.records_version === 'number' && d.records_version !== getRecordsVersion())
      ) {
        fetchRecords();
      }
    });
  }

  function renderOverview(d) {
    const total = Number(d.total || 0);
    const ok = Number(d.success || 0);
    const retry = Number(d.retries || 0);
    const err = Number(d.error || 0);
    const exReq = Number(d.express_requests || 0);
    const ckReq = Number(d.cookie_requests || 0);
    const uptimeH = (Number(d.uptime || 0) / 3600).toFixed(1);

    if ($('sideUptimeText')) $('sideUptimeText').textContent = `已运行 ${uptimeH} h`;

    const doneTotal = ok + err;
    const okRateNum = doneTotal > 0 ? (ok / doneTotal) * 100 : null;
    const okRateStr = okRateNum != null ? okRateNum.toFixed(1) : '—';

    $('kpiTotal').textContent = fmtNum(total);
    if (total > 0 && d.storage_available !== false) {
      const exPct = Math.round((exReq / total) * 100);
      const ckPct = Math.round((ckReq / total) * 100);
      $('kpiTotalSub').textContent = `Express ${exPct}% / Cookie ${ckPct}%`;
    } else {
      $('kpiTotalSub').textContent =
        d.storage_available === false ? '历史存储不可用 · 当前进程统计' : '等待发起请求';
    }
    $('kpiOk').textContent = fmtNum(ok);
    $('kpiOkSub').textContent = okRateNum != null ? `成功率 ${okRateStr}%` : '待命';
    $('kpiRetry').textContent = fmtNum(retry);
    $('kpiErr').textContent = fmtNum(err);
    const retryCard = $('kpiRetry') ? $('kpiRetry').closest('.kpi-card') : null;
    const errCard = $('kpiErr') ? $('kpiErr').closest('.kpi-card') : null;
    if (retryCard) retryCard.classList.toggle('is-zero-quiet', retry === 0);
    if (errCard) errCard.classList.toggle('is-zero-quiet', err === 0);

    /* Health Donut SVG — 6 Distinct Instrument Treatments */
    const cx = 64,
      cy = 64,
      r = 50,
      circ = 2 * Math.PI * r;
    const rawSegs = [
      { val: ok, color: 'var(--success)' },
      { val: err, color: 'var(--danger)' }
    ].filter((s) => s.val > 0);

    let arcsHtml = '';
    if (rawSegs.length > 0) {
      const sumVal = rawSegs.reduce((a, b) => a + b.val, 0);
      const gap = rawSegs.length > 1 ? 4 : 0;
      const usable = Math.max(10, circ - gap * rawSegs.length);
      const minArc = 10;
      let rawLens = rawSegs.map((s) => Math.max(minArc, (s.val / sumVal) * usable));
      const lenTotal = rawLens.reduce((a, b) => a + b, 0);
      rawLens = rawLens.map((l) => (l / lenTotal) * usable);

      let offset = 0;
      arcsHtml = rawSegs
        .map((s, idx) => {
          const len = rawLens[idx];
          const dashOffset = -(offset + gap / 2);
          offset += len + gap;
          return `<circle cx="${cx}" cy="${cy}" r="${r}" fill="none" stroke="${s.color}" stroke-width="10.5"
          stroke-dasharray="${len.toFixed(2)} ${circ.toFixed(2)}" stroke-dashoffset="${dashOffset.toFixed(2)}"
          stroke-linecap="butt" transform="rotate(-90 ${cx} ${cy})"/>`;
        })
        .join('');
    }

    let donutDecor = '';
    let donutOuter = '';
    if (currentTheme === 'star-night') {
      /* Pure cool silver + ice-cyan astrolabe reticle dial (ZERO gold) */
      donutDecor = `
        <circle cx="${cx}" cy="${cy}" r="60.5" fill="none" stroke="#c8dcf4" stroke-opacity="0.38" stroke-width="0.9" stroke-dasharray="2 5"/>
        <path d="M64 1v6M64 121v6M1 64h6M121 64h6" stroke="#7cd0ff" stroke-width="1.3" opacity="0.82"/>
        <circle cx="${cx}" cy="${cy}" r="39" fill="none" stroke="#7cd0ff" stroke-opacity="0.36" stroke-width="0.9" stroke-dasharray="1.5 4"/>
      `;
    } else if (currentTheme === 'pop-day') {
      donutOuter = `
        <circle cx="${cx}" cy="${cy}" r="56" fill="none" stroke="#1c192b" stroke-width="2"/>
        <circle cx="${cx}" cy="${cy}" r="44" fill="none" stroke="#1c192b" stroke-width="2"/>
      `;
    } else if (currentTheme === 'vinyl-night') {
      donutDecor = `
        <circle cx="${cx}" cy="${cy}" r="59.5" fill="none" stroke="#e5a738" stroke-opacity="0.30" stroke-width="1"/>
        <circle cx="${cx}" cy="${cy}" r="57" fill="none" stroke="#e5a738" stroke-opacity="0.16" stroke-width="0.7"/>
        <circle cx="${cx}" cy="${cy}" r="41" fill="none" stroke="#e5a738" stroke-opacity="0.24" stroke-width="0.9"/>
        <circle cx="${cx}" cy="${cy}" r="38" fill="none" stroke="#e5a738" stroke-opacity="0.36" stroke-width="0.8" stroke-dasharray="2 3"/>
      `;
    } else if (currentTheme === 'paper-day') {
      /* Minimal Xuan-paper ink-circle & single vermilion north dot */
      donutDecor = `
        <circle cx="${cx}" cy="${cy}" r="58.5" fill="none" stroke="#82725c" stroke-opacity="0.45" stroke-width="0.9"/>
        <circle cx="${cx}" cy="${cy}" r="40" fill="none" stroke="#1c644e" stroke-opacity="0.32" stroke-width="0.8" stroke-dasharray="2 4"/>
        <circle cx="64" cy="5.5" r="2.2" fill="#b0381a"/>
      `;
    } else if (currentTheme === 'lacquer-night') {
      /* Urushi maki-e fine double gold filament + crimson inner halo */
      donutDecor = `
        <circle cx="${cx}" cy="${cy}" r="59" fill="none" stroke="#d4af70" stroke-opacity="0.46" stroke-width="0.9"/>
        <circle cx="${cx}" cy="${cy}" r="56.5" fill="none" stroke="#e25a70" stroke-opacity="0.26" stroke-width="0.7"/>
        <circle cx="${cx}" cy="${cy}" r="39.5" fill="none" stroke="#d4af70" stroke-opacity="0.36" stroke-width="0.8"/>
      `;
    } else {
      donutDecor = `
        <circle cx="${cx}" cy="${cy}" r="58" fill="none" stroke="#38bdf8" stroke-opacity="0.28" stroke-width="1.4"/>
        <circle cx="${cx}" cy="${cy}" r="39.5" fill="none" stroke="#0068b8" stroke-opacity="0.22" stroke-width="1" stroke-dasharray="3 4"/>
      `;
    }

    const donutSvg = $('healthDonutSvg');
    donutSvg.setAttribute(
      'aria-label',
      okRateNum != null
        ? `服务成功率 ${okRateStr}%，正常 ${ok} 次，重试 ${retry} 次，异常 ${err} 次`
        : '服务待命，暂无请求统计'
    );
    donutSvg.innerHTML = `
      <circle cx="${cx}" cy="${cy}" r="${r}" fill="none" stroke="var(--track-bg)" stroke-width="10.5"/>
      ${donutDecor}
      ${arcsHtml}
      ${donutOuter}
    `;

    const hp = $('healthStatusPill');
    if (okRateNum == null) {
      $('donutPct').textContent = '—';
      $('donutSub').textContent = '待命';
      if (hp) {
        hp.textContent = '待命';
        hp.className = 'pill primary num';
      }
    } else {
      $('donutPct').textContent = `${okRateStr}%`;
      $('donutSub').textContent = '成功率';
      if (hp) {
        hp.textContent = (okRateNum >= 95 ? '健康 ' : '波动 ') + okRateStr + '%';
        hp.className = okRateNum >= 95 ? 'pill success num' : 'pill warning num';
      }
    }

    $('donutLegend').innerHTML = `
      <div class="donut-stat-cell">
        <span class="donut-stat-lbl"><i class="swatch-dot" style="background:var(--success)" aria-hidden="true"></i>正常</span>
        <strong class="donut-stat-val num">${fmtNum(ok)}</strong>
      </div>
      <div class="donut-stat-cell">
        <span class="donut-stat-lbl"><i class="swatch-dot" style="background:var(--warning)" aria-hidden="true"></i>重试次数</span>
        <strong class="donut-stat-val num">${fmtNum(retry)}</strong>
      </div>
      <div class="donut-stat-cell">
        <span class="donut-stat-lbl"><i class="swatch-dot" style="background:var(--danger)" aria-hidden="true"></i>异常</span>
        <strong class="donut-stat-val num">${fmtNum(err)}</strong>
      </div>
    `;

    /* 7-Day Trend SVG — 6 COMPLETELY DISTINCT VISUAL LANGUAGES */
    const spArr =
      Array.isArray(d.sparkline_7d) && d.sparkline_7d.length === 7
        ? d.sparkline_7d
        : [0, 0, 0, 0, 0, 0, 0].map((v, i) => ({ label: `D-${6 - i}`, total: v }));
    const pts = spArr.map((x) => Number(x.total || 0));
    const peak = Math.max(...pts);
    const padX = 12,
      w = 320,
      padTop = 9,
      padBot = 8,
      h = 64;

    let coords;
    if (peak <= 0) {
      coords = pts.map((_, i) => [padX + (i / (pts.length - 1)) * (w - padX * 2), h - padBot - 4]);
    } else {
      const minP = Math.min(...pts) * 0.72;
      const maxP = peak * 1.12;
      const spanP = Math.max(1, maxP - minP);
      coords = pts.map((v, i) => [
        padX + (i / (pts.length - 1)) * (w - padX * 2),
        h - padBot - ((v - minP) / spanP) * (h - padTop - padBot)
      ]);
    }

    function smoothPath(p) {
      let dStr = `M${p[0][0].toFixed(1)},${p[0][1].toFixed(1)}`;
      for (let i = 0; i < p.length - 1; i++) {
        const p0 = p[Math.max(0, i - 1)];
        const p1 = p[i];
        const p2 = p[i + 1];
        const p3 = p[Math.min(p.length - 1, i + 2)];
        const cp1x = p1[0] + (p2[0] - p0[0]) / 6;
        const cp1y = Math.min(h - padBot, Math.max(padTop, p1[1] + (p2[1] - p0[1]) / 6));
        const cp2x = p2[0] - (p3[0] - p1[0]) / 6;
        const cp2y = Math.min(h - padBot, Math.max(padTop, p2[1] - (p3[1] - p1[1]) / 6));
        dStr += ` C${cp1x.toFixed(1)},${cp1y.toFixed(1)} ${cp2x.toFixed(1)},${cp2y.toFixed(1)} ${p2[0].toFixed(1)},${p2[1].toFixed(1)}`;
      }
      return dStr;
    }

    const linePath = smoothPath(coords);
    const areaPath = `${linePath} L${coords[coords.length - 1][0].toFixed(1)},${h - 2} L${coords[0][0].toFixed(1)},${h - 2} Z`;
    $('sparkSummary').textContent = `峰值 ${fmtNum(peak)} / 日`;

    const sparkEl = $('sparkSvg');
    sparkEl.setAttribute(
      'aria-label',
      `近 7 天请求趋势，单日峰值 ${fmtNum(peak)} 次，今日 ${fmtNum(pts[6] || 0)} 次`
    );

    if (currentTheme === 'vinyl-night') {
      /* 1) Hi-Fi Analog Equalizer LED Bricks */
      const colW = 24,
        gapX = (w - padX * 2 - colW * pts.length) / (pts.length - 1);
      const maxBricks = 9,
        brickH = 4.2,
        brickGap = 1.8;
      let eqSvg = `<line x1="${padX}" y1="${h - 4}" x2="${w - padX}" y2="${h - 4}" stroke="#e5a738" stroke-opacity="0.26" stroke-width="1"/>`;
      pts.forEach((v, i) => {
        const bx = padX + i * (colW + gapX);
        const lit = peak > 0 ? Math.max(1, Math.round((v / peak) * maxBricks)) : 0;
        const title = `${escHtml(spArr[i].label || '')}：${fmtNum(v)} 次请求`;
        eqSvg += `<g><title>${title}</title>`;
        for (let b = 0; b < maxBricks; b++) {
          const by = h - 6 - (b + 1) * (brickH + brickGap);
          const isLit = b < lit;
          const fill = !isLit
            ? 'rgba(229,167,56,0.09)'
            : b >= maxBricks - 2
              ? '#ea775d'
              : i === pts.length - 1
                ? '#f5c463'
                : '#e5a738';
          eqSvg += `<rect x="${bx.toFixed(1)}" y="${by.toFixed(1)}" width="${colW}" height="${brickH}" rx="1" fill="${fill}"/>`;
        }
        eqSvg += `</g>`;
      });
      sparkEl.innerHTML = eqSvg;
    } else if (currentTheme === 'pop-day') {
      /* 2) Comic Hard-Outline Bar Chart with Offset Drop Shadow */
      const barW = 22,
        gapX = (w - padX * 2 - barW * pts.length) / (pts.length - 1);
      let popSvg = `<line x1="${padX}" y1="${h - 5}" x2="${w - padX}" y2="${h - 5}" stroke="#1c192b" stroke-width="2"/>`;
      pts.forEach((v, i) => {
        const bx = padX + i * (barW + gapX);
        const bh = peak > 0 ? Math.max(9, (v / peak) * (h - 16)) : 7;
        const by = h - 5 - bh;
        const isLast = i === pts.length - 1;
        const fill = isLast ? '#ffd43b' : i % 2 === 0 ? '#2450e3' : '#0c8f59';
        const title = `${escHtml(spArr[i].label || '')}：${fmtNum(v)} 次请求`;
        popSvg += `<g><title>${title}</title>
          <rect x="${(bx + 2.5).toFixed(1)}" y="${(by + 2).toFixed(1)}" width="${barW}" height="${bh.toFixed(1)}" rx="3" fill="#1c192b"/>
          <rect x="${bx.toFixed(1)}" y="${by.toFixed(1)}" width="${barW}" height="${bh.toFixed(1)}" rx="3" fill="${fill}" stroke="#1c192b" stroke-width="2"/>
        </g>`;
      });
      sparkEl.innerHTML = popSvg;
    } else if (currentTheme === 'paper-day') {
      /* 3) Xuan-Paper Bamboo-Slip Pillars + Vermilion Seal Cap (Paper-Day Exclusive!) */
      const barW = 14,
        gapX = (w - padX * 2 - barW * pts.length) / (pts.length - 1);
      let scSvg = `<defs><linearGradient id="slipGrad" x1="0" y1="0" x2="0" y2="1"><stop offset="0%" stop-color="#1c644e" stop-opacity="0.86"/><stop offset="100%" stop-color="#1c644e" stop-opacity="0.18"/></linearGradient></defs>
        <line x1="${padX}" y1="${h - 5}" x2="${w - padX}" y2="${h - 5}" stroke="#82725c" stroke-width="1"/>`;
      pts.forEach((v, i) => {
        const bx = padX + i * (barW + gapX);
        const bh = peak > 0 ? Math.max(8, (v / peak) * (h - 15)) : 6;
        const by = h - 5 - bh;
        const title = `${escHtml(spArr[i].label || '')}：${fmtNum(v)} 次请求`;
        scSvg += `<g><title>${title}</title>
          <rect x="${bx.toFixed(1)}" y="${by.toFixed(1)}" width="${barW}" height="${bh.toFixed(1)}" rx="1.5" fill="url(#slipGrad)"/>
          <rect x="${bx.toFixed(1)}" y="${by.toFixed(1)}" width="${barW}" height="3" rx="1" fill="${i === pts.length - 1 ? '#b0381a' : '#1c644e'}"/>
        </g>`;
      });
      sparkEl.innerHTML = scSvg;
    } else if (currentTheme === 'lacquer-night') {
      /* 4) Exclusive Maki-e Gilded Curve + Crimson Lacquer Wash (Completely Distinct from Paper-Day!) */
      sparkEl.innerHTML = `
        <defs>
          <linearGradient id="lacqWash" x1="0" y1="0" x2="0" y2="1">
            <stop offset="0%" stop-color="#e25a70" stop-opacity="0.34"/>
            <stop offset="100%" stop-color="#d4af70" stop-opacity="0.02"/>
          </linearGradient>
        </defs>
        <line x1="${padX}" y1="${h - 4}" x2="${w - padX}" y2="${h - 4}" stroke="#d4af70" stroke-opacity="0.28" stroke-width="1"/>
        <path d="${areaPath}" fill="url(#lacqWash)"/>
        <path d="${linePath}" fill="none" stroke="#d4af70" stroke-width="2" stroke-linecap="round"/>
        ${coords
          .map((p, i) => {
            const isLast = i === coords.length - 1;
            const title = `${escHtml(spArr[i].label || '')}：${fmtNum(pts[i])} 次请求`;
            return isLast
              ? `<circle cx="${p[0].toFixed(1)}" cy="${p[1].toFixed(1)}" r="6" fill="rgba(226,90,112,0.28)"/>
               <circle cx="${p[0].toFixed(1)}" cy="${p[1].toFixed(1)}" r="3.4" fill="#e25a70" stroke="#d4af70" stroke-width="1.3"><title>${title}</title></circle>`
              : `<circle cx="${p[0].toFixed(1)}" cy="${p[1].toFixed(1)}" r="2.4" fill="#191215" stroke="#d4af70" stroke-width="1.3"><title>${title}</title></circle>`;
          })
          .join('')}
      `;
    } else if (currentTheme === 'star-night') {
      /* 5) Pure Cool Silver & Ice-Cyan Constellation Polyline (ZERO Gold) */
      const polyPts = coords.map((p) => `${p[0].toFixed(1)},${p[1].toFixed(1)}`).join(' ');
      sparkEl.innerHTML = `
        <line x1="${padX}" y1="${(h / 2).toFixed(1)}" x2="${w - padX}" y2="${(h / 2).toFixed(1)}" stroke="#c8dcf4" stroke-opacity="0.16" stroke-width="1" stroke-dasharray="2 5"/>
        <polyline points="${polyPts}" fill="none" stroke="#a3e0ff" stroke-width="1.4" stroke-dasharray="3 3" opacity="0.78"/>
        ${coords
          .map((p, i) => {
            const isLast = i === coords.length - 1;
            const title = `${escHtml(spArr[i].label || '')}：${fmtNum(pts[i])} 次请求`;
            const col = i % 2 ? '#5eead4' : '#7cd0ff';
            return isLast
              ? `<circle cx="${p[0].toFixed(1)}" cy="${p[1].toFixed(1)}" r="8" fill="rgba(124,208,255,0.20)"/>
               <path d="M${p[0].toFixed(1)} ${(p[1] - 7).toFixed(1)}v14M${(p[0] - 7).toFixed(1)} ${p[1].toFixed(1)}h14" stroke="#e2eeff" stroke-width="1.1"/>
               <circle cx="${p[0].toFixed(1)}" cy="${p[1].toFixed(1)}" r="3.1" fill="#edf4ff"><title>${title}</title></circle>`
              : `<circle cx="${p[0].toFixed(1)}" cy="${p[1].toFixed(1)}" r="5" fill="${col}" opacity="0.18"/>
               <circle cx="${p[0].toFixed(1)}" cy="${p[1].toFixed(1)}" r="2.4" fill="${col}"><title>${title}</title></circle>`;
          })
          .join('')}
      `;
    } else {
      /* 6) Sky-Day: Glossy Soda Wave + Specular Bubble Nodes */
      sparkEl.innerHTML = `
        <defs>
          <linearGradient id="sparkGrad" x1="0" y1="0" x2="0" y2="1">
            <stop offset="0%" stop-color="#0088cc" stop-opacity="0.30"/>
            <stop offset="100%" stop-color="#0a9e80" stop-opacity="0.02"/>
          </linearGradient>
        </defs>
        <line x1="${padX}" y1="${(h / 2).toFixed(1)}" x2="${w - padX}" y2="${(h / 2).toFixed(1)}" stroke="var(--border)" stroke-width="1" stroke-dasharray="3 4"/>
        <path d="${areaPath}" fill="url(#sparkGrad)"/>
        <path d="${linePath}" fill="none" stroke="var(--primary)" stroke-width="2.3" stroke-linecap="round" stroke-linejoin="round"/>
        ${coords
          .map((p, i) => {
            const isLast = i === coords.length - 1;
            const title = `${escHtml(spArr[i].label || '')}：${fmtNum(pts[i])} 次请求`;
            return isLast
              ? `<circle cx="${p[0].toFixed(1)}" cy="${p[1].toFixed(1)}" r="6.5" fill="rgba(0,136,204,0.22)"/>
               <circle cx="${p[0].toFixed(1)}" cy="${p[1].toFixed(1)}" r="3.8" fill="#0068b8" stroke="#ffffff" stroke-width="1.6"><title>${title}</title></circle>
               <circle cx="${(p[0] - 1.2).toFixed(1)}" cy="${(p[1] - 1.2).toFixed(1)}" r="1" fill="#ffffff"/>`
              : `<circle cx="${p[0].toFixed(1)}" cy="${p[1].toFixed(1)}" r="3.2" fill="#e6f7ff" stroke="#0068b8" stroke-width="1.6"><title>${title}</title></circle>`;
          })
          .join('')}
      `;
    }

    /* Token & Implicit Prefix Cache Radar (GPU transform: scaleX) */
    const promptTk = Number(d.prompt_tokens || 0);
    const cachedTk = Number(d.cached_tokens || 0);
    const thoughtTk = Number(d.thought_tokens || 0);
    const outputTk = Number(
      d.output_tokens != null
        ? d.output_tokens
        : Math.max(0, Number(d.completion_tokens || 0) - thoughtTk)
    );
    const grandTotal = promptTk + thoughtTk + outputTk;
    const cacheRate = promptTk > 0 ? ((cachedTk / promptTk) * 100).toFixed(1) : '0.0';

    $('cacheHitBadge').innerHTML = `
      <svg aria-hidden="true" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><polygon points="13 2 3 14 12 14 11 22 21 10 12 10 13 2"/></svg>
      隐式缓存命中 ${cacheRate}%
    `;
    $('tokenGrandTotal').textContent = fmtTok(grandTotal);
    $('tokenCacheSaveHint').textContent =
      grandTotal > 0
        ? cachedTk > 0
          ? `隐式前缀缓存已命中 ${fmtTok(cachedTk)} 输入算力（占总输入 ${cacheRate}%）`
          : '当前周期暂未命中隐式前缀缓存'
        : '暂无算力消耗记录';

    const meters = [
      {
        name: '输入 Prompt 总量',
        val: fmtTok(promptTk),
        pct: grandTotal > 0 ? (promptTk / grandTotal) * 100 : 0,
        color: 'var(--primary)',
        extra: grandTotal > 0 ? `占比 ${((promptTk / grandTotal) * 100).toFixed(1)}%` : '0%'
      },
      {
        name: '隐式前缀缓存命中',
        val: fmtTok(cachedTk),
        pct: promptTk > 0 ? (cachedTk / promptTk) * 100 : 0,
        color: 'linear-gradient(90deg, var(--cache), var(--cache-glow))',
        extra: `命中输入 ${cacheRate}%`,
        badge: true
      },
      {
        name: '思考消耗（含隐性思考）',
        val: fmtTok(thoughtTk),
        pct: grandTotal > 0 ? (thoughtTk / grandTotal) * 100 : 0,
        color: 'var(--think)',
        extra: grandTotal > 0 ? `占比 ${((thoughtTk / grandTotal) * 100).toFixed(1)}%` : '0%'
      },
      {
        name: '可见正文输出',
        val: fmtTok(outputTk),
        pct: grandTotal > 0 ? (outputTk / grandTotal) * 100 : 0,
        color: 'var(--accent)',
        extra: grandTotal > 0 ? `占比 ${((outputTk / grandTotal) * 100).toFixed(1)}%` : '0%'
      }
    ];
    $('tokenRadarList').innerHTML = meters
      .map((m) => {
        const ratio = m.pct > 0 ? Math.min(1, Math.max(0.03, m.pct / 100)).toFixed(3) : '0';
        return `
        <div class="meter-item">
          <div class="meter-top">
            <span class="meter-name">
              <i class="swatch-dot" style="background:${m.badge ? 'var(--cache)' : m.color}" aria-hidden="true"></i>
              ${m.name}
            </span>
            <span class="meter-val num">
              <span>${m.val}</span>
              <span class="meter-extra">${m.extra}</span>
            </span>
          </div>
          <div class="meter-track">
            <div class="meter-fill" style="transform:scaleX(${ratio});background:${m.color};"></div>
          </div>
        </div>
      `;
      })
      .join('');

    renderModelStats(d.models || []);
  }

  function renderModelStats(rawList) {
    const list = Array.isArray(rawList) ? rawList.slice() : [];
    const box = $('modelStatsList');
    const expandWrap = $('modelExpandWrap');
    if (!list.length) {
      box.innerHTML = `<div class="empty-state" data-empty="models">
        <p>当前时间范围内暂无模型调用记录。发一次连通实测或接入客户端后，此处将自动展示各模型调用量、缓存占比与响应速度。</p>
        <button type="button" class="btn btn-ghost btn-sm" onclick="jumpToModelTest()">前往连通实测</button>
      </div>`;
      expandWrap.innerHTML = '';
      return;
    }
    list.sort((a, b) => {
      if (modelSort === 'calls') return b.calls - a.calls || b.total_tk - a.total_tk;
      return b.total_tk - a.total_tk || b.calls - a.calls;
    });
    const visible = showAllModels ? list : list.slice(0, 6);
    box.innerHTML = visible
      .map((m) => {
        const pTk = Number(m.prompt_tk || 0);
        const cTk = Number(m.cached_tk || 0);
        const thTk = Number(m.thought_tk || 0);
        const oTk = Number(m.output_tk || 0);
        const total = Math.max(0, Number(m.total_tk || pTk + thTk + oTk));
        const rateNum = m.calls > 0 ? (m.ok / m.calls) * 100 : 0;
        const rate = rateNum.toFixed(1);
        const rateCls = rateNum >= 97 ? 'success' : rateNum >= 90 ? 'warning' : 'danger';
        const inPct = total > 0 ? (pTk / total) * 100 : 0;
        const cacheInPromptPct = pTk > 0 ? (cTk / pTk) * 100 : 0;
        const thinkPct = total > 0 ? (thTk / total) * 100 : 0;
        const outPct = total > 0 ? (oTk / total) * 100 : 0;
        const ttftTxt = m.avg_ttft != null ? `${Number(m.avg_ttft).toFixed(2)}s` : '—';
        const tpsTxt = m.avg_tps != null ? `${Number(m.avg_tps).toFixed(1)} tok/s` : '—';
        return `
        <div class="model-insight-row">
        <div class="model-row">
          <div class="model-id">
            <button type="button" class="btn-ghost model-name mono" data-model-insight="${escHtml(m.model)}"
              aria-expanded="${expandedStatsModel === m.model}" translate="no" title="${escHtml(m.model)}">${escHtml(m.model)}</button>
            <div class="model-sub">${escHtml(m.channel || 'Express')} 通道 · 缓存 ${cacheInPromptPct.toFixed(0)}%</div>
          </div>
          <div class="model-calls num">
            <strong>${fmtNum(m.calls)} 次</strong>
            <span class="pill ${rateCls}">${rate}%</span>
          </div>
          <div class="stacked-bar-wrap">
            <div class="stacked-bar" title="输入 ${fmtTok(pTk)} (含缓存 ${fmtTok(cTk)}) / 思考 ${fmtTok(thTk)} / 正文 ${fmtTok(oTk)}">
              <div class="seg-in" style="width:${inPct.toFixed(1)}%">
                <div class="seg-cache-overlay" style="width:${cacheInPromptPct.toFixed(1)}%"></div>
              </div>
              <div class="seg-think" style="width:${thinkPct.toFixed(1)}%"></div>
              <div class="seg-out" style="width:${outPct.toFixed(1)}%"></div>
            </div>
            <div class="stacked-caption num">
              <span>入 ${fmtTok(pTk)}</span>
              <span class="text-primary-val">缓 ${fmtTok(cTk)}</span>
              <span>思 ${fmtTok(thTk)}</span>
              <span>出 ${fmtTok(oTk)}</span>
            </div>
          </div>
          <div class="model-perf num">
            <span class="perf-chip">首字 <strong>${ttftTxt}</strong></span>
            <span class="perf-chip">速度 <strong>${tpsTxt}</strong></span>
          </div>
          <div class="model-total num">${total > 0 ? fmtTok(total) : '—'}</div>
        </div>
        <div class="model-insight-panel" ${expandedStatsModel === m.model ? '' : 'hidden'}>
          ${expandedStatsModel === m.model ? modelDetailHtml() : ''}
        </div>
        </div>
      `;
      })
      .join('');

    if (list.length > 6) {
      expandWrap.innerHTML = `<button type="button" class="btn btn-ghost btn-sm" onclick="toggleShowAllModels()">${showAllModels ? '收起至前 6 项' : `展开全部 ${list.length} 个已调用模型`}</button>`;
    } else {
      expandWrap.innerHTML = '';
    }
  }

  function modelDetailHtml() {
    if (expandedStatsResponse === null)
      return '<p class="muted-note" role="status">正在读取模型调用记录…</p>';
    if (!expandedStatsResponse) return '<p class="muted-note">暂时无法读取模型调用记录。</p>';
    const { recent, success, error, retries } = expandedStatsResponse;
    return `<div class="model-insight">
      <p class="muted-note">成功 ${fmtNum(success)} · 失败 ${fmtNum(error)} · 重试 ${fmtNum(retries)}</p>
      <ul class="model-insight-history">${
        (recent || [])
          .map(
            (row) => `<li>
        <span class="mono">${escHtml(row.full_time || row.time || '')}</span>
        ${renderRecordFinishPill(row)}
        <span class="num">${Number(row.total_time || 0).toFixed(2)}s</span>
        <span class="num">${row.tps ? `${row.tps_approx ? '≈' : ''}${Number(row.tps).toFixed(1)} tok/s` : '—'}</span>
      </li>`
          )
          .join('') || '<li>该时间范围内暂无保留的调用明细。</li>'
      }</ul>
      <button type="button" class="btn btn-ghost btn-sm" data-model-records>查看此模型的调用记录</button>
    </div>`;
  }

  async function loadModelDetail(model) {
    const request = ++modelDetailRequest;
    let detail = false;
    try {
      const response = await apiFetch(
        `/api/stats/model/${encodeURIComponent(model)}?range=${currentRange}`
      );
      if (response.ok) detail = await response.json();
    } catch (e) {}
    if (request !== modelDetailRequest || expandedStatsModel !== model) return;
    expandedStatsResponse = detail;
    const panel = $('modelStatsList').querySelector('.model-insight-panel:not([hidden])');
    if (panel) panel.innerHTML = modelDetailHtml();
  }

  $('modelStatsList').addEventListener('click', (event) => {
    const button = event.target.closest('[data-model-insight]');
    if (button) {
      const model = button.dataset.modelInsight;
      const wasOpen = expandedStatsModel === model;
      for (const current of $('modelStatsList').querySelectorAll('[data-model-insight]')) {
        const open = !wasOpen && current === button;
        current.setAttribute('aria-expanded', open ? 'true' : 'false');
        const panel = current.closest('.model-insight-row').querySelector('.model-insight-panel');
        panel.hidden = !open;
        panel.innerHTML = '';
      }
      expandedStatsModel = wasOpen ? '' : model;
      expandedStatsResponse = null;
      if (!wasOpen) {
        button.closest('.model-insight-row').querySelector('.model-insight-panel').innerHTML =
          modelDetailHtml();
        loadModelDetail(model);
      }
    } else if (event.target.closest('[data-model-records]')) {
      setRecordModel(expandedStatsModel);
      $('recordSearch').value = '';
      setRecFilter('all', true);
      activate('logs', 'records');
    }
  });

  /* ── Real Live Stream X-Ray Polling & Abort ── */
  function updateAvatarMood(activeList) {
    const list = Array.isArray(activeList) ? activeList : [];
    const hasWarnOrErr = list.some(
      (it) => Number(it.retries || 0) > 0 || it.status === 'error' || it.status === 'trunc'
    );
    const hasRunning = list.some((it) => !it.finished);
    let mood = 'idle';
    let label = '429 娘 · 待命守护中';
    if (hasWarnOrErr) {
      mood = 'warn';
      label = '429 娘 · 检测到重试或异常波动';
    } else if (hasRunning) {
      mood = 'streaming';
      label = '429 娘 · 正在实时流式推理中';
    }
    if (document.body) document.body.setAttribute('data-avatar-mood', mood);
    document.querySelectorAll('.avatar-ring').forEach((el) => el.setAttribute('title', label));
  }

  async function fetchLive() {
    if (liveLoading) return;
    liveLoading = true;
    try {
      await livePoll.load('/api/live', (d) => {
        window.requestMonitor?.summary(d.summary);
        const active = Array.isArray(d.active) ? d.active : [];
        updateAvatarMood(active);
        renderLivePulse(active);
        const runningNow = active.filter((it) => !it.finished).length;
        if (lastLiveCount > 0 && runningNow === 0) {
          fetchStats();
          fetchRecords();
        }
        lastLiveCount = runningNow;
      });
    } finally {
      liveLoading = false;
    }
  }

  function renderLivePulse(active) {
    const wrap = $('pulseWrapper');
    const stack = $('pulseStack');
    const liveWave = $('mobLiveWave');
    const hasRunning = Array.isArray(active) && active.some((it) => !it.finished);
    if (liveWave) liveWave.classList.toggle('is-hidden', !hasRunning);
    if (!wrap || !stack) return;
    const currentIds = new Set(active.map((entry) => entry.req_id));
    for (const id of dismissedPulse) if (!currentIds.has(id)) dismissedPulse.delete(id);
    const cards = document.createElement('template');
    cards.innerHTML = active
      .filter((entry) => !dismissedPulse.has(entry.req_id))
      .map((it) => {
        const isFin = Boolean(it.finished);
        const st = it.status || (isFin ? 'ok' : 'running');
        const ph = it.phase || 'connecting';

        let s0Cls, s1Cls, s2Cls, s3Cls;
        if (isFin) {
          s0Cls = 'done';
          s1Cls = it.think_sec != null ? 'done' : '';
          s2Cls = st === 'ok' || st === 'trunc' || it.chars > 0 ? 'done' : '';
          s3Cls = st === 'error' ? 'err' : st === 'trunc' || st === 'cancelled' ? 'warn' : 'done';
        } else {
          s0Cls = ph === 'connecting' || ph === 'retrying' ? 'active' : 'done';
          s1Cls =
            ph === 'thinking' ? 'active' : ph === 'streaming' || ph === 'finishing' ? 'done' : '';
          s2Cls = ph === 'streaming' ? 'active' : ph === 'finishing' ? 'done' : '';
          s3Cls = ph === 'finishing' ? 'active' : '';
        }

        const s0Txt =
          !isFin && ph === 'retrying'
            ? escHtml(it.note || `重试第 ${it.retries} 次`)
            : it.conn_sec != null
              ? `${Number(it.conn_sec).toFixed(2)}s 完成`
              : isFin
                ? '已完成握手'
                : `连接中（${escHtml(it.cred_label)}）`;
        const s1Txt =
          it.think_sec != null
            ? `${!isFin && ph === 'thinking' ? '推理中' : '完成'} ${Number(it.think_sec).toFixed(1)}s`
            : isFin || ph === 'streaming'
              ? '无显式思考'
              : '等待中';
        const s2Txt =
          it.chars > 0
            ? `${fmtNum(it.chars)} 字${it.tps_est ? ` · ≈${it.tps_est} tok/s` : ''}`
            : isFin
              ? st === 'error'
                ? '未产出正文'
                : '已结束'
              : it.is_stream
                ? '等待正文首字'
                : '整包生成中';

        let s3Title = '4. 请求状态';
        let s3Txt = '处理中';
        if (isFin) {
          s3Title = '4. 完成状态';
          const frTxt = escHtml(
            st === 'ok' && (!it.finish_reason || /^stop$/i.test(it.finish_reason))
              ? '成功'
              : it.finish_reason || st.toUpperCase()
          );
          if (st === 'error') s3Txt = it.note ? `${frTxt} (${escHtml(it.note)})` : frTxt;
          else if (st === 'cancelled') s3Txt = escHtml(it.note || '请求已中止');
          else {
            const extras = [];
            if (it.cache_pct != null && Number(it.cache_pct) > 0)
              extras.push(`缓存 ${Number(it.cache_pct).toFixed(0)}%`);
            else if (it.sandbox_active) extras.push('尾窗守护');
            s3Txt = extras.length ? `${frTxt} (${extras.join(', ')})` : frTxt;
          }
        }

        const credText = it.project_id ? `${it.cred_label} (${it.project_id})` : it.cred_label;
        let cardCls = 'pulse-card';
        let headTitle = it.is_stream ? '正在处理流式请求' : '正在处理非流式请求';
        let statusBadge = it.sandbox_active ? `<span class="pill success">抗截断守护中</span>` : '';
        if (isFin) {
          cardCls += ' finished';
          if (st === 'error') {
            cardCls += ' finished-err';
            headTitle = '请求失败';
            statusBadge = `<span class="pill danger" translate="no">${escHtml(it.finish_reason || '失败')}</span>`;
          } else if (st === 'cancelled') {
            cardCls += ' finished-warn';
            headTitle = '请求已中止';
            statusBadge = `<span class="pill warning">已中止</span>`;
          } else if (st === 'trunc') {
            cardCls += ' finished-warn';
            headTitle = '请求已结束';
            statusBadge = `<span class="pill warning" translate="no">${escHtml(it.finish_reason || '达上限/截断')}</span>`;
          } else {
            headTitle = '请求已完成';
            statusBadge = `<span class="pill success" translate="no">${escHtml(
              it.finish_reason && !/^stop$/i.test(it.finish_reason) ? it.finish_reason : '成功'
            )}</span>`;
          }
        }

        const action = (name, label, style = 'btn-ghost') =>
          `<button type="button" class="btn ${style} btn-sm" data-live-action="${name}" ${liveActionPending.has(it.req_id) && name !== 'details' ? 'disabled' : ''}>${label}</button>`;
        const rightCtrl =
          action('details', '请求详情') +
          (it.can_retry ? action('retry', '提前重试') : '') +
          (it.can_abort ? action('abort', '中止', 'btn-danger-soft') : '') +
          (isFin ? action('dismiss', '收起') : '');

        return `
        <div class="${cardCls}" data-live-trace="${escHtml(it.req_id)}">
          <div class="pulse-top">
            <div class="pulse-id">
              <span class="live-dot" aria-hidden="true"></span>
              <span class="pulse-head-title">${headTitle}</span>
              <span class="pill primary mono" translate="no">${escHtml(it.model)}</span>
              <span class="pill pulse-cred-pill">${escHtml(credText)}</span>
              ${statusBadge}
              ${it.retries > 0 ? `<span class="pill warning">重试 ×${it.retries}</span>` : ''}
            </div>
            <div class="flex-row pulse-ctrl-row">${rightCtrl}</div>
          </div>
          <div class="pulse-steps">
            <div class="pulse-step ${s0Cls}">
              <div class="pulse-step-title">1. 选钥建连</div>
              <div class="pulse-step-meta num">${s0Txt}</div>
            </div>
            <div class="pulse-step ${s1Cls}">
              <div class="pulse-step-title">2. 深度思考</div>
              <div class="pulse-step-meta num">${s1Txt}</div>
            </div>
            <div class="pulse-step ${s2Cls}">
              <div class="pulse-step-title">3. 正文吐字</div>
              <div class="pulse-step-meta num">${s2Txt}</div>
            </div>
            <div class="pulse-step ${s3Cls}">
              <div class="pulse-step-title">${s3Title}</div>
              <div class="pulse-step-meta num">${s3Txt}</div>
            </div>
          </div>
        </div>
      `;
      })
      .join('');
    const previous = new Map(Array.from(stack.children, (node) => [node.dataset.liveTrace, node]));
    let cursor = stack.firstElementChild;
    for (const card of Array.from(cards.content.children)) {
      const id = card.dataset.liveTrace;
      const old = previous.get(id);
      previous.delete(id);
      const oldActions = old?.querySelector('.pulse-ctrl-row');
      const newActions = card.querySelector('.pulse-ctrl-row');
      const focused = old?.contains(document.activeElement);
      let next = old?.isEqualNode(card) ? old : card;
      if (focused && oldActions.innerHTML === newActions.innerHTML) {
        old.className = card.className;
        for (const selector of ['.pulse-id', '.pulse-steps']) {
          const current = old.querySelector(selector);
          const fresh = card.querySelector(selector);
          if (!current.isEqualNode(fresh)) current.replaceWith(fresh);
        }
        next = old;
      }
      if (old && next !== old && old === cursor) {
        old.replaceWith(next);
      } else {
        if (next !== cursor) stack.insertBefore(next, cursor);
        if (old && next !== old) old.remove();
      }
      cursor = next.nextElementSibling;
    }
    for (const card of previous.values()) card.remove();
    wrap.classList.toggle('open', stack.childElementCount > 0);
  }

  async function controlConsoleRequest(id, action, button) {
    if (liveActionPending.has(id)) return null;
    if (action === 'abort' && !confirm('中止此请求的上游生成？已交付的内容会保留。')) return null;
    liveActionPending.add(id);
    button.disabled = true;
    try {
      const r = await apiFetch('/api/live/' + encodeURIComponent(id) + '/' + action, {
        method: 'POST',
        signal: AbortSignal.timeout(10000)
      });
      if (!r.ok) throw new Error(await responseError(r, '请求状态已更新'));
      return action === 'abort' ? '已中止续传任务' : '已提前结束本地退避';
    } finally {
      liveActionPending.delete(id);
      button.disabled = false;
      fetchLive();
    }
  }

  $('pulseStack').addEventListener('click', async (event) => {
    const button = event.target.closest('[data-live-action]');
    if (!button) return;
    const card = button.closest('[data-live-trace]');
    const id = card.dataset.liveTrace;
    const action = button.dataset.liveAction;
    if (action === 'details') return window.requestMonitor.open(id);
    if (action === 'dismiss') {
      dismissedPulse.add(id);
      card.remove();
      $('pulseWrapper').classList.toggle('open', $('pulseStack').childElementCount > 0);
      return;
    }
    try {
      const message = await controlConsoleRequest(id, action, button);
      if (message) showToast(message);
    } catch (error) {
      showToast(error.message, { type: 'error' });
    }
  });

  function setChannelSub(sub, skipUrl, loadOptions = true) {
    channelSubMode = sub === 'test' ? 'test' : 'config';
    const isTest = channelSubMode === 'test';
    setSelected('subChanConfigBtn', !isTest);
    setSelected('subChanTestBtn', isTest);
    $('channelSubConfig').classList.toggle('is-hidden', isTest);
    $('channelSubTest').classList.toggle('is-hidden', !isTest);
    if (currentTab === 'channel' && typeof T?.setSceneTab === 'function')
      T.setSceneTab(getCurrentSceneKey());
    if (!skipUrl) syncUrlHash();
    if (isTest && loadOptions) loadLabOptions();
  }

  function setParamsSub(sub, skipUrl) {
    paramsSubMode = sub === 'global' ? 'global' : 'model';
    const global = paramsSubMode === 'global';
    setSelected('subParamModelBtn', !global);
    setSelected('subParamGlobalBtn', global);
    $('paramsSubModel').classList.toggle('is-hidden', global);
    $('paramsSubGlobal').classList.toggle('is-hidden', !global);
    updateView();
    if (!skipUrl) syncUrlHash();
  }

  /* =====================================================================
     5. CALL RECORDS & LIVE CONNECTIVITY LAB MODULES
     ===================================================================== */
  const {
    setRecFilter,
    resetRecordFilters,
    onRecordToggle,
    fetchRecords,
    clearCallRecords,
    setRecordModel,
    getRecordsVersion,
    isPollFailed: isRecordsPollFailed
  } = window.createConsoleRecords({
    $,
    escHtml,
    fmtNum,
    fmtTok,
    openConfirmModal,
    showToast,
    apiFetch
  });

  const {
    renderCredentialUsage,
    readCredentialTargets,
    loadLabOptions,
    onLabTargetChange,
    onLabModelChange,
    jumpToModelTest,
    setLabStream,
    toggleLabOptional,
    toggleLabThought,
    setLabView,
    scheduleLabInspect,
    openDataImageNewTab,
    runLabTest
  } = window.createConsoleLab({
    $,
    escHtml,
    fmtNum,
    apiFetch,
    showToast,
    switchTab,
    setChannelSub,
    getCurrentTab: () => currentTab,
    getChannelSubMode: () => channelSubMode,
    fetchStats,
    fetchRecords
  });

  function setSelected(id, selected) {
    const tab = $(id);
    tab.classList.toggle('active', selected);
    tab.setAttribute('aria-selected', String(selected));
    tab.tabIndex = selected ? 0 : -1;
  }

  function setLogsSub(sub, skipUrl) {
    logsSubMode = sub === 'requests' || sub === 'records' ? sub : 'terminal';
    const panels = [
      ['records', 'logsSubRecBtn', 'logsSubRecords'],
      ['terminal', 'logsSubTermBtn', 'logsSubTerminal'],
      ['requests', 'logsSubReqBtn', 'logsSubRequests']
    ];
    for (const [mode, button, panel] of panels) {
      const active = logsSubMode === mode;
      setSelected(button, active);
      $(panel).classList.toggle('is-hidden', !active);
    }
    updateView();
    if (logsSubMode === 'records') fetchRecords();
    if (!skipUrl) syncUrlHash();
  }

  /* =====================================================================
     7. NAVIGATION, URL HASH SYNC, APG KEYBOARD TABS & BOOTSTRAP
     ===================================================================== */
  function syncUrlHash() {
    const parts = [currentTab];
    if (currentTab === 'channel' && channelSubMode !== 'config') parts.push(channelSubMode);
    else if (currentTab === 'params' && paramsSubMode !== 'model') parts.push(paramsSubMode);
    else if (currentTab === 'logs' && logsSubMode !== 'terminal') parts.push(logsSubMode);
    const qs = new URLSearchParams();
    if (currentTab === 'overview' && currentRange !== 'today') qs.set('range', currentRange);
    const scope = $('model-sel').value;
    if (currentTab === 'params' && paramsSubMode === 'model' && scope && scope !== '__global__') {
      qs.set('scope', scope);
    }
    const nextHash = '#' + parts.join('/') + (qs.toString() ? '?' + qs.toString() : '');
    if (location.hash !== nextHash) {
      try {
        history.replaceState(null, '', nextHash);
      } catch (e) {}
    }
  }

  const scrollPositions = new Map();
  let pendingModelScope = '';
  function consumeConsoleModelScope() {
    const requested = pendingModelScope;
    pendingModelScope = '';
    return requested;
  }

  function applyStateFromHash() {
    const raw = location.hash.slice(1);
    const queryAt = raw.indexOf('?');
    const rawPath = queryAt < 0 ? raw : raw.slice(0, queryAt);
    const query = new URLSearchParams(queryAt < 0 ? '' : raw.slice(queryAt + 1));
    let path;
    try {
      path = decodeURIComponent(rawPath);
    } catch {
      path = '';
    }
    if (path === 'main-content' || path === 'mainContent') return;
    const anchor = $(path);
    const view = anchor?.closest('.view')?.id.slice(5);
    const [tab, sub] = path.split('/');
    pendingModelScope = '';
    if (tab === 'runtime' || view === 'runtime') {
      activate('params', 'global', true);
    } else if (tab === 'requests' || view === 'requests') {
      activate('logs', 'requests', true);
    } else {
      const target = Object.hasOwn(TAB_TITLES, tab) ? tab : view || 'overview';
      activate(target, sub, true);
      const range = query.get('range');
      if (target === 'overview' && range) setRange(range, true);
      const scope = query.get('scope');
      if (target === 'params' && scope) {
        const select = $('model-sel');
        if ([...select.options].some((option) => option.value === scope)) {
          select.value = scope;
          select.dispatchEvent(new Event('change'));
        } else if (!window.capabilitiesLoaded) {
          pendingModelScope = scope;
        }
      }
    }
    if (anchor && view) requestAnimationFrame(() => anchor.scrollIntoView({ block: 'start' }));
  }

  function updateView() {
    const view =
      currentTab === 'params' && paramsSubMode === 'global'
        ? 'runtime'
        : currentTab === 'logs' && logsSubMode === 'requests'
          ? 'requests'
          : currentTab;
    const before = document.body.dataset.view;
    if (before && before !== view) scrollPositions.set(before, window.scrollY);
    document.body.dataset.view = view;
    const mobileNav = $('mobile-nav');
    if (mobileNav) mobileNav.value = view;
    $('view-overview').classList.toggle('hidden', view !== 'overview');
    $('view-requests').classList.toggle('hidden', view !== 'requests');
    $('view-logs').classList.toggle('hidden', view !== 'logs');
    $('view-runtime').classList.toggle('hidden', view !== 'runtime');
    $('view-params').classList.toggle('hidden', view !== 'params');
    $('view-channel').classList.toggle('hidden', view !== 'channel');
    $('view-proxies')?.classList.toggle('hidden', view !== 'proxies');
    if (view === 'proxies') window.proxyPool?.refresh();
    window.consoleForms?.layout();
    if (view === 'overview') queueMicrotask(fetchRecentMetrics);
    if (view === 'requests') window.requestMonitor?.refresh();
    if (view === 'logs') window.consoleLogs?.onShow();
    if (view === 'channel' && before !== view && channelSubMode === 'config')
      readCredentialTargets().catch(() => {});
    T?.setSceneTab?.(getCurrentSceneKey());
    if (view !== before)
      window.scrollTo({ top: scrollPositions.get(view) || 0, behavior: 'instant' });
  }

  function activate(tab, sub, skipUrl) {
    const previous = currentTab;
    currentTab = tab;
    document.title = `${TAB_TITLES[tab]} · agentplatform2api`;
    document.querySelectorAll('.tab-panel').forEach((panel) => {
      const active = panel.id === 'panel-' + tab;
      panel.classList.toggle('active', active);
      if (active && previous !== tab) {
        const direction =
          TAB_ORDER[tab] >= TAB_ORDER[previous] ? 'tab-enter-forward' : 'tab-enter-backward';
        panel.classList.add(direction, 'tab-animate-items');
        setTimeout(() => panel.classList.remove(direction, 'tab-animate-items'), 420);
      }
    });
    document.querySelectorAll('[data-tab]').forEach((button) => {
      const active = button.dataset.tab === tab;
      button.classList.toggle('active', active);
      if (button.getAttribute('role') === 'tab') {
        button.setAttribute('aria-selected', String(active));
        button.tabIndex = active ? 0 : -1;
      }
      if (active) button.setAttribute('aria-current', 'page');
      else button.removeAttribute('aria-current');
    });
    const mobileNav = document.querySelector('.mobile-bottom-nav');
    mobileNav?.style.setProperty('--mob-tab-idx', String(TAB_ORDER[tab]));
    const droplet = $('mobNavDroplet');
    if (
      droplet &&
      previous !== tab &&
      !fxPaused &&
      (currentTheme === 'glass-day' || currentTheme === 'glass-night') &&
      !window.matchMedia('(prefers-reduced-motion: reduce)').matches
    ) {
      droplet.classList.remove('is-morphing');
      void droplet.offsetWidth;
      droplet.classList.add('is-morphing');
    }
    if (tab === 'params' && sub) setParamsSub(sub, true);
    else if (tab === 'logs' && sub) setLogsSub(sub, true);
    else {
      // Params and Logs already update the view in their subtab setters.
      if (tab === 'channel' && sub) setChannelSub(sub, true);
      updateView();
    }
    if (!skipUrl) syncUrlHash();
    if (tab === 'overview' && overviewDirty && lastStatsPayload) {
      renderOverview(lastStatsPayload);
      overviewDirty = false;
    }
    if (tab === 'overview' && previous !== tab) fetchStats();
  }

  function switchTab(tab, updateHash = true) {
    if (tab === 'runtime') activate('params', 'global', !updateHash);
    else if (tab === 'requests') activate('logs', 'requests', !updateHash);
    else if (Object.hasOwn(TAB_TITLES, tab))
      activate(tab, tab === 'logs' ? 'terminal' : tab === 'params' ? 'model' : null, !updateHash);
  }
  $('model-sel').addEventListener('change', () => {
    pendingModelScope = '';
    const id = location.hash.slice(1).split('?')[0];
    if (id === 'params' || id === 'params/model') syncUrlHash();
  });

  /* ARIA APG Arrow-Key Support for All [role="tablist"] Groups */
  function initTablistKeyboard() {
    document.querySelectorAll('[role="tablist"]').forEach((list) => {
      list.addEventListener('keydown', (e) => {
        if (e.defaultPrevented) return;
        const tabs = Array.from(list.querySelectorAll('[role="tab"]'));
        const idx = tabs.indexOf(document.activeElement);
        if (idx < 0) return;
        let next = -1;
        if (e.key === 'ArrowRight') next = (idx + 1) % tabs.length;
        else if (e.key === 'ArrowLeft') next = (idx - 1 + tabs.length) % tabs.length;
        else if (e.key === 'Home') next = 0;
        else if (e.key === 'End') next = tabs.length - 1;
        if (next >= 0) {
          e.preventDefault();
          tabs[next].focus();
          tabs[next].click();
        }
      });
    });
  }

  document.querySelectorAll('[data-tab]').forEach((btn) => {
    btn.addEventListener('click', () => switchTab(btn.dataset.tab));
  });

  window.addEventListener('hashchange', applyStateFromHash);

  async function copyEndpoint() {
    const url = window.location.origin + '/v1';
    try {
      await navigator.clipboard.writeText(url);
      showToast('已复制接口地址：' + url);
    } catch (e) {
      showToast('接口地址：' + url);
    }
  }
  if ($('sideCopyBtn')) $('sideCopyBtn').addEventListener('click', copyEndpoint);
  if ($('mobCopyBtn')) $('mobCopyBtn').addEventListener('click', copyEndpoint);

  const navigateHash = applyStateFromHash;
  Object.assign(window, {
    showToast,
    retryAllFetches,
    openConfirmModal,
    closeConfirmModal,
    runConfirmModalAction,
    toggleFxPaused,
    openMobileThemeSheet,
    closeMobileThemeSheet,
    toggleMobileThemeSheet,
    setTheme,
    setRange,
    setModelSort,
    toggleShowAllModels,
    controlConsoleRequest,
    setChannelSub,
    renderCredentialUsage,
    setParamsSub,
    onLabTargetChange,
    onLabModelChange,
    jumpToModelTest,
    setLabStream,
    toggleLabOptional,
    toggleLabThought,
    setLabView,
    openDataImageNewTab,
    runLabTest,
    setLogsSub,
    setRecFilter,
    resetRecordFilters,
    onRecordToggle,
    clearCallRecords,
    consumeConsoleModelScope,
    switchTab,
    fetchStats,
    navigateHash
  });
  window.refreshLabInspector = scheduleLabInspect;

  /* ── Bootstrap ── */
  syncFxUi();
  initTablistKeyboard();
  renderThemePickers();
  applyStateFromHash();
  fetchStats();
  fetchLive();
  fetchRecords();

  setInterval(() => {
    if (!document.hidden) fetchStats();
  }, 4000);
  setInterval(() => {
    if (!document.hidden) fetchLive();
  }, 1200);
  document.addEventListener('visibilitychange', () => {
    if (!document.hidden) {
      fetchLive();
      fetchStats();
    }
  });
})();
