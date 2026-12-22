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
  function escHtml(s) {
    return String(s == null ? '' : s)
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;')
      .replace(/'/g, '&#39;');
  }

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
  window.showToast = showToast;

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

  window.retryAllFetches = function () {
    markNetOk();
    fetchStats();
    fetchLive();
    fetchRecords();
    reloadConfiguration();
  };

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
  window.openConfirmModal = openConfirmModal;

  window.closeConfirmModal = function () {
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
  };

  window.runConfirmModalAction = async function () {
    const fn = confirmCallback;
    window.closeConfirmModal();
    if (fn) await fn();
  };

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

  window.toggleFxPaused = function () {
    fxPaused = T.applyFxPaused(!fxPaused);
    syncFxUi();
  };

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
  window.openMobileThemeSheet = function () {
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
  };

  window.closeMobileThemeSheet = function () {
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
  };

  window.toggleMobileThemeSheet = function () {
    if (mobSheetOpen) window.closeMobileThemeSheet();
    else window.openMobileThemeSheet();
  };

  function closeMobileThemePopover() {
    window.closeMobileThemeSheet();
  }

  document.addEventListener('keydown', (e) => {
    if (e.key === 'Escape' && mobSheetOpen) {
      window.closeMobileThemeSheet();
      if ($('mobThemeBtn')) $('mobThemeBtn').focus();
    }
  });

  /* ── Studio-Grade Zero-Asset Web Audio Foley & Acoustic SFX (Default OFF) ── */
  let sfxEnabled = false;
  try {
    sfxEnabled = localStorage.getItem('ap2a_sfx') === '1';
  } catch (e) {}
  let audioCtx = null;
  let audioMaster = null;
  let noiseBuf = null;

  function ensureAudioGraph() {
    const AC = window.AudioContext || window.webkitAudioContext;
    if (!AC) return false;
    if (!audioCtx) {
      audioCtx = new AC();
      const comp = audioCtx.createDynamicsCompressor();
      comp.threshold.value = -16;
      comp.knee.value = 18;
      comp.ratio.value = 4;
      comp.attack.value = 0.003;
      comp.release.value = 0.12;
      const gain = audioCtx.createGain();
      gain.gain.value = 0.85;
      comp.connect(gain);
      gain.connect(audioCtx.destination);
      audioMaster = comp;

      const len = Math.floor(audioCtx.sampleRate * 0.25);
      noiseBuf = audioCtx.createBuffer(1, len, audioCtx.sampleRate);
      const data = noiseBuf.getChannelData(0);
      for (let i = 0; i < len; i++) data[i] = Math.random() * 2 - 1;
    }
    return true;
  }

  function syncSfxUi() {
    const onIcon = `<svg aria-hidden="true" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.75" stroke-linecap="round" stroke-linejoin="round"><polygon points="11 5 6 9 2 9 2 15 6 15 11 19 11 5"/><path d="M15.54 8.46a5 5 0 0 1 0 7.07"/><path d="M19.07 4.93a10 10 0 0 1 0 14.14"/></svg>`;
    const offIcon = `<svg aria-hidden="true" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.75" stroke-linecap="round" stroke-linejoin="round"><polygon points="11 5 6 9 2 9 2 15 6 15 11 19 11 5"/><line x1="23" y1="9" x2="17" y2="15"/><line x1="17" y1="9" x2="23" y2="15"/></svg>`;
    const sBtn = $('sideSfxBtn');
    if (sBtn) {
      const label = `触控音效：${sfxEnabled ? '开' : '关'}`;
      sBtn.classList.toggle('sfx-on', sfxEnabled);
      sBtn.setAttribute('aria-pressed', sfxEnabled ? 'true' : 'false');
      sBtn.setAttribute('aria-label', label);
      sBtn.setAttribute('title', label);
      sBtn.innerHTML = `${sfxEnabled ? onIcon : offIcon}<span class="sr-only" id="sideSfxText">${label}</span>`;
    }
    const mSheetSfx = $('mobSheetSfxBtn');
    if (mSheetSfx) {
      mSheetSfx.classList.toggle('is-on', sfxEnabled);
      mSheetSfx.setAttribute('aria-pressed', sfxEnabled ? 'true' : 'false');
      mSheetSfx.innerHTML = `${sfxEnabled ? onIcon : offIcon}<span id="mobSheetSfxText">触控音效：${sfxEnabled ? '开' : '关'}</span>`;
    }
  }

  function playThemeSfx(themeId, kind) {
    if (!sfxEnabled) return;
    if (!ensureAudioGraph()) return;
    try {
      const emit = () => {
        const now = audioCtx.currentTime;
        const th = themeId || currentTheme;
        const k = kind || 'light';

        const tone = (type, f0, f1, dur, vol, delay, lpHz) => {
          const osc = audioCtx.createOscillator();
          const g = audioCtx.createGain();
          const t0 = now + (delay || 0);
          osc.type = type;
          osc.frequency.setValueAtTime(f0, t0);
          if (f1 !== f0) osc.frequency.exponentialRampToValueAtTime(Math.max(36, f1), t0 + dur);
          g.gain.setValueAtTime(0.0001, t0);
          g.gain.linearRampToValueAtTime(vol, t0 + 0.004);
          g.gain.exponentialRampToValueAtTime(0.0001, t0 + dur);
          if (lpHz) {
            const flt = audioCtx.createBiquadFilter();
            flt.type = 'lowpass';
            flt.frequency.setValueAtTime(lpHz, t0);
            osc.connect(flt);
            flt.connect(g);
          } else {
            osc.connect(g);
          }
          g.connect(audioMaster);
          osc.start(t0);
          osc.stop(t0 + dur + 0.015);
        };

        const noise = (dur, vol, delay, fType, f0, f1, q) => {
          if (!noiseBuf) return;
          const src = audioCtx.createBufferSource();
          src.buffer = noiseBuf;
          const flt = audioCtx.createBiquadFilter();
          const g = audioCtx.createGain();
          const t0 = now + (delay || 0);
          flt.type = fType || 'bandpass';
          flt.Q.value = q || 2.0;
          flt.frequency.setValueAtTime(f0 || 1600, t0);
          if (f1 && f1 !== f0)
            flt.frequency.exponentialRampToValueAtTime(Math.max(80, f1), t0 + dur);
          g.gain.setValueAtTime(0.0001, t0);
          g.gain.linearRampToValueAtTime(vol, t0 + Math.min(0.008, dur * 0.25));
          g.gain.exponentialRampToValueAtTime(0.0001, t0 + dur);
          src.connect(flt);
          flt.connect(g);
          g.connect(audioMaster);
          src.start(t0, Math.random() * 0.08, dur + 0.01);
        };

        /* 1) 晴空汽水: Ramune bubble pop, glass marble clink & sunlit fizz */
        if (th === 'sky-day') {
          if (k === 'theme') {
            tone('sine', 1046.5, 1080, 0.14, 0.048, 0);
            tone('sine', 1318.5, 1340, 0.15, 0.042, 0.055);
            tone('sine', 1568, 1620, 0.18, 0.046, 0.11);
            noise(0.09, 0.018, 0.06, 'highpass', 4800, 7200, 0.8);
          } else if (k === 'tab') {
            /* Glass marble double clink */
            tone('sine', 1760, 1740, 0.075, 0.04, 0);
            tone('sine', 2637, 2610, 0.065, 0.022, 0.016);
            noise(0.022, 0.012, 0, 'highpass', 5200, 6400, 1.2);
          } else if (k === 'main') {
            tone('sine', 784, 1568, 0.075, 0.052, 0);
            tone('sine', 1568, 1568, 0.13, 0.036, 0.045);
            noise(0.04, 0.016, 0.02, 'highpass', 5400, 6800, 1.0);
          } else {
            /* Effervescent bubble pop */
            const base = k === 'toggle' ? 640 : 540;
            tone('sine', base, base * 2.05, 0.052, 0.046, 0);
            noise(0.018, 0.012, 0.008, 'highpass', 5000, 6600, 1.0);
          }
          return;
        }

        /* 2) 宣纸茶寮: Bamboo/teacup tap, Xuan-paper brush & Guzheng pentatonic pluck */
        if (th === 'paper-day') {
          if (k === 'theme') {
            tone('triangle', 587.3, 585, 0.22, 0.052, 0, 2200);
            tone('sine', 1174.6, 1174.6, 0.14, 0.018, 0);
            tone('triangle', 659.3, 657, 0.22, 0.046, 0.065, 2200);
            tone('triangle', 880, 878, 0.28, 0.052, 0.13, 2400);
          } else if (k === 'tab') {
            /* Whisper-soft Xuan paper page brush + subtle wood tap */
            noise(0.072, 0.03, 0, 'bandpass', 920, 2600, 1.4);
            tone('triangle', 360, 240, 0.042, 0.034, 0.012, 1600);
          } else if (k === 'main') {
            /* Warm Guqin/Guzheng harmonic pluck */
            tone('triangle', 587.3, 584, 0.19, 0.055, 0, 2100);
            tone('sine', 1174.6, 1170, 0.12, 0.02, 0);
            noise(0.014, 0.016, 0, 'bandpass', 1800, 1200, 2.2);
          } else {
            /* Hollow bamboo woodblock / porcelain lid tap */
            const f = k === 'toggle' ? 440 : 370;
            tone('triangle', f, f * 0.68, 0.044, 0.052, 0, 1500);
            noise(0.016, 0.022, 0, 'bandpass', 1350, 950, 2.6);
          }
          return;
        }

        /* 3) 潮玩波普: Arcade micro-switch, retro coin blip & comic synth pop */
        if (th === 'pop-day') {
          if (k === 'theme') {
            tone('square', 523.3, 523.3, 0.055, 0.028, 0, 2600);
            tone('square', 659.3, 659.3, 0.055, 0.028, 0.036, 2600);
            tone('square', 784, 784, 0.06, 0.028, 0.072, 2800);
            tone('square', 1046.5, 1046.5, 0.11, 0.032, 0.108, 3000);
          } else if (k === 'toggle') {
            /* Retro 2-step power-up coin blip */
            tone('square', 987.8, 987.8, 0.034, 0.026, 0, 2800);
            tone('square', 1318.5, 1318.5, 0.068, 0.028, 0.032, 2800);
          } else if (k === 'tab') {
            tone('triangle', 440, 880, 0.052, 0.044, 0, 2600);
            noise(0.01, 0.018, 0, 'highpass', 2800, 3400, 1.2);
          } else if (k === 'main') {
            tone('square', 523.3, 523.3, 0.048, 0.03, 0, 2400);
            tone('square', 784, 784, 0.088, 0.032, 0.038, 2800);
          } else {
            /* Snappy arcade micro-switch click */
            tone('square', 720, 300, 0.028, 0.026, 0, 2400);
            noise(0.009, 0.02, 0, 'highpass', 2600, 3600, 1.4);
          }
          return;
        }

        /* 4) 极夜星图: Crystalline celesta ice-bells & observatory sonar ping */
        if (th === 'star-night') {
          if (k === 'theme') {
            tone('sine', 740, 740, 0.24, 0.042, 0);
            tone('sine', 1108.7, 1108.7, 0.26, 0.038, 0.06);
            tone('sine', 1661.2, 1661.2, 0.3, 0.032, 0.125);
            tone('sine', 2217.5, 2217.5, 0.2, 0.014, 0.13);
          } else if (k === 'tab') {
            /* Observatory telemetry radar ping + faint echo */
            tone('sine', 987.8, 987.8, 0.12, 0.038, 0);
            tone('sine', 1480, 1480, 0.11, 0.02, 0.052);
          } else if (k === 'main') {
            tone('sine', 740, 740, 0.16, 0.044, 0);
            tone('sine', 1108.7, 1108.7, 0.19, 0.034, 0.032);
          } else {
            const f = k === 'toggle' ? 1480 : 1318.5;
            tone('sine', f, f, 0.105, 0.034, 0);
            tone('sine', f * 2, f * 2, 0.07, 0.012, 0.008);
          }
          return;
        }

        /* 5) 黑漆绯金: Lacquer box click, folding-fan flick & bronze rin temple bell */
        if (th === 'lacquer-night') {
          if (k === 'theme') {
            /* Authentic bronze rin bell partials (1 : 2.756 : 5.404) */
            tone('sine', 396, 395, 0.38, 0.052, 0);
            tone('sine', 1091.4, 1090, 0.24, 0.022, 0.003);
            tone('sine', 2140, 2138, 0.14, 0.01, 0.004);
            noise(0.015, 0.016, 0, 'bandpass', 1500, 900, 2.2);
          } else if (k === 'tab') {
            /* Silk folding fan flick + bamboo rib snap */
            noise(0.068, 0.028, 0, 'bandpass', 650, 1950, 1.6);
            tone('triangle', 290, 175, 0.045, 0.038, 0.008, 1200);
          } else if (k === 'main') {
            tone('sine', 440, 439, 0.26, 0.048, 0);
            tone('sine', 1212.6, 1211, 0.16, 0.018, 0.003);
          } else {
            /* Dampened urushi lacquer wood-box click */
            const f = k === 'toggle' ? 285 : 245;
            tone('triangle', f, f * 0.62, 0.048, 0.052, 0, 1100);
            noise(0.014, 0.018, 0, 'bandpass', 920, 620, 2.4);
          }
          return;
        }

        /* 6) 午夜黑胶: Hi-Fi toggle clunk, rotary detent & vinyl needle drop warm chord */
        if (k === 'theme') {
          /* Vinyl crackle dust + warm low-passed Rhodes jazz chord (Amaj7) */
          noise(0.042, 0.024, 0, 'bandpass', 2400, 1400, 1.5);
          tone('triangle', 220, 220, 0.32, 0.042, 0.022, 1150);
          tone('triangle', 277.2, 277.2, 0.3, 0.032, 0.034, 1150);
          tone('triangle', 329.6, 329.6, 0.3, 0.03, 0.048, 1150);
          tone('sine', 415.3, 415.3, 0.28, 0.022, 0.062, 1200);
        } else if (k === 'toggle') {
          /* Dual-stage rotary amplifier detent click */
          noise(0.007, 0.032, 0, 'highpass', 2800, 3400, 1.2);
          tone('triangle', 168, 72, 0.032, 0.054, 0, 900);
          noise(0.006, 0.022, 0.015, 'highpass', 3200, 3800, 1.4);
        } else if (k === 'tab') {
          /* Analog cassette transport engage thunk + latch */
          tone('triangle', 136, 62, 0.055, 0.06, 0, 750);
          noise(0.014, 0.024, 0.012, 'bandpass', 1800, 1100, 2.0);
        } else if (k === 'main') {
          tone('triangle', 220, 218, 0.16, 0.046, 0, 1100);
          tone('triangle', 329.6, 328, 0.18, 0.034, 0.026, 1150);
          noise(0.008, 0.022, 0, 'highpass', 2900, 3500, 1.2);
        } else {
          /* Heavy Hi-Fi aluminum switch mechanical clunk */
          noise(0.007, 0.03, 0, 'highpass', 3100, 3800, 1.2);
          tone('triangle', 155, 58, 0.038, 0.058, 0, 820);
        }
      };
      if (audioCtx.state === 'suspended')
        audioCtx
          .resume()
          .then(emit)
          .catch(() => {});
      else emit();
    } catch (e) {}
  }

  window.toggleSfx = function () {
    sfxEnabled = !sfxEnabled;
    try {
      localStorage.setItem('ap2a_sfx', sfxEnabled ? '1' : '0');
    } catch (e) {}
    syncSfxUi();
    if (sfxEnabled) playThemeSfx(currentTheme, 'theme');
  };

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
    playThemeSfx(currentTheme, kind);
  });
  document.addEventListener('change', (e) => {
    if (
      e.target &&
      e.target.matches &&
      e.target.matches(".switch input[type='checkbox'], select.field-select")
    ) {
      playThemeSfx(currentTheme, 'toggle');
    }
  });

  window.setTheme = function (id, ev) {
    const norm = T.normalizeTheme(id);
    if (norm === currentTheme && document.documentElement.getAttribute('data-theme') === norm) {
      closeMobileThemePopover();
      return;
    }
    playThemeSfx(norm, 'theme');
    T.transitionTheme(norm, ev, (applied) => {
      currentTheme = applied;
      renderThemePickers();
      if (lastStatsPayload) renderOverview(lastStatsPayload);
      closeMobileThemePopover();
    });
  };

  /* =====================================================================
     2. OVERVIEW & LIVE STREAM X-RAY PULSE (6 DISTINCT DATA VIZ STYLES)
     ===================================================================== */
  let currentRange = 'today';
  let modelSort = 'calls';
  let showAllModels = false;
  let lastStatsPayload = null;
  let lastStatsSig = '';
  let overviewDirty = false;
  let lastRecordsVersion = -1;
  let lastLiveCount = 0;
  let liveLoading = false;
  const dismissedPulse = new Set();
  const liveActionPending = new Set();
  let requestedStats = 0;
  let expandedStatsModel = '';
  let expandedStatsResponse = null;
  let modelDetailRequest = 0;

  window.setRange = function (range, skipUrl) {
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
  };

  window.setModelSort = function (sort) {
    modelSort = sort === 'tokens' ? 'tokens' : 'calls';
    document.querySelectorAll('[data-sort]').forEach((b) => {
      const on = b.dataset.sort === modelSort;
      b.classList.toggle('active', on);
      b.setAttribute('aria-pressed', on ? 'true' : 'false');
    });
    if (lastStatsPayload) renderModelStats(lastStatsPayload.models || []);
  };

  window.toggleShowAllModels = function () {
    showAllModels = !showAllModels;
    if (lastStatsPayload) renderModelStats(lastStatsPayload.models || []);
  };

  async function fetchStats() {
    const requestId = ++requestedStats;
    try {
      const r = await apiFetch('/api/console/overview?range=' + encodeURIComponent(currentRange));
      if (!r.ok) return;
      const d = await r.json();
      if (requestId !== requestedStats) return;
      lastStatsPayload = d;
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
      if (sig !== lastStatsSig) {
        lastStatsSig = sig;
        if (currentTab === 'overview') {
          renderOverview(d);
          if (expandedStatsModel) loadModelDetail(expandedStatsModel);
          overviewDirty = false;
        } else {
          overviewDirty = true;
        }
      }
      if (typeof d.records_version === 'number' && d.records_version !== lastRecordsVersion) {
        fetchRecords();
      }
    } catch (e) {}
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
      recordModel = expandedStatsModel;
      $('recordSearch').value = '';
      window.setRecFilter('all', true);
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
      const r = await apiFetch('/api/live');
      if (!r.ok) return;
      const d = await r.json();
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
    } catch (e) {
      // A transient poll failure leaves the most recent view available.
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

  window.controlConsoleRequest = async function (id, action, button) {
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
  };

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
      const message = await window.controlConsoleRequest(id, action, button);
      if (message) showToast(message);
    } catch (error) {
      showToast(error.message, { type: 'error' });
    }
  });

  window.setChannelSub = function (sub, skipUrl, loadOptions = true) {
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
  };

  let CAPS = {};
  let labOptionsRevision = 0;
  let labOptionsPending = false;
  let credentialUsage = new Map();
  let credentialUsageLoading = null;

  window.renderCredentialUsage = function () {
    document.querySelectorAll('[data-credential-usage]').forEach((el) => {
      const usage = credentialUsage.get(el.dataset.credentialUsage);
      el.textContent = usage?.calls == null ? '调用 —' : '调用 ' + fmtNum(usage.calls);
      if (usage?.ok != null && usage?.err != null) {
        el.textContent += ` · 成功 ${fmtNum(usage.ok)} · 失败 ${fmtNum(usage.err)}`;
      }
    });
  };

  function readCredentialTargets() {
    credentialUsageLoading ||= readJSON('/api/lab/targets')
      .then((data) => {
        const items = Array.isArray(data.items) ? data.items : [];
        credentialUsage = new Map(items.map((item) => [item.id, item]));
        window.renderCredentialUsage();
        return items;
      })
      .finally(() => {
        credentialUsageLoading = null;
      });
    return credentialUsageLoading;
  }

  async function loadLabOptions({ target, model: requestedModel } = {}) {
    const revision = ++labOptionsRevision;
    labOptionsPending = true;
    updateLabReady();
    try {
      const [catalog, targets] = await Promise.all([
        readJSON('/api/capabilities'),
        readCredentialTargets()
      ]);
      if (revision !== labOptionsRevision || currentTab !== 'channel' || channelSubMode !== 'test')
        return;
      CAPS = Object.assign(Object.create(null), catalog.capabilities);
      const variants = catalog.lab_variants || {};
      const modelVariants = (name) => (Object.hasOwn(variants, name) ? variants[name] : [name]);
      const models = catalog.models || [];
      const names = new Set();
      for (const base of models) {
        for (const name of modelVariants(base)) {
          if (!Object.hasOwn(CAPS, name)) CAPS[name] = CAPS[base];
          names.add(name);
        }
      }
      const categories = (catalog.categories || []).map((group) => ({
        ...group,
        models: group.models.flatMap(modelVariants)
      }));
      const model = $('labModel');
      const old = requestedModel || model.value;
      model.replaceChildren(...modelOptions([...names], categories, CAPS, true));
      if (names.has(old)) model.value = old;
      syncLabTargetOptions(targets, target);
      if (target && $('labTarget').value !== target) {
        $('labTarget').selectedIndex = -1;
        $('labReadyHint').textContent = '所选凭证已不可用，请选择新的实测目标。';
      } else {
        updateLabModelHint();
      }
      scheduleLabInspect();
    } catch (error) {
      if (revision === labOptionsRevision && currentTab === 'channel' && channelSubMode === 'test')
        showToast(error.message, { type: 'error' });
      if (revision === labOptionsRevision && target) $('labTarget').selectedIndex = -1;
    } finally {
      if (revision === labOptionsRevision) {
        labOptionsPending = false;
        updateLabReady();
      }
    }
  }

  window.setParamsSub = function (sub, skipUrl) {
    paramsSubMode = sub === 'global' ? 'global' : 'model';
    const global = paramsSubMode === 'global';
    setSelected('subParamModelBtn', !global);
    setSelected('subParamGlobalBtn', global);
    $('paramsSubModel').classList.toggle('is-hidden', global);
    $('paramsSubGlobal').classList.toggle('is-hidden', !global);
    updateView();
    if (!skipUrl) syncUrlHash();
  };

  /* =====================================================================
     5. LIVE CONNECTIVITY TEST & REQUEST ANATOMY
     ===================================================================== */
  let labStream = true;
  let labAbortCtrl = null;
  let labInspectTimer = null;
  let labInspectRevision = 0;

  function syncLabTargetOptions(targets, selected) {
    const select = $('labTarget');
    const old = selected || select.value;
    select.replaceChildren(
      new Option('跟随当前全局路由', 'auto'),
      ...targets.map(
        (target) =>
          new Option(
            target.project_id ? `${target.label} · ${target.project_id}` : target.label,
            target.id
          )
      )
    );
    select.value = targets.some((target) => target.id === old) ? old : 'auto';
    updateLabTargetBadge();
  }

  function updateLabReady() {
    $('labSendBtn').disabled =
      !labAbortCtrl && (labOptionsPending || !$('labModel').value || !$('labTarget').value);
  }

  function updateLabTargetBadge() {
    const sel = $('labTarget');
    const pill = $('labTargetModePill');
    if (!sel || !pill) return;
    const v = sel.value || 'auto';
    if (v === 'auto') {
      pill.className = 'pill';
      pill.textContent = '跟随默认路由';
    } else if (v.startsWith('cookie:')) {
      pill.className = 'pill success';
      pill.textContent = '单发直测 · 不切主通道';
    } else {
      pill.className = 'pill primary';
      pill.textContent = '单发直测 · 关闭兜底';
    }
  }

  function updateLabModelHint() {
    const m = $('labModel') ? $('labModel').value : '';
    const isImg = Boolean(CAPS[m] && CAPS[m].is_image);
    const ta = $('labPrompt');
    const hint = $('labReadyHint');
    if (ta) {
      ta.placeholder = isImg
        ? '输入生图提示词…（留空点发送将自动生成测试图）'
        : '输入任意测试提示词…（留空点发送将自动发出极简连通探针）';
    }
    if (hint) {
      hint.textContent = isImg
        ? '生图模型实测：自动预览返回图片并展示分辨率与宽高比'
        : '将按当前生效规则发往真实上游';
    }
  }

  window.onLabTargetChange = function () {
    updateLabReady();
    updateLabModelHint();
    updateLabTargetBadge();
    scheduleLabInspect();
  };
  window.onLabModelChange = function () {
    updateLabReady();
    updateLabModelHint();
    scheduleLabInspect();
  };

  function openLab(selection) {
    switchTab('channel');
    window.setChannelSub('test', false, false);
    return loadLabOptions(selection);
  }

  window.jumpToModelTest = function () {
    return openLab({ model: $('model-sel').value });
  };
  $('channelSubConfig').addEventListener('click', (event) => {
    const button = event.target.closest('[data-lab-credential]');
    if (button) openLab({ target: button.dataset.labCredential });
  });

  window.setLabStream = function (isStream) {
    labStream = Boolean(isStream);
    $('labStreamYes').classList.toggle('active', labStream);
    $('labStreamNo').classList.toggle('active', !labStream);
    $('labStreamYes').setAttribute('aria-pressed', labStream ? 'true' : 'false');
    $('labStreamNo').setAttribute('aria-pressed', !labStream ? 'true' : 'false');
    scheduleLabInspect();
  };

  window.toggleLabOptional = function () {
    const open = $('labOptionalArea').classList.toggle('open');
    if ($('labOptToggle')) $('labOptToggle').setAttribute('aria-expanded', open ? 'true' : 'false');
  };

  window.toggleLabThought = function () {
    const box = $('labThoughtBox');
    if (!box) return;
    const collapsed = box.classList.toggle('collapsed');
    if ($('labThoughtToggleBtn'))
      $('labThoughtToggleBtn').setAttribute('aria-expanded', collapsed ? 'false' : 'true');
    if ($('labThoughtStateText'))
      $('labThoughtStateText').textContent = collapsed ? '展开' : '折叠';
  };

  window.setLabView = function (view) {
    document.querySelectorAll('[data-labview]').forEach((b) => {
      const on = b.dataset.labview === view;
      b.classList.toggle('active', on);
      b.setAttribute('aria-selected', on ? 'true' : 'false');
    });
    document.querySelectorAll('.lab-subpanel').forEach((p) => p.classList.remove('active'));
    const panel = $('labView-' + view);
    if (panel) panel.classList.add('active');
  };

  function getLabBody() {
    return {
      model: $('labModel') ? $('labModel').value : 'gemini-4-carbon',
      stream: labStream,
      prompt: $('labPrompt') ? $('labPrompt').value : '',
      system: $('labSystem') ? $('labSystem').value : '',
      prefill: $('labPrefill') ? $('labPrefill').value : '',
      target: $('labTarget') ? $('labTarget').value : 'auto'
    };
  }

  function renderLabInspectData(data) {
    if (!data) return;
    const cards = Array.isArray(data.cards) ? data.cards : [];
    $('labInspectGrid').innerHTML = cards
      .map(
        (c) => `
      <div class="inspect-item">
        <div class="inspect-k">${escHtml(c.k)}</div>
        <div class="inspect-v">${escHtml(c.v)}</div>
      </div>
    `
      )
      .join('');
    $('labInspectJson').textContent = JSON.stringify(data.payload || {}, null, 2);
  }

  function scheduleLabInspect() {
    clearTimeout(labInspectTimer);
    const revision = ++labInspectRevision;
    labInspectTimer = setTimeout(() => refreshLabInspector(revision), 150);
  }

  async function refreshLabInspector(revision) {
    if (!$('labModel').value || !$('labTarget').value) return;
    try {
      const r = await apiFetch('/api/lab/inspect', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(getLabBody())
      });
      const data = await r.json();
      if (revision !== labInspectRevision) return;
      if (r.ok) renderLabInspectData(data);
      else
        $('labInspectJson').textContent =
          typeof data.detail === 'string' ? data.detail : '配置预览暂不可用';
    } catch (e) {}
  }
  window.refreshLabInspector = scheduleLabInspect;

  function renderLabMetaBar(meta, statusTxt, statusCls) {
    const bar = $('labMetaBar');
    const credPill = $('labCredPill');
    const tagsEl = $('labMetaTags');
    if (!bar || !credPill || !tagsEl) return;
    bar.classList.remove('is-hidden');
    const m = meta || {};
    const loc = m.location ? ` (${m.location})` : '';
    const channel = { express: 'Express', cookie: 'Cookie', mixed: '混合' }[m.channel];
    const label = m.target_label || '网关调度中';
    const cred = channel
      ? `${label} · ${channel}${m.project_id ? ' / ' + m.project_id : ''}${loc}`
      : label;
    credPill.className = 'pill ' + (statusCls || 'primary');
    credPill.textContent = statusTxt ? `${cred} · ${statusTxt}` : cred;

    const tags = [];
    if (m.targeted_single_shot) tags.push('单发直测');
    if (m.is_image) {
      const ic = m.image_config || {};
      tags.push(`生图 ${ic.image_size || '1K'}${ic.aspect_ratio ? ' ' + ic.aspect_ratio : ''}`);
    } else if (m.sandbox_active) tags.push('compose_reply 抗截断');
    if (m.prefill_active) tags.push('预填充');
    tagsEl.innerHTML = tags.map((t) => `<span class="mini-tag">${escHtml(t)}</span>`).join('');
  }

  function renderLabErrorCard(code, message, diag) {
    const card = $('labErrorCard');
    if (!card) return;
    const d = diag || {};
    const c = Number(d.code || code || 500);
    $('labErrorCode').textContent = `HTTP ${c}`;
    $('labErrorTitle').textContent = d.title || `上游返回异常 (HTTP ${c})`;
    $('labErrorHint').textContent = d.hint || '请核对凭证权限、区域设置或查看下方详细报错。';
    $('labErrorDetail').textContent = String(d.message || message || '未知错误');
    card.classList.remove('is-hidden');
  }

  function renderLabContentWithImages(rawText, meta) {
    const streamOut = $('labStreamText');
    const gallery = $('labImageGallery');
    const images = [];
    function imageSource(src) {
      if (/^data:image\/(?:png|jpeg|webp|gif);base64,[A-Za-z0-9+/=]+$/i.test(src)) return src;
      try {
        const url = new URL(src, location.origin);
        if (
          url.origin === location.origin &&
          !url.search &&
          !url.hash &&
          /^\/v1\/generated-images\/[a-f0-9]{48}\.(?:png|jpg|webp|gif)$/.test(url.pathname)
        ) {
          return url.pathname;
        }
      } catch {}
      return null;
    }
    let cleaned = String(rawText || '').replace(
      /!\[([^\]]*)\]\((data:image\/[^)]+|(?:https?:\/\/|\/v1\/generated-images\/)[^\s)]+)\)/g,
      (match, alt, value) => {
        const src = imageSource(value.replace(/\s+/g, ''));
        if (!src) return match;
        images.push({ alt: alt || '生成图像', src });
        return '';
      }
    );
    if (!images.length) {
      cleaned = cleaned.replace(
        /data:image\/(?:png|jpeg|webp|gif);base64,[A-Za-z0-9+/=]{80,}/gi,
        (src) => {
          images.push({ alt: '生成图像', src });
          return '';
        }
      );
    }
    cleaned = cleaned.trim();

    if (images.length) {
      const ic = (meta && meta.image_config) || {};
      const badge = ic.image_size
        ? `${ic.image_size}${ic.aspect_ratio ? ' ' + ic.aspect_ratio : ''}`
        : '预览图';
      gallery.innerHTML = images
        .map((im, idx) => {
          const ext =
            im.src.match(/\.(png|jpg|webp|gif)$/)?.[1] ||
            im.src.match(/^data:image\/(\w+);/i)?.[1] ||
            'png';
          const fname = `vertex-test-${idx + 1}.${ext.replace('jpeg', 'jpg')}`;
          return `
          <div class="lab-image-card">
            <button type="button" class="lab-img-btn" onclick="openDataImageNewTab(this.querySelector('img').src)" aria-label="在新标签页查看生成原图 #${idx + 1}">
              <img src="${escHtml(im.src)}" alt="${escHtml(im.alt)}" />
            </button>
            <div class="lab-image-foot">
              <span class="pill primary num">${escHtml(badge)} #${idx + 1}</span>
              <a class="btn btn-ghost btn-sm" href="${escHtml(im.src)}" download="${escHtml(fname)}">下载原图</a>
            </div>
          </div>
        `;
        })
        .join('');
      gallery.classList.remove('is-hidden');
      streamOut.classList.toggle('stream-output-placeholder', !cleaned);
      streamOut.textContent = cleaned || `已成功生成 ${images.length} 张图像（见下方预览）`;
    } else {
      gallery.classList.add('is-hidden');
      gallery.innerHTML = '';
      streamOut.classList.remove('stream-output-placeholder');
      streamOut.textContent = rawText || '（无可见正文）';
    }
  }

  window.openDataImageNewTab = function (src) {
    if (!src.startsWith('data:')) {
      window.open(src, '_blank', 'noopener');
      return;
    }
    const preview = window.open('');
    if (!preview) return;
    preview.opener = null;
    const image = preview.document.createElement('img');
    image.src = src;
    image.alt = '原图预览';
    image.style.maxWidth = '100%';
    image.style.maxHeight = '100vh';
    preview.document.body.append(image);
  };

  function renderLabTokens(u, finishReason) {
    const p = Number((u && u.prompt_tokens) || 0);
    const c = Number((u && u.cached_tokens) || 0);
    const th = Number((u && u.thoughts_tokens) || 0);
    const out = Number((u && u.output_tokens) || 0);
    const total = p + th + out;
    const cachePct = p > 0 ? ((c / p) * 100).toFixed(1) : '0.0';

    $('labTokTotal').textContent =
      total > 0
        ? `${u?.estimated ? '估算 ' : '合计 '}${fmtNum(total)} Tokens`
        : '上游未回传用量（如部分 Cookie 接口）';
    if (total > 0) {
      $('labTokBar').innerHTML = `
        <div class="seg-in" style="width:${((p / total) * 100).toFixed(1)}%">
          <div class="seg-cache-overlay" style="width:${cachePct}%"></div>
        </div>
        <div class="seg-think" style="width:${((th / total) * 100).toFixed(1)}%"></div>
        <div class="seg-out" style="width:${((out / total) * 100).toFixed(1)}%"></div>
      `;
    } else $('labTokBar').innerHTML = '';

    const items = [
      { k: '输入 Prompt', v: `${fmtNum(p)} tk` },
      { k: '隐式前缀缓存命中', v: `${fmtNum(c)} tk (${cachePct}%)` },
      { k: '思考消耗', v: `${fmtNum(th)} tk` },
      { k: '可见正文输出', v: `${fmtNum(out)} tk` },
      { k: '结束原因', v: String(finishReason || 'stop').toUpperCase() },
      { k: '传输模式', v: labStream ? '流式' : '非流式' }
    ];
    $('labTokenGrid').innerHTML = items
      .map(
        (i) => `
      <div class="inspect-item">
        <div class="inspect-k">${escHtml(i.k)}</div>
        <div class="inspect-v num">${escHtml(i.v)}</div>
      </div>
    `
      )
      .join('');
  }

  function updateLabTiming(conn, think, gen, total, tps) {
    const sum = Math.max(0.01, Number(total || conn + think + gen));
    const cPct = Math.max(2, (conn / sum) * 100);
    const thPct = think > 0 ? Math.max(2, (think / sum) * 100) : 0;
    const gPct = gen > 0 ? Math.max(2, (gen / sum) * 100) : 0;
    const norm = cPct + thPct + gPct;

    $('labSpeedPill').className = 'pill success num';
    $('labSpeedPill').textContent = tps
      ? `${Number(tps).toFixed(1)} tok/s · 总耗时 ${sum.toFixed(2)}s`
      : `总耗时 ${sum.toFixed(2)}s`;
    $('labTimingBar').innerHTML = `
      <div class="t-conn" style="width:${((cPct / norm) * 100).toFixed(1)}%"></div>
      ${thPct > 0 ? `<div class="t-think" style="width:${((thPct / norm) * 100).toFixed(1)}%"></div>` : ''}
      ${gPct > 0 ? `<div class="t-gen" style="width:${((gPct / norm) * 100).toFixed(1)}%"></div>` : ''}
    `;
    $('labTimingLegend').innerHTML = `
      <span><i class="swatch-dot" style="background:var(--warning)" aria-hidden="true"></i> 连接 ${Number(conn).toFixed(2)}s</span>
      <span><i class="swatch-dot" style="background:var(--think)" aria-hidden="true"></i> 思考 ${Number(think).toFixed(2)}s</span>
      <span><i class="swatch-dot" style="background:var(--accent)" aria-hidden="true"></i> 吐字 ${Number(gen).toFixed(2)}s</span>
    `;
  }

  function setLabBtnRunning(running) {
    const btn = $('labSendBtn');
    if (!btn) return;
    if (running) {
      btn.className = 'btn btn-danger-soft';
      btn.innerHTML = `<svg aria-hidden="true" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.75" stroke-linecap="round" stroke-linejoin="round"><rect x="6" y="6" width="12" height="12" rx="2"/></svg>中止`;
    } else {
      btn.className = 'btn btn-primary';
      btn.innerHTML = `<svg aria-hidden="true" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.75" stroke-linecap="round" stroke-linejoin="round"><polygon points="5 3 19 12 5 21 5 3"/></svg>发送实测`;
    }
  }

  window.runLabTest = async function () {
    if (labAbortCtrl) {
      labAbortCtrl.abort();
      return;
    }

    if (!$('labModel').value) return showToast('请先选择测试模型', { type: 'error' });
    ++labInspectRevision;
    window.setLabView('stream');
    labAbortCtrl = new AbortController();
    setLabBtnRunning(true);

    const thoughtBox = $('labThoughtBox');
    const thoughtText = $('labThoughtText');
    const streamOut = $('labStreamText');
    const errCard = $('labErrorCard');
    const gallery = $('labImageGallery');
    thoughtBox.classList.add('is-hidden');
    thoughtBox.classList.remove('collapsed');
    if ($('labThoughtToggleBtn')) $('labThoughtToggleBtn').setAttribute('aria-expanded', 'true');
    if ($('labThoughtStateText')) $('labThoughtStateText').textContent = '折叠';
    thoughtText.textContent = '';
    errCard.classList.add('is-hidden');
    gallery.classList.add('is-hidden');
    gallery.innerHTML = '';
    const traceLink = $('labTraceLink');
    traceLink.classList.add('is-hidden');
    streamOut.classList.remove('is-hidden', 'stream-output-placeholder');
    const cursor = document.createElement('span');
    cursor.className = 'typing-cursor';
    cursor.setAttribute('aria-hidden', 'true');
    streamOut.replaceChildren(cursor);
    $('labSpeedPill').className = 'pill primary num';
    $('labSpeedPill').textContent = '连接上游中…';
    $('labTimingBar').innerHTML = `<div class="t-conn" style="width:100%;opacity:0.45"></div>`;

    const body = getLabBody();
    renderLabMetaBar(
      {
        target_label: $('labTarget')
          ? $('labTarget').options[$('labTarget').selectedIndex].text
          : '默认路由',
        targeted_single_shot: body.target !== 'auto'
      },
      '请求中…',
      'primary'
    );

    const bodyParts = [];
    const pendingThought = [];
    const imageMarker = 'data:image/';
    let thoughtLength = 0;
    let bodyLength = 0;
    let renderedParts = 0;
    let lastBodySuffix = '';
    let hasImageData = false;
    let imageProgress;
    let progressFrame = null;
    let progressPhase;
    let lastMeta = null;
    let receivedTerminal = false;
    const t0 = performance.now();

    function renderProgress() {
      if (progressFrame !== null) cancelAnimationFrame(progressFrame);
      progressFrame = null;
      if (pendingThought.length) {
        thoughtBox.classList.remove('is-hidden');
        thoughtText.append(pendingThought.join(''));
        pendingThought.length = 0;
        $('labThoughtMeta').textContent = `思考过程（${thoughtLength} 字）`;
      }
      if (hasImageData) {
        if (!imageProgress) {
          imageProgress = document.createTextNode('');
          streamOut.replaceChildren(imageProgress, cursor);
        }
        imageProgress.data = `正在接收图像数据（${fmtNum(bodyLength)} 字符）…`;
      } else if (renderedParts < bodyParts.length) {
        cursor.before(bodyParts.slice(renderedParts).join(''));
        renderedParts = bodyParts.length;
      }
      if (progressPhase) {
        const sec = ((performance.now() - t0) / 1000).toFixed(1);
        $('labSpeedPill').textContent =
          progressPhase === 'thought' ? `思考中 · ${sec}s` : `接收中 · ${bodyLength} 字 · ${sec}s`;
        progressPhase = undefined;
      }
    }

    try {
      const r = await apiFetch('/api/lab/run', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(body),
        signal: labAbortCtrl.signal
      });
      const trace = r.headers.get('x-trace-id');
      if (/^trace-[0-9a-f]{16}$/.test(trace || '')) {
        traceLink.onclick = () => window.requestMonitor.open(trace);
        traceLink.classList.remove('is-hidden');
      }
      if (!r.ok || !r.body) {
        const errTxt = await r.text().catch(() => `HTTP ${r.status}`);
        streamOut.classList.add('is-hidden');
        renderLabErrorCard(r.status, errTxt, null);
        renderLabMetaBar(lastMeta, `HTTP ${r.status}`, 'danger');
        $('labSpeedPill').className = 'pill danger';
        $('labSpeedPill').textContent = `HTTP ${r.status}`;
        return;
      }

      const reader = r.body.getReader();
      const decoder = new TextDecoder('utf-8');
      let buf = '';
      let scanFrom = 0;

      while (!receivedTerminal) {
        const { done, value } = await reader.read();
        if (done) break;
        buf += decoder.decode(value, { stream: true });
        let frameStart = 0;
        let boundary = buf.indexOf('\n\n', scanFrom);
        while (boundary >= 0 && !receivedTerminal) {
          const frame = buf.slice(frameStart, boundary);
          frameStart = boundary + 2;
          boundary = buf.indexOf('\n\n', frameStart);
          for (const rawLine of frame.split('\n')) {
            const line = rawLine.trim();
            if (!line.startsWith('data:')) continue;
            const jsonStr = line.slice(5).trim();
            if (!jsonStr) continue;
            let ev;
            try {
              ev = JSON.parse(jsonStr);
            } catch (e) {
              continue;
            }
            if (ev.type === 'inspect' && ev.inspect) {
              renderLabInspectData(ev.inspect);
            } else if (ev.type === 'thought' || ev.type === 'content') {
              const delta = ev.delta || '';
              if (ev.type === 'thought') {
                pendingThought.push(delta);
                thoughtLength += delta.length;
              } else {
                bodyParts.push(delta);
                bodyLength += delta.length;
                if (!hasImageData) {
                  const fragment = lastBodySuffix + delta;
                  hasImageData = fragment.includes(imageMarker);
                  lastBodySuffix = fragment.slice(1 - imageMarker.length);
                }
              }
              progressPhase = ev.type;
              if (progressFrame === null) progressFrame = requestAnimationFrame(renderProgress);
            } else if (ev.type === 'error') {
              receivedTerminal = true;
              renderProgress();
              lastMeta = ev.meta || lastMeta;
              streamOut.classList.add('is-hidden');
              renderLabErrorCard(ev.code || 500, ev.message || '未知错误', ev.diagnosis);
              renderLabMetaBar(lastMeta, `失败 HTTP ${ev.code || 500}`, 'danger');
              $('labSpeedPill').className = 'pill danger';
              $('labSpeedPill').textContent = `失败 (HTTP ${ev.code || 500})`;
              break;
            } else if (ev.type === 'done') {
              receivedTerminal = true;
              renderProgress();
              lastMeta = ev.meta || lastMeta;
              renderLabMetaBar(lastMeta, '200 OK', 'success');
              renderLabContentWithImages(bodyParts.join(''), lastMeta);
              if (ev.timing)
                updateLabTiming(
                  ev.timing.conn,
                  ev.timing.think,
                  ev.timing.gen,
                  ev.timing.total,
                  ev.timing.tps
                );
              renderLabTokens(ev.usage, ev.finish_reason);
              break;
            }
          }
        }
        buf = buf.slice(frameStart);
        scanFrom = Math.max(0, buf.length - 1);
      }
      reader.releaseLock();
      if (!receivedTerminal) throw new Error('响应在实测结束前断开。');
    } catch (e) {
      renderProgress();
      if (e && e.name === 'AbortError') {
        renderLabContentWithImages(
          bodyLength ? bodyParts.join('') + '\n\n[已手动中止]' : '[已手动中止]',
          lastMeta
        );
        renderLabMetaBar(lastMeta, '已中止', 'warning');
        $('labSpeedPill').className = 'pill warning';
        $('labSpeedPill').textContent = '已中止';
      } else {
        streamOut.classList.add('is-hidden');
        renderLabErrorCard(0, e && e.message ? e.message : String(e), {
          code: 0,
          title: '网络连接异常',
          hint: '浏览器与本服务之间的连接被中断，请确认服务仍在运行。',
          message: e && e.message ? e.message : String(e)
        });
        renderLabMetaBar(lastMeta, '连接异常', 'danger');
        $('labSpeedPill').className = 'pill danger';
        $('labSpeedPill').textContent = '连接异常';
      }
    } finally {
      labAbortCtrl = null;
      setLabBtnRunning(false);
      updateLabReady();
      fetchStats();
      fetchRecords();
    }
  };

  /* =====================================================================
     6. PERSISTENT CALL RECORDS & LIVE SSE TELEMETRY TERMINAL
     ===================================================================== */
  let CALL_RECORDS = [];
  let recFilter = 'all';
  let openRecIds = {};
  let recordLimit = 50;
  let recordModel = '';
  let recordTotal = 0;
  let matchingRecordTotal = 0;
  let recordSearchTimer;
  let recordFetchId = 0;
  let deferredRecordRender = false;
  const truncatedRecordReasons = new Set([
    'LENGTH',
    'MAX_TOKENS',
    'MALFORMED_FUNCTION_CALL',
    'MALFORMED_RESPONSE',
    'UNEXPECTED_TOOL_CALL'
  ]);

  function setSelected(id, selected) {
    const tab = $(id);
    tab.classList.toggle('active', selected);
    tab.setAttribute('aria-selected', String(selected));
    tab.tabIndex = selected ? 0 : -1;
  }

  window.setLogsSub = function (sub, skipUrl) {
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
  };

  window.setRecFilter = function (f, skipFetch) {
    recFilter = f;
    recordLimit = 50;
    document.querySelectorAll('[data-recfilter]').forEach((b) => {
      const on = b.dataset.recfilter === f;
      b.classList.toggle('active', on);
      b.setAttribute('aria-pressed', on ? 'true' : 'false');
    });
    if (!skipFetch) fetchRecords(true);
  };

  window.resetRecordFilters = function () {
    const search = $('recordSearch');
    search.value = '';
    recordModel = '';
    window.setRecFilter('all');
    search.focus();
  };

  function renderRecordFinishPill(r) {
    const rawFr = String(r.raw_finish_reason || r.finish_reason || '').toUpperCase();
    const rt = Number(r.retries || 0);
    const b =
      r.badge_type ||
      (r.group === 'ok'
        ? truncatedRecordReasons.has(rawFr)
          ? 'trunc'
          : rt > 0
            ? 'retry_ok'
            : 'ok'
        : r.group === 'cancel'
          ? 'cancel'
          : 'error');
    if (b === 'ok')
      return `<span class="pill success" translate="no">${escHtml(rawFr && rawFr !== 'STOP' ? rawFr : '成功')}</span>`;
    if (b === 'retry_ok') return `<span class="pill warning">成功（重试×${rt}）</span>`;
    if (b === 'trunc') {
      if (
        rawFr === 'MALFORMED_FUNCTION_CALL' ||
        rawFr === 'MALFORMED_RESPONSE' ||
        rawFr === 'UNEXPECTED_TOOL_CALL'
      ) {
        return `<span class="pill danger" translate="no">${escHtml(rawFr)}</span>`;
      }
      if (rawFr === 'MAX_TOKENS')
        return `<span class="pill warning" translate="no">MAX_TOKENS</span>`;
      return `<span class="pill warning">截断 / 达上限</span>`;
    }
    if (b === 'cancel') return `<span class="pill">已取消 (499)</span>`;
    return `<span class="pill danger">失败${r.code ? ` (HTTP ${Number(r.code)})` : ''}${rt > 0 ? ` 重试×${rt}` : ''}</span>`;
  }

  function renderCallRecords(force = true) {
    const box = $('recordList');
    const selection = window.getSelection();
    if (
      !force &&
      (box.contains(document.activeElement) ||
        (!selection.isCollapsed && box.contains(selection.anchorNode)))
    ) {
      deferredRecordRender = true;
      return;
    }
    deferredRecordRender = false;
    const list = CALL_RECORDS;
    const more = $('recordMore');
    more.classList.toggle('is-hidden', list.length >= matchingRecordTotal);
    more.textContent = `显示更多（${list.length} / ${matchingRecordTotal}）`;
    if (!list.length) {
      if (recordTotal === 0) {
        box.innerHTML = `<div class="empty-state" data-empty="records">
          <p>暂无调用记录。发起一次实测或客户端对话后，此处将持久化展示模型、缓存命中率、耗时分段与 Token 明细。</p>
          <button type="button" class="btn btn-ghost btn-sm" onclick="jumpToModelTest()">发起一次实测</button>
        </div>`;
      } else {
        box.innerHTML = `<div class="empty-state" data-empty="records">
          <p>当前筛选条件下没有匹配的调用记录。</p>
          <button type="button" class="btn btn-ghost btn-sm" onclick="resetRecordFilters()">显示全部记录</button>
        </div>`;
      }
      return;
    }

    box.innerHTML = list
      .slice(0, recordLimit)
      .map((r) => {
        const rid = Number(r.id || 0);
        const isOpen = Boolean(openRecIds[rid]);
        const pTk = Number(r.p_tk || 0);
        const cachedTk = Number(r.cached_tk || 0);
        const thTk = Number(r.th_tk || 0);
        const outTk = Number(r.out_tk || 0);
        const totTk = pTk + thTk + outTk;
        const cachePct = Number(
          r.cache_pct || (pTk > 0 && cachedTk > 0 ? (cachedTk / pTk) * 100 : 0)
        );
        const dotColor =
          r.group === 'ok'
            ? 'var(--success)'
            : r.group === 'cancel'
              ? 'var(--text-muted)'
              : 'var(--danger)';

        const cachePill =
          cachePct > 0
            ? `<span class="pill primary num"><svg aria-hidden="true" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><polygon points="13 2 3 14 12 14 11 22 21 10 12 10 13 2"/></svg>缓存 ${cachePct.toFixed(0)}%</span>`
            : '';

        const tags = [];
        if (r.sandbox) tags.push('抗截断');
        if (r.prefill) tags.push('预填充');
        if (r.search) tags.push('联网');
        if (r.tool_calls) tags.push('工具');
        const tagsHtml = tags.length
          ? `<span class="record-tags">${tags.map((t) => `<span class="mini-tag">${t}</span>`).join('')}</span>`
          : '';

        const totalT = Math.max(0.01, Number(r.total_time || r.gen_time || 0.01));
        const connT = Number(r.conn_time ?? r.ttft ?? 0);
        const thinkT = Number(r.think_time || 0);
        const bodyT = Number(r.body_time ?? 0);
        const tSum = Math.max(0.01, connT + thinkT + bodyT);

        return `
        <details class="record-item" ${isOpen ? 'open' : ''} ontoggle="onRecordToggle(${rid}, this.open)">
          <summary class="record-head">
            <div class="record-left">
              <span class="swatch-dot" style="background:${dotColor}" aria-hidden="true"></span>
              <span class="mono muted-note" title="${escHtml(r.full_time || '')}">${escHtml(r.time || '')}</span>
              <strong class="mono" translate="no">${escHtml(r.model || '')}</strong>
              <span class="pill">${escHtml(r.cred || '—')}</span>
              ${cachePill}
              ${renderRecordFinishPill(r)}
              ${tagsHtml}
            </div>
            <div class="record-right num">
              <span>${totalT.toFixed(2)}s</span>
              <span>${totTk > 0 ? fmtTok(totTk) + ' tk' : r.out_chars > 0 ? fmtNum(r.out_chars) + ' 字' : '—'}</span>
              <svg aria-hidden="true" class="record-chevron" viewBox="0 0 24 24" width="15" height="15" fill="none" stroke="currentColor" stroke-width="1.75" stroke-linecap="round" stroke-linejoin="round"><polyline points="6 9 12 15 18 9"/></svg>
            </div>
          </summary>
          <div class="record-detail">
            <div class="timing-box mt-3">
              <div class="timing-head">
                <span>${escHtml(r.full_time || r.time || '')} / ${escHtml(r.mode || '')} / 思考 ${escHtml(r.thinking || '—')}</span>
                <span class="num">${r.tps ? `${r.tps_approx ? '≈' : ''}${Number(r.tps).toFixed(1)} tok/s` : `总耗时 ${totalT.toFixed(2)}s`}</span>
              </div>
              <div class="timing-bar">
                <div class="t-conn" style="width:${((connT / tSum) * 100).toFixed(1)}%"></div>
                ${thinkT > 0 ? `<div class="t-think" style="width:${((thinkT / tSum) * 100).toFixed(1)}%"></div>` : ''}
                ${bodyT > 0 ? `<div class="t-gen" style="width:${((bodyT / tSum) * 100).toFixed(1)}%"></div>` : ''}
              </div>
              <div class="timing-legend num">
                <span><i class="swatch-dot" style="background:var(--warning)" aria-hidden="true"></i> 首回复 ${r.conn_time == null && r.ttft == null ? '—' : connT.toFixed(2) + 's'}</span>
                <span><i class="swatch-dot" style="background:var(--think)" aria-hidden="true"></i> 思考 ${thinkT.toFixed(2)}s</span>
                <span><i class="swatch-dot" style="background:var(--accent)" aria-hidden="true"></i> 吐字 ${bodyT.toFixed(2)}s</span>
                ${r.has_usage ? `<span style="margin-inline-start:auto;">入 ${fmtNum(pTk)}${cachedTk > 0 ? ` (缓 ${fmtNum(cachedTk)})` : ''} / 思 ${fmtNum(thTk)} / 正 ${fmtNum(outTk)}</span>` : ''}
              </div>
            </div>
            ${r.detail ? `<div class="record-detail-text">${escHtml(r.detail)}</div>` : ''}
            ${/^trace-[a-f0-9]{16}$/.test(r.trace_id || '') ? `<button type="button" class="btn btn-ghost btn-sm mt-2" data-request="${r.trace_id}">打开请求诊断</button>` : ''}
          </div>
        </details>
      `;
      })
      .join('');
  }

  window.onRecordToggle = function (rid, isOpen) {
    if (isOpen) openRecIds[rid] = true;
    else delete openRecIds[rid];
  };

  $('recordSearch').addEventListener('input', () => {
    recordLimit = 50;
    ++recordFetchId;
    clearTimeout(recordSearchTimer);
    recordSearchTimer = setTimeout(() => fetchRecords(true), 200);
  });
  $('recModelFilter').addEventListener('change', (event) => {
    recordModel = event.target.value;
    recordLimit = 50;
    fetchRecords(true);
  });
  $('recordMore').addEventListener('click', () => {
    recordLimit = Math.min(500, recordLimit + 50);
    fetchRecords(true);
  });
  $('recordList').addEventListener('focusout', () => {
    if (deferredRecordRender) queueMicrotask(() => renderCallRecords(false));
  });

  let lastRecordQuery = '';
  async function fetchRecords(force = false) {
    const request = ++recordFetchId;
    const query = new URLSearchParams({
      limit: String(recordLimit),
      group: recFilter,
      model: recordModel,
      search: $('recordSearch').value.trim().slice(0, 512)
    }).toString();
    try {
      const r = await apiFetch(`/api/records?${query}`);
      if (!r.ok) return;
      const d = await r.json();
      if (request !== recordFetchId) return;
      const changed =
        query !== lastRecordQuery ||
        typeof d.version !== 'number' ||
        d.version !== lastRecordsVersion;
      lastRecordQuery = query;
      lastRecordsVersion = typeof d.version === 'number' ? d.version : lastRecordsVersion;
      CALL_RECORDS = Array.isArray(d.records) ? d.records : [];
      const tot = (recordTotal = Number(d.total || 0));
      matchingRecordTotal = Number(d.filtered_total ?? CALL_RECORDS.length);
      const models = [
        ...new Set([...(d.models || []), ...(recordModel ? [recordModel] : [])])
      ].sort();
      const select = $('recModelFilter');
      if (
        JSON.stringify([...select.options].slice(1).map((option) => option.value)) !==
        JSON.stringify(models)
      ) {
        select.replaceChildren(
          new Option('全部模型', ''),
          ...models.map((model) => new Option(model, model))
        );
      }
      select.value = recordModel;
      const okc = Number(d.ok_count || 0);
      const errc = Number(d.err_count || 0);
      $('navRecBadge').textContent = String(tot);
      $('fltRecAll').textContent = `全部 (${tot})`;
      $('fltRecOk').textContent = `成功 (${okc})`;
      $('fltRecErr').textContent = `失败 (${errc})`;
      $('recAvgTtft').textContent =
        d.avg_ttft != null ? `平均首字 ${Number(d.avg_ttft).toFixed(2)}s` : '平均首字 —';
      $('recAvgTps').textContent =
        d.avg_tps != null ? `平均速度 ${Number(d.avg_tps).toFixed(1)} tok/s` : '平均速度 —';
      $('recAvgCache').textContent =
        d.avg_cache_pct != null ? `平均缓存 ${Number(d.avg_cache_pct).toFixed(1)}%` : '平均缓存 —';
      if (changed) {
        const ids = new Set(CALL_RECORDS.map((row) => String(row.id)));
        openRecIds = Object.fromEntries(Object.entries(openRecIds).filter(([id]) => ids.has(id)));
        renderCallRecords(force);
      }
    } catch (e) {}
  }

  window.clearCallRecords = function () {
    if (!recordTotal) {
      showToast('当前没有可清空的调用记录');
      return;
    }
    openConfirmModal({
      title: `清空全部 ${recordTotal} 条调用记录？`,
      desc: '仅清空持久化调用明细列表，概览页历史聚合统计不受影响。清空后无法恢复。',
      confirmLabel: '清空调用记录',
      onConfirm: async () => {
        try {
          const r = await apiFetch('/api/records/clear', { method: 'POST' });
          if (r.ok) {
            openRecIds = {};
            await fetchRecords();
            showToast('已清空调用记录明细');
          } else {
            showToast('清空记录失败，请稍后重试。', { type: 'error' });
          }
        } catch (e) {
          showToast('无法连接服务器，清空失败，请检查网络后重试。', { type: 'error' });
        }
      }
    });
  };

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
  window.consumeConsoleModelScope = function () {
    const requested = pendingModelScope;
    pendingModelScope = '';
    return requested;
  };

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
      if (target === 'overview' && range) window.setRange(range, true);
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
    if (tab === 'params' && sub) window.setParamsSub(sub, true);
    else if (tab === 'logs' && sub) window.setLogsSub(sub, true);
    else {
      // Params and Logs already update the view in their subtab setters.
      if (tab === 'channel' && sub) window.setChannelSub(sub, true);
      updateView();
    }
    if (!skipUrl) syncUrlHash();
    if (tab === 'overview' && overviewDirty && lastStatsPayload) {
      renderOverview(lastStatsPayload);
      overviewDirty = false;
    }
  }

  function switchTab(tab, updateHash = true) {
    if (tab === 'runtime') activate('params', 'global', !updateHash);
    else if (tab === 'requests') activate('logs', 'requests', !updateHash);
    else if (Object.hasOwn(TAB_TITLES, tab))
      activate(tab, tab === 'logs' ? 'terminal' : tab === 'params' ? 'model' : null, !updateHash);
  }
  window.switchTab = switchTab;
  window.fetchStats = fetchStats;
  window.navigateHash = applyStateFromHash;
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

  /* ── Bootstrap ── */
  syncFxUi();
  syncSfxUi();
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
