/* =====================================================================
   agentplatform2api · Shared Theme Registry, Tab/Sub-Tab Reactive Scenic
   Worlds, Ambient FX & Transitions (100% Offline, Zero CDN)
   ===================================================================== */
(function (global) {
  'use strict';

  const THEMES = [
    {
      id: 'sky-day',
      name: '晴空汽水',
      short: '晴空',
      mode: 'day',
      eyecare: false,
      swatch: 'swatch-sky-day',
      vt: 'ripple',
      themeColor: '#dff3ff',
      shortDesc: '气泡玻璃',
      desc: '盛夏晴空玻璃汽水'
    },
    {
      id: 'paper-day',
      name: '宣纸茶寮',
      short: '茶寮',
      mode: 'day',
      eyecare: true,
      swatch: 'swatch-paper-day',
      vt: 'scroll',
      themeColor: '#e6dfd0',
      shortDesc: '茶纸低眩',
      desc: '宋韵宣纸 · 白天护眼'
    },
    {
      id: 'pop-day',
      name: '潮玩波普',
      short: '波普',
      mode: 'day',
      eyecare: false,
      swatch: 'swatch-pop-day',
      vt: 'slash',
      themeColor: '#fff5ce',
      shortDesc: '印刷撞色',
      desc: '孔版印刷潮玩海报'
    },
    {
      id: 'glass-day',
      name: '冰川琉璃',
      short: '冰川',
      mode: 'day',
      eyecare: false,
      swatch: 'swatch-glass-day',
      vt: 'lens',
      themeColor: '#eef2f7',
      shortDesc: '银白琉璃',
      desc: '极简银白光学液态玻璃'
    },
    {
      id: 'star-night',
      name: '极夜星图',
      short: '星图',
      mode: 'night',
      eyecare: false,
      swatch: 'swatch-star-night',
      vt: 'ripple',
      themeColor: '#060c18',
      shortDesc: '精密星盘',
      desc: '极夜寒空天文星图'
    },
    {
      id: 'lacquer-night',
      name: '黑漆绯金',
      short: '绯金',
      mode: 'night',
      eyecare: false,
      swatch: 'swatch-lacquer-night',
      vt: 'scroll',
      themeColor: '#10090c',
      shortDesc: '大漆嵌金',
      desc: '中式大漆海棠嵌金'
    },
    {
      id: 'vinyl-night',
      name: '午夜黑胶',
      short: '黑胶',
      mode: 'night',
      eyecare: true,
      swatch: 'swatch-vinyl-night',
      vt: 'iris',
      themeColor: '#171411',
      shortDesc: '低蓝黑胶',
      desc: '低蓝光黑胶 · 黑夜护眼'
    },
    {
      id: 'glass-night',
      name: '曜石流光',
      short: '曜石',
      mode: 'night',
      eyecare: false,
      swatch: 'swatch-glass-night',
      vt: 'lens',
      themeColor: '#0c0e12',
      shortDesc: '钛银黑曜',
      desc: '极简石墨钛银液态玻璃'
    }
  ];

  const LEGACY_MAP = {
    'sakura-day': 'paper-day',
    'sky-night': 'star-night',
    'sakura-night': 'lacquer-night',
    'hud-night': 'lacquer-night'
  };

  const SCENE_ALIAS = {
    login: 'overview',
    channel: 'channel-config',
    params: 'params-model',
    logs: 'logs-terminal'
  };

  let activeThemeId = 'sky-day';
  let activeTabId = 'overview';
  let activeCompact = false;

  function normalizeTheme(id) {
    let v = String(id || '');
    if (LEGACY_MAP[v]) v = LEGACY_MAP[v];
    if (THEMES.some((t) => t.id === v)) return v;
    return 'sky-day';
  }

  function normalizeSceneKey(key) {
    const raw = String(key || 'overview');
    return SCENE_ALIAS[raw] || raw;
  }

  function resolveInitialTheme() {
    let saved = '';
    try {
      saved = localStorage.getItem('ap2a_theme') || '';
    } catch (e) {}
    if (LEGACY_MAP[saved]) saved = LEGACY_MAP[saved];
    if (THEMES.some((t) => t.id === saved)) return saved;
    try {
      const legacy = localStorage.getItem('ap_theme');
      if (legacy === 'dark') return 'vinyl-night';
      if (global.matchMedia && global.matchMedia('(prefers-color-scheme: dark)').matches)
        return 'star-night';
    } catch (e) {}
    return 'sky-day';
  }

  function getThemeMeta(id) {
    const norm = normalizeTheme(id);
    return THEMES.find((t) => t.id === norm) || THEMES[0];
  }

  function syncThemeColorMeta(id) {
    const meta = getThemeMeta(id);
    let tag = document.querySelector('meta[name="theme-color"]');
    if (!tag) {
      tag = document.createElement('meta');
      tag.setAttribute('name', 'theme-color');
      document.head.appendChild(tag);
    }
    tag.setAttribute('content', meta.themeColor);
  }

  function isFxPaused() {
    try {
      return localStorage.getItem('ap2a_fx_paused') === '1';
    } catch (e) {
      return false;
    }
  }

  function applyFxPaused(paused) {
    const val = Boolean(paused);
    document.documentElement.setAttribute('data-fx-paused', val ? '1' : '0');
    try {
      localStorage.setItem('ap2a_fx_paused', val ? '1' : '0');
    } catch (e) {}
    return val;
  }

  /* =====================================================================
     PER-TAB & SUB-TAB SCENIC HORIZON ILLUSTRATIONS (6 THEMES x 7 VIEWS)
     Hero compositions sit in x = 600..1020 so both 390px mobile and
     1440px desktop viewports frame every motif cleanly without clipping.
     ===================================================================== */
  function buildTabSceneSvg(th, sceneKey) {
    return global.AP2A_THEME_SCENES.buildTabSceneSvg(th, normalizeSceneKey(sceneKey));
  }

  /* =====================================================================
     FULL-STAGE BASE WORLDS (Visible Center + Flanks on Both 390px Mobile & Desktop)
     ===================================================================== */
  function buildBaseWorldHtml(th) {
    return global.AP2A_THEME_SCENES.buildBaseWorldHtml(th);
  }

  function buildForegroundHtml(th, compact) {
    if (th === 'sky-day') {
      return compact
        ? `<span class="fx-bubble" style="--bx:12%;--bs:22px;--bd:11s;--bdelay:-2s;--bdrift:14px"></span>
           <span class="fx-bubble" style="--bx:74%;--bs:19px;--bd:12s;--bdelay:-3.8s;--bdrift:16px"></span>`
        : `<span class="fx-bubble" style="--bx:18%;--bs:22px;--bd:11.5s;--bdelay:-1.5s;--bdrift:14px"></span>
           <span class="fx-bubble" style="--bx:58%;--bs:18px;--bd:12.4s;--bdelay:-8.2s;--bdrift:12px"></span>
           <span class="fx-bubble" style="--bx:88%;--bs:24px;--bd:10.6s;--bdelay:-3.1s;--bdrift:-14px"></span>`;
    }
    if (th === 'paper-day') {
      return compact
        ? `<span class="fx-leaf" style="--lx:24%;--ls:16px;--ld:15s;--ldelay:-3s"></span>
           <span class="fx-leaf" style="--lx:80%;--ls:14px;--ld:17s;--ldelay:-9s"></span>`
        : `<span class="fx-leaf" style="--lx:26%;--ls:16px;--ld:15s;--ldelay:-2s"></span>
           <span class="fx-leaf" style="--lx:62%;--ls:14px;--ld:18s;--ldelay:-8s"></span>
           <span class="fx-leaf" style="--lx:88%;--ls:15px;--ld:16s;--ldelay:-12s"></span>`;
    }
    if (th === 'lacquer-night') {
      return compact
        ? `<span class="fx-gold-fleck" style="--gx:18%;--gs:6px;--gd:16s;--gdelay:-2s"></span>
           <span class="fx-gold-fleck" style="--gx:72%;--gs:5.5px;--gd:18s;--gdelay:-8s"></span>`
        : `<span class="fx-gold-fleck" style="--gx:24%;--gs:6px;--gd:16s;--gdelay:-2s"></span>
           <span class="fx-gold-fleck" style="--gx:58%;--gs:5.5px;--gd:17s;--gdelay:-6s"></span>
           <span class="fx-gold-fleck" style="--gx:86%;--gs:6.5px;--gd:15s;--gdelay:-11s"></span>`;
    }
    if (th === 'star-night') {
      return compact
        ? `<span class="fx-meteor" style="--my:14%;--mx:-8%;--md:7.5s;--mdelay:0.6s"></span>
           <span class="fx-star" style="--sx:14%;--sy:18%;--ss:12px;--sd:3.2s;--sdelay:-1s">✦</span>
           <span class="fx-star fx-star-alt" style="--sx:84%;--sy:22%;--ss:11px;--sd:4.0s;--sdelay:-2.4s">✦</span>`
        : `<span class="fx-meteor" style="--my:10%;--mx:-6%;--md:7.4s;--mdelay:0.6s"></span>
           <span class="fx-meteor" style="--my:26%;--mx:-12%;--md:10.6s;--mdelay:4.4s"></span>
           <span class="fx-star" style="--sx:24%;--sy:15%;--ss:12px;--sd:3.2s;--sdelay:-0.8s">✦</span>
           <span class="fx-star fx-star-alt" style="--sx:88%;--sy:14%;--ss:11px;--sd:3.8s;--sdelay:-2.1s">✦</span>
           <span class="fx-star" style="--sx:93%;--sy:48%;--ss:13px;--sd:4.2s;--sdelay:-1.4s">✦</span>`;
    }
    return '';
  }

  function renderThemeFx(id, opts) {
    const bg = document.getElementById('themeFxBg');
    const fg = document.getElementById('themeFx');
    if (!bg || !fg) return;
    const th = normalizeTheme(id);
    const compact = Boolean(opts && opts.compact);
    const tab = normalizeSceneKey(opts && opts.tab ? opts.tab : compact ? 'overview' : activeTabId);

    activeThemeId = th;
    activeCompact = compact;
    activeTabId = tab;

    bg.innerHTML = `
      ${buildBaseWorldHtml(th)}
      <div class="fx-scene-stage" id="fxSceneStage" data-scene-tab="${tab}">${buildTabSceneSvg(th, tab)}</div>
    `;
    fg.innerHTML = buildForegroundHtml(th, compact);
  }

  /* Smoothly swaps ONLY the tab/sub-tab reactive horizon scene (zero flicker on base/ambient) */
  function setSceneTab(tab) {
    const nextTab = normalizeSceneKey(tab);
    if (nextTab === activeTabId && document.getElementById('fxSceneStage')) return;
    activeTabId = nextTab;
    const stage = document.getElementById('fxSceneStage');
    if (!stage) {
      renderThemeFx(activeThemeId, { compact: activeCompact, tab: nextTab });
      return;
    }
    stage.setAttribute('data-scene-tab', nextTab);
    stage.classList.remove('is-entering');
    stage.innerHTML = buildTabSceneSvg(activeThemeId, nextTab);
    void stage.offsetWidth;
    stage.classList.add('is-entering');
  }

  /* ── Theme-Switch Ceremonial Micro-Burst (Only on Theme Change, Not Routine Clicks) ── */
  let burstHost = null;
  function spawnThemeSwitchBurst(x, y, themeId) {
    if (document.documentElement.getAttribute('data-fx-paused') === '1') return;
    if (global.matchMedia && global.matchMedia('(prefers-reduced-motion: reduce)').matches) return;
    if (typeof x !== 'number' || typeof y !== 'number' || (!x && !y)) return;
    if (!burstHost) {
      burstHost = document.createElement('div');
      burstHost.className = 'fx-burst-host';
      burstHost.setAttribute('aria-hidden', 'true');
      document.body.appendChild(burstHost);
    }
    const th = normalizeTheme(themeId);
    const count = 6;
    for (let i = 0; i < count; i++) {
      const el = document.createElement('span');
      const angle = ((Math.PI * 2) / count) * i + (Math.random() * 0.45 - 0.22);
      const dist = 20 + Math.random() * 22;
      const dx = Math.cos(angle) * dist;
      const dy = Math.sin(angle) * dist - 5;
      if (th === 'sky-day') {
        el.className = 'fx-burst-p dot-p fx-burst-sky' + (i % 2 ? ' alt' : '');
        el.style.setProperty('--bs', (5 + Math.random() * 4).toFixed(1) + 'px');
      } else if (th === 'star-night') {
        el.className = 'fx-burst-p fx-burst-star' + (i % 2 ? ' alt' : '');
        el.textContent = '✦';
        el.style.setProperty('--bs', (9 + Math.random() * 4).toFixed(1) + 'px');
      } else if (th === 'paper-day') {
        el.className = 'fx-burst-p leaf-p fx-burst-paper' + (i % 2 ? ' alt' : '');
        el.style.setProperty('--bs', (8 + Math.random() * 4).toFixed(1) + 'px');
      } else if (th === 'lacquer-night') {
        el.className = 'fx-burst-p fleck-p fx-burst-lacquer' + (i % 2 ? ' alt' : '');
        el.style.setProperty('--bs', (6 + Math.random() * 3.5).toFixed(1) + 'px');
      } else if (th === 'pop-day') {
        el.className =
          'fx-burst-p fx-burst-pop' + (i % 3 === 1 ? ' alt' : i % 3 === 2 ? ' alt2' : '');
        el.textContent = i % 2 ? '★' : '✦';
        el.style.setProperty('--bs', (10 + Math.random() * 4).toFixed(1) + 'px');
      } else if (th === 'glass-day' || th === 'glass-night') {
        el.className =
          'fx-burst-p dot-p ' +
          (th === 'glass-day' ? 'fx-burst-glass-day' : 'fx-burst-glass-night') +
          (i % 2 ? ' alt' : '');
        el.style.setProperty('--bs', (6 + Math.random() * 4).toFixed(1) + 'px');
      } else {
        el.className = 'fx-burst-p dot-p fx-burst-vinyl' + (i % 2 ? ' alt' : '');
        el.style.setProperty('--bs', (5 + Math.random() * 3).toFixed(1) + 'px');
      }
      el.style.setProperty('--bx0', x.toFixed(1) + 'px');
      el.style.setProperty('--by0', y.toFixed(1) + 'px');
      el.style.setProperty('--bdx', dx.toFixed(1) + 'px');
      el.style.setProperty('--bdy', dy.toFixed(1) + 'px');
      el.style.setProperty('--brot', Math.round((Math.random() - 0.5) * 160) + 'deg');
      burstHost.appendChild(el);
      setTimeout(() => el.remove(), 480);
    }
  }

  function suppressTransitionsBriefly() {
    const root = document.documentElement;
    root.classList.add('theme-vt-active');
    void root.offsetHeight;
    requestAnimationFrame(() => {
      requestAnimationFrame(() => {
        root.classList.remove('theme-vt-active');
      });
    });
  }

  let activeVT = null;
  function transitionTheme(nextId, ev, applyFn) {
    const id = normalizeTheme(nextId);
    const meta = getThemeMeta(id);
    const reduceMotion =
      (global.matchMedia && global.matchMedia('(prefers-reduced-motion: reduce)').matches) ||
      document.documentElement.getAttribute('data-fx-paused') === '1';

    let x = global.innerWidth / 2;
    let y = global.innerHeight / 2;
    if (ev && typeof ev.clientX === 'number' && (ev.clientX || ev.clientY)) {
      x = ev.clientX;
      y = ev.clientY;
    } else if (ev && ev.currentTarget && ev.currentTarget.getBoundingClientRect) {
      const rect = ev.currentTarget.getBoundingClientRect();
      x = rect.left + rect.width / 2;
      y = rect.top + rect.height / 2;
    }

    const runApply = () => {
      document.documentElement.setAttribute('data-theme', id);
      try {
        localStorage.setItem('ap2a_theme', id);
      } catch (e) {}
      syncThemeColorMeta(id);
      if (typeof applyFn === 'function') applyFn(id);
    };

    if (document.startViewTransition && !reduceMotion) {
      const endRadius = Math.hypot(
        Math.max(x, global.innerWidth - x),
        Math.max(y, global.innerHeight - y)
      );
      const root = document.documentElement;
      if (activeVT) {
        try {
          activeVT.skipTransition();
        } catch (e) {}
        activeVT = null;
      }
      root.style.setProperty('--vt-x', x + 'px');
      root.style.setProperty('--vt-y', y + 'px');
      root.style.setProperty('--vt-r', endRadius + 'px');
      root.setAttribute('data-vt-style', meta.vt || 'ripple');
      root.classList.add('theme-vt-active');
      try {
        const vt = document.startViewTransition(runApply);
        activeVT = vt;
        vt.finished
          .finally(() => {
            if (activeVT === vt) activeVT = null;
            root.classList.remove('theme-vt-active');
            root.removeAttribute('data-vt-style');
            spawnThemeSwitchBurst(x, y, id);
          })
          .catch(() => {});
        return;
      } catch (e) {
        root.classList.remove('theme-vt-active');
        root.removeAttribute('data-vt-style');
      }
    }

    suppressTransitionsBriefly();
    runApply();
    spawnThemeSwitchBurst(x, y, id);
  }

  /* ── Stitch v2 Art-Directed Animated Hero Stage Banners (Pure Offline SVG + CSS Motion) ── */
  function buildHeroStageSvg(th, tabKey) {
    return global.AP2A_THEME_SCENES.buildHeroStageSvg(normalizeTheme(th), tabKey);
  }

  function renderHeroStages(id) {
    if (typeof document === 'undefined') return;
    const th = normalizeTheme(id);
    const nodes = document.querySelectorAll('.page-hero-art');
    for (let i = 0; i < nodes.length; i++) {
      const el = nodes[i];
      const tabKey = el.getAttribute('data-hero-tab') || 'overview';
      // SVG paint servers are document-scoped, including in hidden panels.
      el.innerHTML = buildHeroStageSvg(th, tabKey).replaceAll('hs_', `hs_${i}_`);
    }
  }

  function renderThemePickerHtml(currentTheme, opts) {
    const cur = normalizeTheme(currentTheme);
    const layout = opts && opts.layout ? opts.layout : 'sidebar';
    const dayIcon = `<svg aria-hidden="true" viewBox="0 0 24 24" width="12" height="12" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="4"/><path d="M12 2v2m0 16v2M4.93 4.93l1.41 1.41m11.32 11.32 1.41 1.41M2 12h2m16 0h2M4.93 19.07l1.41-1.41m11.32-11.32 1.41-1.41"/></svg>`;
    const nightIcon = `<svg aria-hidden="true" viewBox="0 0 24 24" width="12" height="12" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M21 12.79A9 9 0 1 1 11.21 3 7 7 0 0 0 21 12.79z"/></svg>`;

    if (layout === 'sheet') {
      const card4 = (t) => {
        const active = t.id === cur;
        const metaInner = t.eyecare
          ? `<span class="eyecare-badge">护眼</span>`
          : `<span class="theme-card-sub">${t.shortDesc}</span>`;
        const ck = active
          ? `<span class="theme-card-check" aria-hidden="true"><svg viewBox="0 0 24 24" width="10" height="10" fill="none" stroke="currentColor" stroke-width="3.1" stroke-linecap="round" stroke-linejoin="round"><polyline points="20 6 9 17 4 12"/></svg></span>`
          : '';
        return `
          <button type="button" class="theme-card-3 theme-card-4 ${active ? 'active' : ''}" aria-pressed="${active ? 'true' : 'false'}" title="${t.name}（${t.desc}）" onclick="setTheme('${t.id}', event)">
            ${ck}
            <span class="swatch swatch-lg ${t.swatch}" aria-hidden="true"></span>
            <span class="theme-card-title-row">
              <span class="theme-card-name">${t.name}</span>
            </span>
            <span class="theme-card-meta-row">${metaInner}</span>
          </button>`;
      };
      const dayRow = THEMES.filter((t) => t.mode === 'day')
        .map(card4)
        .join('');
      const nightRow = THEMES.filter((t) => t.mode === 'night')
        .map(card4)
        .join('');
      return `
        <div class="theme-group">
          <div class="theme-group-head">${dayIcon}<span>日间主题</span></div>
          <div class="theme-row-3 theme-row-4">${dayRow}</div>
        </div>
        <div class="theme-group">
          <div class="theme-group-head">${nightIcon}<span>夜间主题</span></div>
          <div class="theme-row-3 theme-row-4">${nightRow}</div>
        </div>`;
    }

    if (layout === 'sidebar-compact') {
      const orb = (t) => `
        <button type="button" class="theme-orb-btn ${t.id === cur ? 'active' : ''}" aria-pressed="${t.id === cur ? 'true' : 'false'}" aria-label="${t.name}（${t.desc}）" title="${t.name}（${t.desc}）" onclick="setTheme('${t.id}', event)">
          <span class="swatch ${t.swatch}" aria-hidden="true"></span>
        </button>`;
      const dayOrbs = THEMES.filter((t) => t.mode === 'day')
        .map(orb)
        .join('');
      const nightOrbs = THEMES.filter((t) => t.mode === 'night')
        .map(orb)
        .join('');
      return `
        <div class="theme-orb-row" role="group" aria-label="日间主题">
          <span class="theme-orb-ico" title="日间">${dayIcon}</span>
          ${dayOrbs}
        </div>
        <div class="theme-orb-row" role="group" aria-label="夜间主题">
          <span class="theme-orb-ico" title="夜间">${nightIcon}</span>
          ${nightOrbs}
        </div>`;
    }

    const chip = (t) => `
      <button type="button" class="theme-chip ${t.id === cur ? 'active' : ''}" aria-pressed="${t.id === cur ? 'true' : 'false'}" title="${t.name}（${t.desc}）" onclick="setTheme('${t.id}', event)">
        <span class="swatch ${t.swatch}" aria-hidden="true"></span>
        <span class="truncate">${t.name}</span>
        ${t.eyecare ? '<span class="eyecare-badge-sm">护眼</span>' : ''}
      </button>`;
    const dayChips = THEMES.filter((t) => t.mode === 'day')
      .map(chip)
      .join('');
    const nightChips = THEMES.filter((t) => t.mode === 'night')
      .map(chip)
      .join('');
    return `
      <div class="theme-col">
        <div class="theme-col-head">${dayIcon}<span>白天</span></div>
        ${dayChips}
      </div>
      <div class="theme-col">
        <div class="theme-col-head">${nightIcon}<span>黑夜</span></div>
        ${nightChips}
      </div>`;
  }

  /* Apply saved fx-paused state immediately on script load */
  applyFxPaused(isFxPaused());

  global.AP2A_THEMES = {
    THEMES,
    LEGACY_MAP,
    normalizeTheme,
    resolveInitialTheme,
    getThemeMeta,
    syncThemeColorMeta,
    isFxPaused,
    applyFxPaused,
    renderThemeFx,
    renderHeroStages,
    setSceneTab,
    renderThemePickerHtml,
    spawnThemeSwitchBurst,
    transitionTheme
  };
})(window);
