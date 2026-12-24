/* =====================================================================
   agentplatform2api · Live Connectivity Test & Request Anatomy Lab
   ===================================================================== */
(function (global) {
  'use strict';

  global.createConsoleLab = function (ctx) {
    const {
      $,
      escHtml,
      fmtNum,
      apiFetch,
      showToast,
      switchTab,
      setChannelSub,
      getCurrentTab,
      getChannelSubMode,
      fetchStats,
      fetchRecords
    } = ctx;

    let CAPS = {};
    let labOptionsRevision = 0;
    let labOptionsPending = false;
    let credentialUsage = new Map();
    let credentialUsageLoading = null;

    function renderCredentialUsage() {
      document.querySelectorAll('[data-credential-usage]').forEach((el) => {
        const usage = credentialUsage.get(el.dataset.credentialUsage);
        el.textContent = usage?.calls == null ? '调用 —' : '调用 ' + fmtNum(usage.calls);
        if (usage?.ok != null && usage?.err != null) {
          el.textContent += ` · 成功 ${fmtNum(usage.ok)} · 失败 ${fmtNum(usage.err)}`;
        }
      });
    }

    function readCredentialTargets() {
      credentialUsageLoading ||= readJSON('/api/lab/targets')
        .then((data) => {
          const items = Array.isArray(data.items) ? data.items : [];
          credentialUsage = new Map(items.map((item) => [item.id, item]));
          renderCredentialUsage();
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
        if (
          revision !== labOptionsRevision ||
          getCurrentTab() !== 'channel' ||
          getChannelSubMode() !== 'test'
        )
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
        if (
          revision === labOptionsRevision &&
          getCurrentTab() === 'channel' &&
          getChannelSubMode() === 'test'
        )
          showToast(error.message, { type: 'error' });
        if (revision === labOptionsRevision && target) $('labTarget').selectedIndex = -1;
      } finally {
        if (revision === labOptionsRevision) {
          labOptionsPending = false;
          updateLabReady();
        }
      }
    }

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

    function onLabTargetChange() {
      updateLabReady();
      updateLabModelHint();
      updateLabTargetBadge();
      scheduleLabInspect();
    }
    function onLabModelChange() {
      updateLabReady();
      updateLabModelHint();
      scheduleLabInspect();
    }

    function openLab(selection) {
      switchTab('channel');
      setChannelSub('test', false, false);
      return loadLabOptions(selection);
    }

    function jumpToModelTest() {
      return openLab({ model: $('model-sel').value });
    }
    $('channelSubConfig').addEventListener('click', (event) => {
      const button = event.target.closest('[data-lab-credential]');
      if (button) openLab({ target: button.dataset.labCredential });
    });

    function setLabStream(isStream) {
      labStream = Boolean(isStream);
      $('labStreamYes').classList.toggle('active', labStream);
      $('labStreamNo').classList.toggle('active', !labStream);
      $('labStreamYes').setAttribute('aria-pressed', labStream ? 'true' : 'false');
      $('labStreamNo').setAttribute('aria-pressed', !labStream ? 'true' : 'false');
      scheduleLabInspect();
    }

    function toggleLabOptional() {
      const open = $('labOptionalArea').classList.toggle('open');
      if ($('labOptToggle'))
        $('labOptToggle').setAttribute('aria-expanded', open ? 'true' : 'false');
    }

    function toggleLabThought() {
      const box = $('labThoughtBox');
      if (!box) return;
      const collapsed = box.classList.toggle('collapsed');
      if ($('labThoughtToggleBtn'))
        $('labThoughtToggleBtn').setAttribute('aria-expanded', collapsed ? 'false' : 'true');
      if ($('labThoughtStateText'))
        $('labThoughtStateText').textContent = collapsed ? '展开' : '折叠';
    }

    function setLabView(view) {
      document.querySelectorAll('[data-labview]').forEach((b) => {
        const on = b.dataset.labview === view;
        b.classList.toggle('active', on);
        b.setAttribute('aria-selected', on ? 'true' : 'false');
      });
      document.querySelectorAll('.lab-subpanel').forEach((p) => p.classList.remove('active'));
      const panel = $('labView-' + view);
      if (panel) panel.classList.add('active');
    }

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
      } else if (m.meow_wrap) tags.push('小猫套壳');
      else if (m.sandbox_active) tags.push('抗截断传输');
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

    function openDataImageNewTab(src) {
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
    }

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

    async function runLabTest() {
      if (labAbortCtrl) {
        labAbortCtrl.abort();
        return;
      }

      if (!$('labModel').value) return showToast('请先选择测试模型', { type: 'error' });
      ++labInspectRevision;
      setLabView('stream');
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
            progressPhase === 'thought'
              ? `思考中 · ${sec}s`
              : `接收中 · ${bodyLength} 字 · ${sec}s`;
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
    }

    return {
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
    };
  };
})(window);
