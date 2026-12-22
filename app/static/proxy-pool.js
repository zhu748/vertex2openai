/* Same component for #proxies and the standalone /proxies window.
 * The credential form owns its drafts. Only the server owns saved bindings. */
(() => {
  'use strict';
  const root = document.getElementById('proxy-manager');
  if (!root) return;
  const standalone = document.body.classList.contains('pm-window');
  const esc = (s) =>
    String(s ?? '').replace(
      /[&<>"']/g,
      (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[c]
    );
  const button = (action, text, key = '', cls = '', disabled = false) =>
    `<button type="button" class="pm-btn ${cls}" data-pm-action="${action}" data-key="${esc(key)}" ${disabled ? 'disabled' : ''}>${esc(text)}</button>`;
  const popupLink =
    '<a href="/proxies" class="pm-btn" target="v2-proxies" data-pm-action="window">独立窗口 ↗</a>';
  const modes = {
    fixed: '手动固定',
    random: '随机固定',
    global: '跟随全局',
    custom: '自定义顺序',
    direct: '强制直连'
  };
  const byRow = new WeakMap();
  const results = new Map();
  let state = null,
    seq = 0,
    active = 'pool',
    target = 'both',
    job = null,
    saving = false,
    popup = null;
  let channel;
  try {
    channel = new BroadcastChannel('v2-proxy-revisions');
  } catch {}
  const dialog = document.createElement('dialog');
  dialog.className = 'pm-dialog';
  dialog.setAttribute('aria-labelledby', 'pm-heading');
  document.body.append(dialog);
  const notify = document.createElement('div');
  notify.className = 'pm-notice';
  notify.setAttribute('role', 'status');
  notify.hidden = true;
  document.body.append(notify);
  let timer;
  function message(text, error = false) {
    if (!dialog.open && !standalone && typeof window.showToast === 'function') {
      window.showToast(text, { type: error ? 'error' : 'info' });
      return;
    }
    const block = dialog.open ? dialog.querySelector('[role="alert"]') : notify;
    block.textContent = text;
    block.hidden = false;
    block.classList.toggle('pm-error', error);
    if (block === notify) {
      clearTimeout(timer);
      timer = setTimeout(() => (notify.hidden = true), 5000);
    }
  }
  async function request(path, method = 'GET', payload, signal) {
    const response = await fetch(path, {
      method,
      headers: payload ? { 'Content-Type': 'application/json' } : {},
      body: JSON.stringify(payload),
      cache: 'no-store',
      signal: signal || AbortSignal.timeout(30000)
    });
    if (response.status === 401) {
      if (standalone) location.reload();
      throw Error('登录已过期，请重新登录。');
    }
    const data = await response.json();
    if (!response.ok) {
      if (response.status === 409) refresh();
      throw Error(data.error || data.message || '请求失败，HTTP ' + response.status);
    }
    return data;
  }
  const refType = (ref) => (ref.startsWith('key:') ? 'Key' : 'Cookie');
  const node = (id) => state?.nodeMap.get(id);
  const account = (ref) => state?.accountMap.get(ref);
  const label = (a) => a.title + (a.note ? ' · ' + a.note : '');
  function locationLabel(a) {
    if (!a) return '等待同步';
    if (a.mode === 'global') return '跟随全局 · ' + (state.global[0]?.address || '直连');
    if (a.mode === 'custom') return '自定义顺序 · ' + a.custom.length + ' 条';
    if (a.mode === 'direct') return '强制直连';
    const n = node(a.node);
    return n
      ? modes[a.mode] + ' · ' + n.name + (n.enabled ? '' : ' · 已停用')
      : '等待分配 · 已暂停';
  }
  const slotKey = (n, t) => n.id + ':' + n.version + ':' + t;
  const accountKey = (a, t) =>
    a.node ? slotKey(node(a.node), t) : state.revision + ':' + a.ref + ':' + t;
  const canUse = (a) => (a && !['fixed', 'random'].includes(a.mode)) || !!node(a?.node)?.enabled;
  function publish(data) {
    if (!Array.isArray(data.nodes) || !Array.isArray(data.accounts) || !data.revision)
      throw Error('代理数据不完整，请刷新。');
    if (state?.revision === data.revision) return;
    const previous = state;
    const counters = { Key: 0, Cookie: 0 };
    for (const a of data.accounts) {
      const kind = refType(a.ref);
      a.title = kind + ' ' + ++counters[kind];
    }
    data.nodeMap = new Map(data.nodes.map((n) => [n.id, n]));
    data.accountMap = new Map(data.accounts.map((a) => [a.ref, a]));
    for (const a of data.accounts) {
      const n = data.nodeMap.get(a.node);
      if (n) n.bound = (n.bound || 0) + 1;
    }
    state = data;
    if (
      previous &&
      !standalone &&
      previous.global_version !== data.global_version &&
      window.settingsLoaded
    )
      window.loadParams?.();
    render();
    renderQuick();
    if (dialog.open && dialog.dataset.revision !== data.revision)
      message('配置已更新。请关闭此窗口并重新核对后保存，当前选择已保留。', true);
  }
  async function refresh() {
    const order = ++seq;
    try {
      const next = await request('/api/proxies');
      if (order === seq) publish(next);
    } catch (error) {
      if (order === seq) {
        if (!state)
          root.innerHTML = `<div class="pm-box">${esc(error.message)} ${button('refresh', '重试')}</div>`;
        else message(error.message, true);
      }
    }
  }
  function changed() {
    channel?.postMessage({ type: 'refresh' });
    refresh();
  }
  if (channel)
    channel.onmessage = ({ data }) => {
      if (data?.type === 'measurement') {
        const n = node(data.id);
        if (!n || n.version !== data.version || !['vertex', 'cookie'].includes(data.target)) return;
        const key = slotKey(n, data.target);
        if (results.get(key)?.wait || !Number.isFinite(data.latency)) return;
        remember(key, {
          ok: data.ok === true,
          failed: data.ok !== true,
          latency_ms: data.latency,
          status_code: data.status,
          setup_ms: data.setup,
          message: data.ok ? '连通通过' : '另一窗口测试未通过',
          time: new Date().toLocaleTimeString('zh-CN', { hour12: false })
        });
        updateMeasurements(n);
        renderQuick();
        return;
      }
      if (data?.type === 'refresh' && (!data.revision || data.revision !== state?.revision))
        refresh();
    };
  window.addEventListener('focus', () => {
    if (!saving) refresh();
  });
  window.addEventListener('pageshow', (e) => {
    if (e.persisted) refresh();
  });
  async function write(path, method, fields, success = '已保存', revision = state.revision) {
    if (saving) return;
    if (revision !== state.revision) throw Error('配置已更新，请重新核对。');
    saving = true;
    try {
      const result = await request(path, method, { revision, ...fields });
      ++seq;
      if (dialog.open) dialog.close();
      publish(result);
      channel?.postMessage({ type: 'refresh', revision: result.revision });
      message(success);
    } finally {
      saving = false;
    }
  }
  function attach(box, records, kind) {
    [...box.children].forEach((row, i) => {
      const rec = records[i];
      if (!rec) return;
      const ref = kind === 'key' ? rec.proxy_ref : rec.id ? 'cookie:' + rec.id : '';
      const slot = document.createElement('div');
      slot.className = 'pm-quick';
      byRow.set(slot, { rec, ref, kind });
      row.querySelector('.key-head')?.after(slot);
      if (!ref) {
        const field = document.createElement('input');
        field.type = 'hidden';
        field.className = 'pm-choice';
        field.id = 'pm-' + kind + '-' + i;
        field.value = rec.proxy_choice || '';
        slot.after(field);
      }
    });
    renderQuick();
  }
  function renderQuick() {
    for (const el of document.querySelectorAll('.pm-quick')) {
      const { rec, ref, kind } = byRow.get(el);
      const a = ref ? account(ref) : null;
      const t = kind === 'key' ? 'vertex' : 'cookie';
      const key = canUse(a) ? accountKey(a, t) : '';
      const text = ref
        ? locationLabel(a)
        : rec.proxy_choice
          ? modes[rec.proxy_choice] + ' ' + (node(rec.proxy_node)?.name || '') + ' · 待保存'
          : state?.auto_assign
            ? '保存时随机固定'
            : '新账号 · 待保存';
      el.innerHTML = `<span class="pm-route">${esc(text)}</span>${key ? resultHTML(key) : ''}<div class="pm-tools">${button('quick-test', '测速', ref, '', !!job || !canUse(a))}${button('pick', '切换代理', ref, '', !state || (!!ref && !a))}</div>`;
      const old = el.parentElement.querySelector('.account-proxy-field');
      if (old) {
        let hint = old.querySelector('.pm-hint');
        if (!hint) {
          hint = document.createElement('div');
          hint.className = 'pm-hint';
          old.prepend(hint);
        }
        hint.textContent =
          a?.linked || (rec.proxy_choice && rec.proxy_choice !== 'custom')
            ? '当前使用上方代理策略。切换到「自定义顺序」后才会使用下方配置。'
            : '';
      }
    }
  }
  function resultHTML(key) {
    const r = results.get(key);
    if (!r) return '';
    if (r.wait) return '<span class="pm-muted">测速中…</span>';
    const latency = r.ok ? r.latency_ms + ' ms' : r.cancel ? '已停止' : '失败';
    const detail = [r.message, r.setup_ms ? '准备 ' + r.setup_ms + ' ms' : '', r.time]
      .filter(Boolean)
      .join(' · ');
    return `<span class="${r.ok ? 'pm-ok' : 'pm-error'}" title="${esc(detail)}">${esc(latency)}${!r.ok && !r.cancel ? ' · ' + esc(r.message) : ''}</span>`;
  }
  function measurements(n) {
    return ['vertex', 'cookie']
      .map((t) => {
        const key = slotKey(n, t),
          r = results.get(key);
        return `<div><span class="pm-muted">${t === 'vertex' ? 'Vertex' : 'Cookie'}</span> ${resultHTML(key) || '未测'}${r?.time ? `<small>${esc(r.time)}${r.status_code ? ' · HTTP ' + esc(r.status_code) : ''}${r.setup_ms ? ' · 准备 ' + esc(r.setup_ms) + ' ms' : ''}</small>` : ''}</div>`;
      })
      .join('');
  }
  function render() {
    if (!state) return;
    const { nodes, accounts } = state;
    const order = state.global;
    const count = accounts.filter((a) => a.node).length;
    root.innerHTML = `<div class="pm-top${standalone ? '' : ' page-header has-hero-stage'}">${standalone ? '' : '<div class="page-hero-art" data-hero-tab="proxies" aria-hidden="true"></div>'}<div class="page-title-wrap"><h1 class="page-title">${standalone ? '' : '<span class="title-ico" aria-hidden="true"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.75" stroke-linecap="round"><rect x="8" y="2" width="8" height="6" rx="2"/><rect x="2" y="16" width="7" height="6" rx="2"/><rect x="15" y="16" width="7" height="6" rx="2"/><path d="M12 8v4M5.5 16v-4h13v4"/></svg></span>'}代理管理</h1><p class="page-desc">${nodes.filter((n) => n.enabled).length} / ${nodes.length} 个节点启用 · ${count} 个账号已固定</p></div>
      <div class="pm-tools header-controls">${standalone ? '<a class="pm-btn" href="/#channel" target="_blank" rel="noopener">打开凭证页 ↗</a>' : popupLink}
      ${button('refresh', '刷新')}${button('add', '＋ 添加 / 批量导入', '', 'pm-primary')}</div></div>
      <div class="pm-toolbar">
        <div class="pm-tools">${button('pool', '代理池', '', active === 'pool' ? 'pm-selected' : '')}${button('global', '全局顺序 · ' + order.length, '', active === 'global' ? 'pm-selected' : '')}</div>
        <div class="pm-tools"><label class="pm-check"><input type="checkbox" id="pm-auto" ${state.auto_assign ? 'checked' : ''}>新增账号自动随机固定</label>${button('allocate', '随机固定分配', '', 'pm-primary')}</div>
      </div>
      ${active === 'global' ? globalHTML(order) : poolHTML(nodes)}`;
    if (!standalone) {
      window.AP2A_THEMES?.renderHeroStages?.(
        document.documentElement.getAttribute('data-theme') || 'sky-day'
      );
    }
  }
  function globalHTML(order) {
    return `<div class="pm-box"><div class="pm-toolbar"><h2>全局出口顺序</h2>${button('source', '从全局导入代理池', 'global', '', !order.length)}</div>
      <p>跟随全局的账号从第一条开始尝试。列表为空时直连。池内节点需要手动加入。</p>
      ${order.map((item, i) => `<div class="pm-line"><div>${i + 1}. ${esc(node(item.id)?.name || '独立地址')}<small>${esc(item.address)}</small></div><div class="pm-tools">${button('up', '上移', i, '', i === 0)}${button('down', '下移', i, '', i === order.length - 1)}${button('unlink', '移除', i, 'pm-danger')}</div></div>`).join('')}
      <div class="pm-tools pm-extra"><select id="pm-global-node" aria-label="选择全局代理"><option value="">选择池内节点</option>${state.nodes
        .filter((n) => n.enabled && !order.some((item) => item.id === n.id))
        .map((n) => `<option value="${n.id}">${esc(n.name)}</option>`)
        .join('')}</select>${button('append', '加入全局顺序')}</div></div>`;
  }
  function poolHTML(nodes) {
    return `<div class="pm-box"><div class="pm-toolbar"><div class="pm-tools">
      <select id="pm-target" aria-label="测速目标" ${job ? 'disabled' : ''}>${[
        ['both', '双通道'],
        ['vertex', 'Vertex'],
        ['cookie', 'Cookie']
      ]
        .map(([v, s]) => `<option value="${v}" ${v === target ? 'selected' : ''}>${s}</option>`)
        .join('')}</select>
      ${job ? button('stop', '停止测速', '', 'pm-danger') : button('all', '全部测速', '', '', !nodes.length) + button('failed', '重测失败', '', '', !nodes.length)}</div>
      <span class="pm-muted" role="status" id="pm-progress">${job ? '已完成 ' + job.done + ' / ' + job.total : 'HTTPS 延迟 · 不消耗模型额度'}</span></div>
      ${
        nodes.length
          ? nodes
              .map(
                (n) => `<article class="pm-node" data-node="${n.id}">
        <div><div class="pm-tools"><h2>${esc(n.name)}</h2><span class="${n.enabled ? 'pm-ok' : 'pm-error'}">${n.enabled ? '启用' : '停用'}</span></div><small>${esc(n.address)}</small></div>
        <div class="pm-measure">${measurements(n)}</div>
        <div class="pm-tools">${button('test', '测速', n.id, '', !!job)}${button('bind', '绑定账号 · ' + (n.bound || 0), n.id, 'pm-selected')}${button('edit', '编辑', n.id)}${button('enable', n.enabled ? '停用' : '启用', n.id)}${button('delete', '删除', n.id, 'pm-danger')}</div>
      </article>`
              )
              .join('')
          : `<div class="pm-empty"><h2>尚未添加代理</h2><p>粘贴代理链接，或将已有的全局代理导入池中。导入不会修改原有路由。</p><div class="pm-tools">${button('add', '添加代理', '', 'pm-primary')}${button('source', '导入全局代理', 'global', '', !state.global.length)}</div></div>`
      }
      </div><p class="pm-muted">测速只检查目标站连通性。固定节点临时失效时保留绑定，停用后暂停关联账号。</p>`;
  }

  function show(title, content, action, confirmText = '保存') {
    dialog.dataset.revision = state.revision;
    dialog.innerHTML = `<form autocomplete="off"><h2 id="pm-heading">${esc(title)}</h2>
        <div class="pm-body">${content}</div><div role="alert" hidden></div>
        <footer class="pm-tools">${button('close', action ? '取消' : '关闭')}${action ? `<button class="pm-btn pm-primary" type="submit">${esc(confirmText)}</button>` : ''}</footer></form>`;
    const form = dialog.querySelector('form');
    form.onsubmit = async (e) => {
      e.preventDefault();
      if (!action || saving || form.dataset.busy) return;
      form.dataset.busy = '1';
      const submit = form.querySelector('[type=submit]');
      submit.disabled = true;
      try {
        if (dialog.dataset.revision !== state.revision)
          throw Error('代理配置已变化，请重新打开并核对。');
        await action(new FormData(form));
      } catch (error) {
        message(error.message, true);
      } finally {
        delete form.dataset.busy;
        submit.disabled = false;
      }
    };
    if (!dialog.open) dialog.showModal();
    dialog.querySelector('.pm-body').scrollTop = 0;
  }
  const radio = (value, title, hint, checked = false, disabled = false) =>
    `<label class="pm-option"><input name="mode" type="radio" required value="${esc(value)}" ${checked ? 'checked' : ''} ${disabled ? 'disabled' : ''}><span>${esc(title)}<small>${esc(hint)}</small></span></label>`;
  function pick(ref, el) {
    const draft = byRow.get(el);
    const a = account(ref);
    if (!a && !draft) throw Error('账号已移除，请刷新。');
    const mode = a?.mode || draft?.rec.proxy_choice || (state.auto_assign ? 'random' : 'global');
    const current = a?.node || draft?.rec.proxy_node;
    const enabled = state.nodes.filter((n) => n.enabled);
    const testTarget = (ref ? refType(ref) === 'Key' : draft?.kind === 'key') ? 'vertex' : 'cookie';
    const options = state.nodes
      .map((n) => {
        const r = results.get(slotKey(n, testTarget));
        return radio(
          n.id,
          n.name,
          n.address +
            ' · 已绑 ' +
            (n.bound || 0) +
            ' 个账号 · ' +
            (!n.enabled ? '已停用' : r?.ok ? r.latency_ms + ' ms' : r?.failed ? '未通过' : '未测'),
          mode === 'fixed' && current === n.id && n.enabled,
          !n.enabled
        );
      })
      .join('');
    const special =
      radio(
        'random',
        '随机固定',
        mode === 'random' && current
          ? '保持 ' + (node(current)?.name || '原绑定')
          : '分配一次，重启保持不变',
        mode === 'random' && enabled.length > 0,
        !enabled.length
      ) +
      radio(
        'global',
        '跟随全局',
        state.global[0]?.address || '全局未配置，将直连',
        mode === 'global'
      ) +
      radio('custom', '自定义顺序', '使用账号编辑区内的专属列表和回退策略', mode === 'custom') +
      radio('direct', '强制直连', '此账号不使用代理', mode === 'direct');
    show(
      a ? '切换代理 · ' + label(a) : '新账号代理策略',
      `<p>${a ? '当前使用 ' + esc(locationLabel(a)) : '随账号列表一起保存'}</p>${options || '<p>代理池中没有已启用节点。</p>'}${special}`,
      async (fields) => {
        const choice = fields.get('mode');
        const value = Object.hasOwn(modes, choice) ? choice : 'fixed';
        const id = value === 'fixed' ? choice : '';
        if (!ref) {
          if (!el.isConnected) throw Error('账号列表已更新，请重新选择。');
          draft.rec.proxy_choice = value;
          draft.rec.proxy_node = id;
          el.nextElementSibling.value = value;
          renderQuick();
          window.consoleForms?.refresh();
          dialog.close();
          message('已应用到账号草稿，请保存账号列表。');
        } else
          await write(
            '/api/proxy-bindings',
            'PATCH',
            { refs: [ref], mode: value, node: id },
            '代理绑定已保存'
          );
      },
      a ? '保存绑定' : '应用到草稿'
    );
  }
  function edit(n) {
    const assigned = n ? state.accounts.filter((a) => a.node === n.id) : [];
    const sourceOptions = state.accounts
      .filter((a) => a.custom.some((url) => !url.startsWith('direct')))
      .map((a) => `<option value="${esc(a.ref)}">${esc(label(a))} · ${a.custom.length} 条</option>`)
      .join('');
    show(
      n ? '编辑节点' : '添加 / 批量导入',
      `${
        n
          ? `<p>${esc(n.address)} · 已绑定 ${assigned.length} 个账号。修改地址后，这些账号将使用新出口。</p>`
          : `<label>导入来源<select name="source"><option value="">粘贴地址或节点链接</option><option value="global">全局代理列表</option>${sourceOptions}</select></label>`
      }
      <div id="pm-inputs">
      <label>备注 <input name="name" value="${esc(n?.name)}" maxlength="80" placeholder="单条添加时可填写，如 东京 01" ${n ? 'required' : ''}></label>
      ${n ? '' : '<label>无协议地址默认使用<select name="scheme"><option>socks5</option><option>http</option><option>https</option><option>socks5h</option><option>socks4</option></select></label>'}
      <label>${n ? '替换完整地址（留空保留原地址与密码）' : '代理地址，每行一条'}<textarea autocomplete="off" name="text" rows="${n ? 3 : 5}" spellcheck="false" placeholder="socks5://用户名:密码@主机:端口#备注"></textarea></label></div>
      <p id="pm-source-info">支持 HTTP、SOCKS、节点分享链接、TURN、SSTP 和 JSON 数组。按完整连接配置去重，每次最多 200 条。</p>`,
      async (fields) => {
        if (n)
          return write(
            '/api/proxies/' + n.id,
            'PATCH',
            { text: fields.get('text').trim(), name: fields.get('name') },
            '节点已更新'
          );
        const source = fields.get('source');
        const payload = source ? { source } : Object.fromEntries(fields);
        if (!source && !payload.text.trim()) throw Error('请粘贴代理或选择已有来源。');
        const before = state.nodes.length;
        await write('/api/proxies', 'POST', payload, '已添加节点');
        active = 'pool';
        render();
        message('已新增 ' + (state.nodes.length - before) + ' 个代理，原绑定保持不变。');
      },
      n ? '保存修改' : '加入代理池'
    );
    const source = dialog.querySelector('[name=source]');
    if (source)
      source.onchange = () => {
        dialog.querySelector('#pm-inputs').hidden = !!source.value;
        const urls =
          source.value === 'global'
            ? state.global.map((g) => g.address)
            : account(source.value)?.custom;
        dialog.querySelector('#pm-source-info').textContent = urls
          ? '导入副本，原配置保持不变。直连将跳过。 ' + urls.join('、')
          : '支持每行一条、JSON 数组或节点分享链接。';
      };
  }
  function selectAccounts(n) {
    const all = state.accounts;
    const candidates = n
      ? all.filter((a) => a.node !== n.id)
      : all.filter((a) => a.mode === 'global' || (a.mode === 'random' && !a.node));
    const bound = n ? all.filter((a) => a.node === n.id) : [];
    const allow = candidates.length && (!n || n.enabled);
    const lines = bound
      .map(
        (a) =>
          `<div class="pm-line"><div>${esc(label(a))}<small>${modes[a.mode]}</small></div>${button('change', '切换代理', a.ref)}</div>`
      )
      .join('');
    const list = candidates
      .map(
        (a) =>
          `<label class="pm-option"><input type="checkbox" name="refs" value="${esc(a.ref)}" ${n ? '' : 'checked'}><span>${esc(label(a))}${a.enabled ? '' : ' · 已停用'}<small>${esc(locationLabel(a))}</small></span></label>`
      )
      .join('');
    show(
      n ? '绑定账号 · ' + n.name : '随机固定分配',
      `${n ? '<h3>已绑定 ' + bound.length + ' 个账号</h3>' + lines : '<p>只分配跟随全局和等待分配的账号，已有固定绑定保持不变。不同账号可能分到同一节点。</p>'}
      ${allow ? `<h3>选择要${n ? '改为手动固定' : '分配'}的账号</h3><div class="pm-tools">${['全部', 'Key', 'Cookie', '清空'].map((k) => button('select', k, k)).join('')}</div>${list}` : `<p>${n && !n.enabled ? '请先启用此节点。' : '没有待分配的账号。'}</p>`}`,
      allow
        ? async (fields) => {
            const refs = fields.getAll('refs');
            if (!refs.length) throw Error('请勾选账号。');
            if (n)
              return write(
                '/api/proxy-bindings',
                'PATCH',
                { refs, mode: 'fixed', node: n.id },
                '已绑定 ' + refs.length + ' 个账号'
              );
            await preview({ refs });
          }
        : null,
      n ? '保存绑定' : '预览分配'
    );
  }
  async function preview(fields) {
    const revision = state.revision;
    const { plan, global_removed, global_copy, copies } = await request(
      '/api/proxies/preview',
      'POST',
      {
        revision,
        ...fields
      }
    );
    if (revision !== state.revision) throw Error('配置发生变化，请重新预览。');
    const n = node(fields.delete_id);
    const rows = Object.entries(plan)
      .map(
        ([ref, id]) =>
          `<div class="pm-line"><div>${esc(label(account(ref)))}<small>${esc(locationLabel(account(ref)))}</small></div><strong>→ ${esc(node(id)?.name || '等待分配，将暂停使用')}</strong></div>`
      )
      .join('');
    show(
      n ? '删除 ' + n.name : '确认随机分配',
      `<p>将调整 ${Object.keys(plan).length} 个账号。其他绑定保持不变。</p>
      ${global_removed ? `<p class="pm-error">此节点将从全局顺序中移除。${state.global.length === 1 ? '跟随全局的账号将直连。' : ''}</p>` : ''}
      ${global_copy ? '<p>全局顺序中仍保留此地址的独立副本。</p>' : ''}
      ${copies.length ? `<p>以下账号仍保留独立地址副本，删除不会修改这些副本。${esc(copies.map((ref) => label(account(ref))).join('、'))}</p>` : ''}${rows}`,
      () =>
        write(
          '/api/proxies/apply',
          'POST',
          { ...fields, plan },
          n ? '已删除并处理受影响的账号' : '已随机分配并保存',
          revision
        ),
      n ? '确认删除' : '确认分配'
    );
  }

  function remember(key, result) {
    results.delete(key);
    results.set(key, result);
    while (results.size > 1536) results.delete(results.keys().next().value);
  }
  function updateMeasurements(n) {
    const box = root.querySelector(`[data-node="${n.id}"] .pm-measure`);
    if (box) box.innerHTML = measurements(n);
  }
  async function probe(action, id) {
    if (job) throw Error('已有测速任务，请稍后再试。');
    const tasks = [];
    const revision = state.revision;
    if (action === 'quick-test') {
      const a = account(id),
        t = refType(id) === 'Key' ? 'vertex' : 'cookie';
      if (!canUse(a)) throw Error('当前代理已停用或待分配。');
      tasks.push({ key: accountKey(a, t), payload: { ref: id, target: t, revision } });
    } else {
      for (const n of state.nodes) {
        if (action === 'test' && n.id !== id) continue;
        for (const t of target === 'both' ? ['vertex', 'cookie'] : [target]) {
          const key = slotKey(n, t);
          if (action === 'failed' && !results.get(key)?.failed) continue;
          tasks.push({ key, payload: { node_id: n.id, target: t, revision } });
        }
      }
    }
    if (!tasks.length) return message('当前没有需要重测的节点。');
    const controller = new AbortController();
    job = { controller, done: 0, total: tasks.length };
    if (action === 'quick-test') remember(tasks[0].key, { wait: true });
    let cursor = 0;
    render();
    renderQuick();
    async function worker() {
      while (cursor < tasks.length && !controller.signal.aborted) {
        const { key, payload } = tasks[cursor++];
        remember(key, { wait: true });
        if (payload.node_id && node(payload.node_id)) updateMeasurements(node(payload.node_id));
        let r;
        try {
          r = await request(
            '/api/proxy/test',
            'POST',
            payload,
            AbortSignal.any([controller.signal, AbortSignal.timeout(65000)])
          );
        } catch (error) {
          r = { ok: false, cancel: controller.signal.aborted, message: error.message };
        }
        if (controller.signal.aborted) r = { ok: false, cancel: true };
        if (state.revision === revision) {
          remember(key, {
            ...r,
            failed: !r.ok && !r.cancel,
            time: new Date().toLocaleTimeString('zh-CN', { hour12: false })
          });
        } else {
          results.delete(key);
          controller.abort();
        }
        job.done++;
        const progress = document.getElementById('pm-progress');
        if (progress) progress.textContent = '已完成 ' + job.done + ' / ' + tasks.length;
        const n = node(payload.node_id || account(payload.ref)?.node);
        if (n && !controller.signal.aborted) {
          updateMeasurements(n);
          // Share only numeric timings and status for matching saved nodes.
          channel?.postMessage({
            type: 'measurement',
            id: n.id,
            version: n.version,
            target: payload.target,
            ok: r.ok === true,
            latency: Number(r.latency_ms || 0),
            setup: Number(r.setup_ms || 0),
            status: Number(r.status_code || 0)
          });
        }
      }
    }
    try {
      await Promise.all(Array.from({ length: Math.min(3, tasks.length) }, worker));
      message(
        controller.signal.aborted
          ? '测速已停止'
          : '测速完成 · ' +
              tasks.filter((t) => results.get(t.key)?.ok).length +
              ' / ' +
              tasks.length +
              ' 可达'
      );
    } finally {
      job = null;
      render();
      renderQuick();
    }
  }
  function openWindow() {
    if (popup && !popup.closed) {
      popup.focus();
      return;
    }
    popup = window.open(
      '/proxies',
      'v2-proxies',
      'popup=yes,width=960,height=820,resizable=yes,scrollbars=yes'
    );
    if (!popup) {
      window.switchTab?.('proxies');
      message('浏览器已拦截独立窗口，已在当前页打开。也可用链接打开新标签页。');
    }
  }
  async function handle(control) {
    const { pmAction: action, key } = control.dataset;
    if (action === 'page') return window.switchTab('proxies');
    if (action === 'window') return openWindow();
    if (action === 'refresh') return refresh();
    if (action === 'close' && !saving) return dialog.close();
    if (action === 'stop') return job?.controller.abort();
    if (!state || saving) return;
    if (['quick-test', 'test', 'all', 'failed'].includes(action)) return probe(action, key);
    if (['pool', 'global'].includes(action)) {
      active = action;
      render();
      return;
    }
    if (action === 'add') return edit();
    if (action === 'source') {
      edit();
      const s = dialog.querySelector('[name=source]');
      s.value = key;
      s.onchange();
      return;
    }
    if (action === 'pick' || action === 'change') return pick(key, control.closest('.pm-quick'));
    if (action === 'allocate') return selectAccounts();
    if (action === 'select') {
      dialog
        .querySelectorAll('input[name=refs]')
        .forEach((box) => (box.checked = key === '全部' || refType(box.value) === key));
      return;
    }
    if (['append', 'up', 'down', 'unlink'].includes(action)) {
      const order = state.global.map((g) => g.id),
        i = Number(key);
      if (action === 'append') {
        const id = document.getElementById('pm-global-node').value;
        if (!id) throw Error('请先选择节点。');
        order.push(id);
      } else if (action === 'unlink') {
        if (
          order.length === 1 &&
          !confirm('移除后，全局列表将为空，跟随全局的账号将直连。确定移除？')
        )
          return;
        order.splice(i, 1);
      } else {
        const other = i + (action === 'up' ? -1 : 1);
        [order[i], order[other]] = [order[other], order[i]];
      }
      return write('/api/proxies', 'PATCH', { order }, '全局顺序已保存');
    }
    const n = node(key);
    if (!n) return;
    if (action === 'edit') return edit(n);
    if (action === 'bind') return selectAccounts(n);
    if (action === 'enable') {
      if (n.enabled && state.global.some((g) => g.id === n.id))
        throw Error('请先从全局顺序移除此节点。');
      if (n.enabled && !confirm('停用后将暂停关联的固定账号，保留绑定。确定停用？')) return;
      return write('/api/proxies/' + key, 'PATCH', { enabled: !n.enabled });
    }
    if (action === 'delete') {
      if (state.accounts.some((a) => a.node === key && a.mode === 'fixed')) {
        selectAccounts(n);
        message('请先切换手动固定的账号，再删除此代理。', true);
        return;
      }
      return preview({ delete_id: key });
    }
  }
  document.addEventListener('click', (e) => {
    const control = e.target.closest('[data-pm-action]');
    if (!control || (control.tagName === 'A' && (e.metaKey || e.ctrlKey || e.shiftKey))) return;
    e.preventDefault();
    handle(control).catch((error) => message(error.message, true));
  });
  root.addEventListener('change', (e) => {
    if (e.target.id === 'pm-target') target = e.target.value;
    if (e.target.id === 'pm-auto') {
      const next = e.target.checked;
      e.target.checked = state.auto_assign;
      if (next && !state.nodes.some((n) => n.enabled)) return message('请先添加并启用代理。', true);
      write('/api/proxies', 'PATCH', { auto_assign: next }, '新账号分配策略已保存').catch((error) =>
        message(error.message, true)
      );
    }
  });
  dialog.addEventListener('cancel', (e) => {
    if (saving) e.preventDefault();
  });
  dialog.addEventListener('close', () => {
    if (!dialog.open) dialog.replaceChildren();
  });
  window.proxyPool = { attach, refresh, changed };
  refresh();
})();
