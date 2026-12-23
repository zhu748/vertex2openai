/* Model settings, capability rendering and per-model drafts. Requires dashboard.js. */
(() => {
  let CAPS = {},
    curAR = '';
  let GLOBAL_SETTINGS = {},
    OVERRIDES = {},
    SAVED_MODEL_OVERRIDES = {},
    BUILTIN_OVERRIDES = {},
    MODEL_OVERRIDE_FALLBACKS = {},
    MODEL_CATALOG = new Set();
  const SETTINGS_SCHEMA = JSON.parse(
    document.querySelector('meta[name="console-settings"]').content
  );
  const RUNTIME_NUMERIC_KEYS = [
    ...document.querySelectorAll('#view-runtime input[type="number"][id]')
  ].map((input) => input.id);
  function runtimeNumericValue(key, raw) {
    return raw === '' ? SETTINGS_SCHEMA.numeric_defaults[key] : Number(raw);
  }
  const PER_MODEL_KEYS = SETTINGS_SCHEMA.model_keys;
  const COMMON_ARS = [
    '1:1',
    '3:2',
    '2:3',
    '3:4',
    '4:3',
    '4:5',
    '5:4',
    '9:16',
    '16:9',
    '21:9',
    '1:4',
    '4:1',
    '1:8',
    '8:1',
    '9:21'
  ];
  const MODEL_DRAFTS = new Map();
  const MODEL_WRITES = new Map();
  const PARAMS_READS = new Set();
  let nextParamsRead = 0;
  const settingsReads = { applied: 0, reported: 0, error: '' };
  const capabilityReads = { applied: 0, reported: 0, error: '' };
  let renderedModel = null,
    modelSnapshot = null;

  /* ---------- Params ---------- */
  function setV(id, v) {
    const el = $(id);
    if (!el) return;
    window.consoleForms?.clearError(el);
    el.removeAttribute('aria-invalid');
    if (id === 'express_location_fallbacks' && Array.isArray(v)) v = v.join(', ');
    if (id === 'express_location') {
      // The settings API accepts locations outside this list of presets.
      // Preserve the actual saved value rather than displaying the empty route.
      for (const option of el.querySelectorAll('[data-custom-location]'))
        if (option.value !== v) option.remove();
      if (typeof v === 'string' && v && ![...el.options].some((option) => option.value === v)) {
        const option = new Option(v + '（非预设区域）', v);
        option.dataset.customLocation = '';
        el.add(option);
      }
    }
    if (id === 'image_aspect_ratio' && v && ![...el.options].some((option) => option.value === v)) {
      const option = document.createElement('option');
      option.value = v;
      option.textContent = v + '（当前模型不支持）';
      option.disabled = true;
      el.add(option);
    }
    if (el.type === 'checkbox') el.checked = !!v;
    else el.value = v === null || v === undefined ? '' : v;
  }

  // A GET begun before a save acknowledgement may be carrying a pre-save
  // snapshot. Protect only the acknowledged fields on reads already in flight;
  // a later GET is authoritative again, including external changes.
  function protectSettingsReads(keys) {
    for (const { settings } of PARAMS_READS) {
      for (const key of keys) {
        settings.add(key);
      }
    }
  }
  function protectModelReads(model, keys) {
    for (const { models } of PARAMS_READS) {
      const fields = models.get(model) || new Set();
      for (const key of keys) fields.add(key);
      models.set(model, fields);
    }
  }
  function retainReadFields(snapshot, current, fields) {
    if (!fields.size) return snapshot;
    const result = { ...snapshot };
    for (const key of fields) {
      if (Object.hasOwn(current, key)) result[key] = current[key];
      else delete result[key];
    }
    return result;
  }
  function retainModelReadFields(snapshot, current, models) {
    if (!models.size) return snapshot;
    const result = Object.assign(Object.create(null), snapshot);
    for (const [model, fields] of models) {
      const own = Object.hasOwn(result, model) ? result[model] : {};
      const live = Object.hasOwn(current, model) ? current[model] : {};
      const merged = retainReadFields(own, live, fields);
      if (Object.keys(merged).length) result[model] = merged;
      else delete result[model];
    }
    return result;
  }
  function acceptParamsRead(history, order, outcome, title) {
    // A failed newer request must not block a valid result from the other
    // endpoint or the only available older result for this one.
    if (order > history.reported) {
      history.reported = order;
      history.error = outcome.status === 'fulfilled' ? '' : title + outcome.reason.message;
    }
    if (outcome.status !== 'fulfilled' || order <= history.applied) return false;
    history.applied = order;
    return true;
  }
  async function loadParams() {
    loadNotice('params', '');
    // 设置与模型能力两个接口互不依赖：并行拉取，面板加载不再串行等两次往返。
    const load = { order: ++nextParamsRead, settings: new Set(), models: new Map() };
    PARAMS_READS.add(load);
    const [sRes, cRes] = await Promise.allSettled([
      readJSON('/api/settings'),
      readJSON('/api/capabilities')
    ]);
    PARAMS_READS.delete(load);
    const applySettings = acceptParamsRead(settingsReads, load.order, sRes, '设置');
    const applyCaps = acceptParamsRead(capabilityReads, load.order, cRes, '模型能力');
    const errors = [settingsReads.error, capabilityReads.error].filter(Boolean);
    loadNotice('params', errors.length ? errors.join('；') + '。重新加载成功后再保存。' : '');
    if (!applySettings && !applyCaps) return;

    // The selection and edits may have changed while the two reads were in flight.
    const selected = $('model-sel').value;
    captureModelDraft();
    if (applySettings) {
      // Capture immediately before applying the response, not before the network wait.
      const formDrafts = window.consoleForms?.capture();
      const s = retainReadFields(sRes.value, GLOBAL_SETTINGS, load.settings);
      GLOBAL_SETTINGS = s;
      settingsLoaded = true;
      curAR = s.image_aspect_ratio || '';
      [...RUNTIME_NUMERIC_KEYS, 'prefill_mode', 'express_location', 'keepalive_url'].forEach((k) =>
        setV(k, s[k])
      );
      setV('retry_backoff_mode', s.retry_backoff_mode || 'fixed');
      setV('debug_failed_request_body', s.debug_failed_request_body === true);
      setV('express_location_fallback_enabled', s.express_location_fallback_enabled);
      setV('express_location_fallbacks', s.express_location_fallbacks);
      [
        'img_compress_enabled',
        'fake_streaming',
        'safety_score',
        'cookie_debug',
        'debug_outbound',
        'prefill_suppress_thinking',
        'resumable_enabled',
        'cookie_structured_output',
        'cross_channel_fallback',
        'cookie_auto_refresh'
      ].forEach((k) => setV(k, s[k]));
      setV('credential-strategy', s.roundrobin ? 'roundrobin' : 'random');
      // Cookie 通道指纹伪装：回填下拉框并刷新徽标
      setV('cookie-impersonate', s.cookie_impersonate || 'chrome');
      updateFpPill(s.cookie_impersonate || 'chrome');
      // Express 通道请求头指纹：回填下拉/自定义框并刷新徽标
      setV('express-ua-profile', s.express_ua_profile || 'sdk');
      setV('express-ua-custom', s.express_ua_custom || '');
      updateExpressPill(s.express_ua_profile || 'sdk', s.express_ua_custom || '');
      updateExpressCustomVis();
      window.consoleForms?.loaded(formDrafts);
      // Legacy thinking switches are normalized by the server. Do not reinterpret
      // an explicitly saved request mode using stale legacy flags.
    }
    if (applyCaps) {
      const c = cRes.value;
      CAPS = c.capabilities || {};
      OVERRIDES = retainModelReadFields(c.overrides || {}, OVERRIDES, load.models);
      SAVED_MODEL_OVERRIDES = retainModelReadFields(
        c.saved_overrides || c.overrides || {},
        SAVED_MODEL_OVERRIDES,
        load.models
      );
      BUILTIN_OVERRIDES = c.builtin_overrides || {};
      MODEL_OVERRIDE_FALLBACKS = c.override_fallbacks || {};
      MODEL_CATALOG = new Set(
        (c.models || []).filter((m) => m !== '__global__' && Object.hasOwn(CAPS, m) && CAPS[m])
      );
      capabilitiesLoaded = true;
      const select = $('model-sel');
      select.replaceChildren(
        new Option('＊ 全局默认（对所有模型）', '__global__'),
        ...modelOptions([...MODEL_CATALOG], c.categories, CAPS)
      );
      const scope = window.consumeConsoleModelScope?.();
      select.value = modelScopeAvailable(scope || selected) ? scope || selected : '__global__';
    }
    if (capabilitiesLoaded) {
      renderCaps(false);
      renderOrphanedModelDrafts();
    }
  }
  function modelFieldValue(key) {
    const el = $(key);
    return el.type === 'checkbox' ? el.checked : el.value;
  }
  function modelWireValue(key, raw) {
    if ($(key).type === 'number') {
      if (raw !== '') return Number(raw);
      if (key === 'first_reply_timeout_seconds') return 0;
      if (key === 'anti_truncation_stop_count') return SETTINGS_SCHEMA.numeric_defaults[key] ?? 2;
      return null;
    }
    if (
      key === 'anti_truncation_transport_tool_name' ||
      key === 'anti_truncation_stop_tag' ||
      key === 'anti_truncation_stop_exempt_tag'
    ) {
      return typeof raw === 'string' ? raw.trim() : raw;
    }
    return raw;
  }
  function sameExpectation(left, right) {
    // Editable model settings are scalar; null and absence are deliberately distinct.
    return left.present === right.present && left.value === right.value;
  }
  function modelDraftConverged(key, edit, current) {
    if (edit.badInput) return false; // invalid input is not a reset, even if value is ''
    if (edit.kind === 'inherit') return !current.expected.present;
    const value = modelWireValue(key, edit.raw);
    if (current.expected.present && current.expected.value === value) return true;
    // Typing and then undoing is not a deliberate pin. Only abandon the
    // original comparison if the server's own field has not also changed.
    return (
      edit.kind === 'edit' &&
      value === modelWireValue(key, edit.origin.raw) &&
      sameExpectation(current.expected, edit.origin.expected)
    );
  }
  function modelFieldEdit(key) {
    return MODEL_DRAFTS.get(renderedModel)?.get(key);
  }
  function modelScopeAvailable(model) {
    return model === '__global__' || MODEL_CATALOG.has(model);
  }
  function modelScopeEditable(model) {
    return (
      modelScopeAvailable(model) &&
      (model === '__global__' || CAPS[model]?.settings_read_only !== true)
    );
  }
  function renderOrphanedModelDrafts() {
    const notice = $('orphaned-model-drafts');
    if (!notice) return;
    const models = [...MODEL_DRAFTS.keys()].filter((model) => !modelScopeEditable(model));
    const list = $('orphaned-model-draft-list');
    notice.hidden = !models.length;
    $('orphaned-model-draft-status').textContent = models.some(modelScopeAvailable)
      ? `${models.length} 个暂不可编辑的模型草稿`
      : `${models.length} 个暂不在模型列表中的草稿`;
    // A receipt for this model can rebase or remove pending edits in place while
    // the model is unavailable. Never retain its discard action across that write.
    if (
      models.length === list.children.length &&
      models.every(
        (model, index) =>
          !MODEL_WRITES.has(model) &&
          list.children[index].querySelector('button')?.dataset.discardOrphanModel === model
      )
    )
      return;
    list.replaceChildren(
      ...models.map((model) => {
        const item = document.createElement('li');
        const name = document.createElement('span');
        const discard = document.createElement('button');
        name.textContent = model;
        discard.type = 'button';
        discard.className = 'btn-ghost';
        discard.textContent = '撤销草稿';
        discard.setAttribute('aria-label', `撤销 ${model} 的草稿`);
        discard.dataset.discardOrphanModel = model;
        item.append(name, discard);
        return item;
      })
    );
  }
  $('orphaned-model-drafts')?.addEventListener('click', async (event) => {
    const button = event.target.closest('button');
    if (button?.hasAttribute('data-reload-model-list')) {
      await runAction(button, loadParams);
      // Closing the notice removes its retry control from the tab order.
      if (
        $('orphaned-model-drafts').hidden &&
        document.body.dataset.view === 'params' &&
        [button, document.body].includes(document.activeElement)
      )
        $('model-sel').focus();
      return;
    }
    const model = button?.dataset.discardOrphanModel;
    if (!model || modelScopeEditable(model) || !MODEL_DRAFTS.delete(model)) return;
    MODEL_WRITES.get(model)?.later.clear();
    renderOrphanedModelDrafts();
    ($('orphaned-model-draft-list').querySelector('button') || $('model-sel')).focus();
  });
  function recordModelField(key, kind = 'edit') {
    if (!modelSnapshot || !renderedModel) return;
    const draft = MODEL_DRAFTS.get(renderedModel) || new Map();
    const old = draft.get(key);
    const badInput =
      kind !== 'inherit' && ($(key).validity.badInput || (kind === 'pin' && old?.badInput));
    if (kind === 'edit' && old?.kind === 'pin') kind = 'pin';
    const current = modelSnapshot[key];
    const edit = {
      kind,
      raw: modelFieldValue(key),
      origin: old?.origin || current,
      ...(badInput && { badInput: true })
    };
    const write = MODEL_WRITES.get(renderedModel);
    // Returning to the old baseline can remove a draft while this save is in
    // flight; it is still the user's new intent once the server acknowledges it.
    if (write?.keys.has(key)) write.later.set(key, edit);
    if (modelDraftConverged(key, edit, current)) {
      draft.delete(key);
      if (kind === 'inherit' || modelWireValue(key, edit.raw) !== modelWireValue(key, current.raw))
        setV(key, current.raw);
    } else draft.set(key, edit);
    if (draft.size) MODEL_DRAFTS.set(renderedModel, draft);
    else MODEL_DRAFTS.delete(renderedModel);
  }
  function refreshModelDraft() {
    if (!modelSnapshot) return;
    const draft = MODEL_DRAFTS.get(renderedModel);
    if (draft && Object.hasOwn(MODEL_OVERRIDE_FALLBACKS, renderedModel)) {
      // Removing the last exact field can reveal the fallback record for all
      // pending inherit actions, including ones clicked before this last one.
      for (const [key, edit] of draft) {
        if (edit.kind !== 'inherit') continue;
        const value = inheritedModelValue(renderedModel, key);
        if (modelFieldValue(key) !== modelRawValue(key, value)) setV(key, value);
        edit.raw = modelFieldValue(key);
        if (key === 'image_aspect_ratio') curAR = edit.raw;
      }
    }
    const count = [...(draft || [])].filter(
      ([key, edit]) => !sameExpectation(edit.origin.expected, modelSnapshot[key].expected)
    ).length;
    const status = $('scope-draft-state');
    status.textContent = count
      ? `未保存 · ${count} 项也被另一页面修改；可撤销本模型修改后重新编辑`
      : '未保存';
    status.classList.toggle('hidden', !draft);
    refreshModelSelStars();
    renderFieldSources();
  }
  function captureModelDraft() {
    if (!modelSnapshot) return;
    // Also capture direct DOM edits before switching/reloading, even without an input event.
    for (const key of PER_MODEL_KEYS) {
      const edit = modelFieldEdit(key);
      if (
        modelFieldValue(key) !== (edit ? edit.raw : modelSnapshot[key].raw) ||
        ($(key).validity.badInput && !edit?.badInput)
      )
        recordModelField(key);
    }
    refreshModelDraft();
  }
  function modelNumberError(key) {
    const input = $(key);
    input.setAttribute('aria-invalid', 'true');
    window.consoleForms?.fieldError(input, '数字尚未输入完成。请输入有效数字，或撤销本模型修改。');
    return input;
  }
  function finishModelRender(model) {
    renderedModel = model;
    const baseline = modelOwnedFields(model);
    const expected = settingsExpectation(baseline, PER_MODEL_KEYS);
    modelSnapshot = Object.fromEntries(
      PER_MODEL_KEYS.map((key) => [key, { raw: modelFieldValue(key), expected: expected[key] }])
    );
    const draft = MODEL_DRAFTS.get(model);
    if (draft) {
      for (const [key, edit] of draft) {
        if (modelDraftConverged(key, edit, modelSnapshot[key])) {
          draft.delete(key);
          continue;
        }
        // Inheritance follows the latest defaults; pins retain the chosen value.
        setV(key, edit.kind === 'inherit' ? inheritedModelValue(model, key) : edit.raw);
        // Native number controls cannot be repopulated with the invalid token:
        // assigning their exposed empty value clears badInput, not the draft.
        if (edit.badInput) modelNumberError(key);
        edit.raw = modelFieldValue(key);
      }
      if (!draft.size) MODEL_DRAFTS.delete(model);
    }
    curAR = $('image_aspect_ratio').value;
    refreshModelDraft();
    updateSamplingDisplay();
    updateModelCapabilities();
  }
  function discardModelDraft() {
    const model = $('model-sel').value;
    if (!modelScopeEditable(model)) return;
    MODEL_WRITES.get(model)?.later.clear();
    MODEL_DRAFTS.delete(model);
    renderCaps(false);
  }
  function retainsExactModelFields(model, removing) {
    const fields = new Set(Object.keys(modelOwnedFields(model)));
    for (const [key, edit] of MODEL_DRAFTS.get(model) || []) {
      if (edit.kind === 'inherit') fields.delete(key);
      else fields.add(key);
    }
    fields.delete(removing);
    return fields.size > 0;
  }
  function inheritedModelSetting(model, key, removing = false) {
    const builtin = Object.hasOwn(BUILTIN_OVERRIDES, model) ? BUILTIN_OVERRIDES[model] : null;
    if (builtin && Object.hasOwn(builtin, key))
      return { value: builtin[key], source: '继承内置默认' };
    if (Object.hasOwn(MODEL_OVERRIDE_FALLBACKS, model)) {
      const exact = removing
        ? retainsExactModelFields(model, key)
        : Object.hasOwn(OVERRIDES, model);
      if (!builtin && !exact) {
        // Runtime uses the first existing record, not the first having each key.
        const fallback = MODEL_OVERRIDE_FALLBACKS[model].find((id) => Object.hasOwn(OVERRIDES, id));
        if (fallback && Object.hasOwn(OVERRIDES[fallback], key))
          return { value: OVERRIDES[fallback][key], source: '继承基础模型设置' };
      }
    }
    return key === 'anti_truncation_mode'
      ? { value: 'off', source: '继承模型默认' }
      : { value: GLOBAL_SETTINGS[key], source: '继承全局默认' };
  }
  function inheritedModelValue(model, key) {
    return inheritedModelSetting(model, key, true).value;
  }
  function setFieldInheritance(key, inherit) {
    if (!modelSnapshot || !PER_MODEL_KEYS.includes(key) || renderedModel === '__global__') return;
    if (inherit) setV(key, inheritedModelValue(renderedModel, key));
    else if ($(key).disabled) return;
    recordModelField(key, inherit ? 'inherit' : 'pin');
    refreshModelDraft();
    updateModelCapabilities();
  }
  // A field action belongs to exactly one scope and one visible state.
  // Recreating an unchanged button during a background reload drops keyboard focus.
  const sourceViews = new WeakMap();
  function renderFieldSources() {
    for (const key of PER_MODEL_KEYS) {
      const el = $(key);
      let row = $('source-' + key);
      if (!row) {
        row = document.createElement('div');
        row.id = 'source-' + key;
        row.className = 'field-source';
        const anchor =
          el.closest('.switch')?.parentElement ||
          (el.parentElement.classList.contains('flex') ? el.parentElement : el);
        anchor.after(row);
      }
      const global = renderedModel === '__global__';
      const edit = modelFieldEdit(key);
      const own =
        !global &&
        (edit
          ? edit.kind !== 'inherit'
          : Object.hasOwn(SAVED_MODEL_OVERRIDES[renderedModel] || {}, key));
      const source = own
        ? '模型专属'
        : inheritedModelSetting(renderedModel, key, edit?.kind === 'inherit').source;
      const html = global
        ? ''
        : `<span>${source}${edit ? ' · 未保存' : ''}</span><button type="button" data-inherit="${key}" data-value="${own}" ${el.disabled && !own ? 'disabled' : ''}>${own ? '恢复继承' : '设为专属'}</button>`;
      const field = modelSnapshot?.[key];
      // Identical labels may pin a different limit, release a different saved
      // value, or restore a different inherited default after another save.
      const action = [
        renderedModel,
        html,
        edit?.raw ?? field?.raw,
        !!edit?.badInput,
        field?.expected.present,
        field?.expected.value,
        own ? inheritedModelValue(renderedModel, key) : undefined
      ];
      const previous = sourceViews.get(row);
      if (!previous || action.some((value, index) => value !== previous[index])) {
        row.innerHTML = html;
        sourceViews.set(row, action);
      }
      row.hidden = global;
    }
  }
  function updateModelCapabilities() {
    const cap = CAPS[$('model-sel').value],
      global = $('model-sel').value === '__global__';
    const imageOn = global || !!cap?.is_image;
    $('image-settings').classList.toggle('is-inapplicable', !imageOn);
    $('image-applicability').hidden = imageOn;
    $('image-controls').hidden = !imageOn && !$('show-image-settings').checked;
    for (const key of [
      'image_size',
      'image_aspect_ratio',
      'image_system_instruction',
      'inject_prefill_for_image'
    ])
      $(key).disabled = !imageOn;
    for (const [key, allowed] of [
      ['thinking_g3_level', cap?.thinking?.levels],
      ['image_size', cap?.image_sizes]
    ]) {
      for (const option of $(key).options)
        option.disabled =
          !global && !!allowed?.length && option.value !== '' && !allowed.includes(option.value);
    }
    renderFieldSources();
  }
  document.addEventListener('click', (event) => {
    const button = event.target.closest('[data-inherit]');
    if (button) {
      const key = button.dataset.inherit;
      setFieldInheritance(key, button.dataset.value === 'true');
      $('source-' + key)
        .querySelector('button')
        ?.focus({ preventScroll: true });
    }
  });
  function hasModelOverride(model) {
    return Object.hasOwn(OVERRIDES, model) && !!OVERRIDES[model];
  }
  function modelOwnedFields(model) {
    return model === '__global__' ? GLOBAL_SETTINGS : SAVED_MODEL_OVERRIDES[model] || {};
  }
  function modelEffectiveValue(model, key) {
    const override = model === '__global__' ? {} : OVERRIDES[model] || {};
    return Object.hasOwn(override, key) ? override[key] : inheritedModelSetting(model, key).value;
  }
  function modelRawValue(key, value) {
    return $(key).type === 'checkbox' ? !!value : value == null ? '' : String(value);
  }
  // 按编辑作用域回填模型参数：专属值优先，否则使用全局默认。
  function applyModelParamFields(model) {
    PER_MODEL_KEYS.forEach((k) => {
      const v = modelEffectiveValue(model, k);
      if (k === 'image_aspect_ratio') {
        curAR = v || '';
      } else setV(k, v);
    });
    const isGlobal = model === '__global__';
    const has = !isGlobal && !!OVERRIDES[model] && Object.keys(OVERRIDES[model]).length > 0;
    $('ov-badge').classList.toggle('hidden', !has);
    // 保存按钮的落点随作用域切换，避免"看着像全局、存进了专属"（或反过来）
    $('model-footer-scope').textContent = isGlobal ? '保存到：全局默认' : '保存到：' + model;
    $('btn-scope-save').textContent = isGlobal ? '保存为全局默认' : '保存为该模型专属';
    $('btn-scope-clear').classList.toggle('hidden', isGlobal);
    $('ov-hint').textContent = isGlobal
      ? '当前编辑：全局默认。具体模型的专属值优先。'
      : has
        ? '当前编辑：模型专属参数（★）。保存仅影响此模型。'
        : '当前继承默认值。保存后将创建此模型的专属参数。';
  }
  function settingSnapshot(source, key) {
    return Object.hasOwn(source, key) ? { present: true, value: source[key] } : { present: false };
  }
  function settingsExpectation(baseline, keys) {
    return Object.fromEntries(Array.from(keys, (key) => [key, settingSnapshot(baseline, key)]));
  }
  function supersededSettings(before, current, receipt) {
    // A point-in-time save receipt is not a newer reload. Keep any observed
    // scalar value that is neither the submitted baseline nor our saved value.
    return new Set(
      Object.entries(before).flatMap(([key, earlier]) => {
        const now = settingSnapshot(current, key);
        return sameExpectation(now, earlier) || sameExpectation(now, settingSnapshot(receipt, key))
          ? []
          : [key];
      })
    );
  }
  function changedSettings(values) {
    return Object.fromEntries(
      Object.entries(values).filter(
        ([key, value]) => JSON.stringify(value) !== JSON.stringify(GLOBAL_SETTINGS[key])
      )
    );
  }
  async function postFormSettings(values, onSaved, draftGroup) {
    const forms = window.consoleForms;
    const edited = draftGroup === 'runtime' ? forms?.editedSettings?.(draftGroup) : null;
    // The rendered baseline can differ from the wire value (e.g. URL input
    // sanitization). Never submit such a difference as an unrelated edit.
    const patch = changedSettings(
      edited
        ? Object.fromEntries(Object.entries(values).filter(([key]) => edited.has(key)))
        : values
    );
    const keys = Object.keys(patch);
    if (!keys.length) {
      toast('没有需要保存的修改');
      return false;
    }
    const before = settingsExpectation(GLOBAL_SETTINGS, keys);
    const body = { ...patch, _expected: before };
    if (forms?.guardSettings) body._expected = forms.guardSettings(body._expected);
    const write = draftGroup && forms?.beginSettingsWrite(draftGroup, keys);
    if (draftGroup && forms && !write) return false;
    try {
      return await postSettings(body, (saved) => {
        const superseded = write ? supersededSettings(before, GLOBAL_SETTINGS, saved) : new Set();
        if (write) forms.acceptSettingsWrite(write, saved, superseded);
        // Do not publish stale values from the response for an unrelated form.
        for (const key of keys) if (!superseded.has(key)) GLOBAL_SETTINGS[key] = saved[key];
        onSaved(saved);
      });
    } finally {
      if (write) forms.endSettingsWrite(write);
    }
  }

  function completeModelWrite(model, write, applyBaseline) {
    captureModelDraft(); // the selected scope may no longer be the saved one
    const superseded = applyBaseline();
    const draft = MODEL_DRAFTS.get(model) || new Map();
    const expected = settingsExpectation(modelOwnedFields(model), write.keys);
    for (const key of write.keys) {
      const later = write.later.get(key);
      const current = {
        raw: modelRawValue(key, modelEffectiveValue(model, key)),
        expected: expected[key]
      };
      const edit = later && { ...later, origin: superseded.has(key) ? later.origin : current };
      if (edit && !modelDraftConverged(key, edit, current)) {
        draft.set(key, edit);
      } else draft.delete(key);
    }
    if (draft.size) MODEL_DRAFTS.set(model, draft);
    else MODEL_DRAFTS.delete(model);
    renderCaps(false);
    renderOrphanedModelDrafts();
  }

  function applyModelReceipt(model, receipt, write, { patch = {}, inherit = [], reset = false }) {
    const maps = [
      [OVERRIDES, receipt?.override],
      [SAVED_MODEL_OVERRIDES, receipt?.saved_override]
    ];
    const own = receipt?.saved_override;
    if (
      maps.some(([, value]) => !value || typeof value !== 'object' || Array.isArray(value)) ||
      Object.entries(patch).some(
        ([key, value]) =>
          !Object.hasOwn(own, key) || own[key] !== value || receipt.override[key] !== value
      ) ||
      inherit.some((key) => Object.hasOwn(own, key)) ||
      (reset && Object.keys(own).length > 0)
    ) {
      // An old or partial receipt cannot confirm a field's write or inheritance.
      toast('模型保存响应缺少完整的专属参数，请重新加载配置后核对草稿。');
      return false;
    }
    completeModelWrite(model, write, () => {
      const superseded = supersededSettings(write.before, modelOwnedFields(model), own);
      for (const [target, value] of maps) {
        const fields = { ...value };
        for (const key of superseded) {
          const live = target[model] || {};
          if (Object.hasOwn(live, key)) fields[key] = live[key];
          else delete fields[key];
        }
        if (Object.keys(fields).length) target[model] = fields;
        else delete target[model];
      }
      return superseded;
    });
    protectModelReads(model, write.keys);
    return true;
  }

  async function saveModelOverride() {
    if (!settingsLoaded || !capabilitiesLoaded) {
      toast('配置尚未加载，请先重新加载配置');
      return;
    }
    const m = $('model-sel').value;
    if (!modelScopeAvailable(m) || m !== renderedModel || MODEL_WRITES.has(m)) return;
    captureModelDraft();
    const draft = MODEL_DRAFTS.get(m) || new Map();
    const invalid = [...draft].find(([, edit]) => edit.badInput)?.[0];
    if (invalid) {
      const input = modelNumberError(invalid);
      input.scrollIntoView({ block: 'center' });
      input.focus({ preventScroll: true });
      toast('请修正标出的字段后再保存');
      return;
    }
    const patch = {},
      expected = {},
      inherit = [];
    for (const [key, edit] of draft) {
      if (m === '__global__' && key === 'anti_truncation_mode') continue;
      if (edit.kind === 'inherit') inherit.push(key);
      else patch[key] = modelWireValue(key, edit.raw);
      expected[key] = edit.origin.expected;
    }
    const keys = new Set(Object.keys(expected));
    if (!keys.size) {
      toast('没有需要保存的修改');
      return;
    }
    const write = {
      keys,
      later: new Map(),
      before: settingsExpectation(modelOwnedFields(m), m === '__global__' ? keys : PER_MODEL_KEYS)
    };
    MODEL_WRITES.set(m, write);
    const body = {
      ...patch,
      ...(inherit.length ? { _inherit: inherit } : {}),
      _expected: expected
    };
    try {
      if (m === '__global__') {
        // 全局默认作用域：写进全局设置，而不是任何模型的专属值
        await postSettings(body, (saved) => {
          completeModelWrite(m, write, () => {
            const superseded = supersededSettings(write.before, GLOBAL_SETTINGS, saved);
            for (const key of keys) if (!superseded.has(key)) GLOBAL_SETTINGS[key] = saved[key];
            return superseded;
          });
          toast('已保存为全局默认');
        });
        return;
      }
      const r = await fetch('/api/model-overrides/' + encodeURIComponent(m), {
        signal: AbortSignal.timeout(30000),
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(body)
      });
      const d = await r.json();
      if (r.ok) {
        if (!applyModelReceipt(m, d, write, { patch, inherit })) return;
        toast('已保存 ' + m + ' 专属参数');
      } else toast(await responseError(r, '保存失败', d));
    } catch (e) {
      toast('❌ 网络请求失败');
    } finally {
      MODEL_WRITES.delete(m);
    }
  }
  async function clearModelOverride() {
    if (!capabilitiesLoaded) {
      toast('模型配置尚未加载，请先重新加载配置');
      return;
    }
    const m = $('model-sel').value;
    if (m === '__global__' || !modelScopeAvailable(m) || m !== renderedModel || MODEL_WRITES.has(m))
      return;
    if (!hasModelOverride(m)) {
      toast('该模型没有专属参数');
      return;
    }
    if (!confirm('清除 ' + m + ' 的全部专属参数及本页草稿，恢复全局 / 内置默认？')) return;
    const write = {
      keys: new Set(PER_MODEL_KEYS),
      later: new Map(),
      before: settingsExpectation(modelOwnedFields(m), PER_MODEL_KEYS)
    };
    MODEL_WRITES.set(m, write);
    try {
      const r = await fetch('/api/model-overrides/' + encodeURIComponent(m), {
        signal: AbortSignal.timeout(30000),
        method: 'DELETE',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ expected_override: SAVED_MODEL_OVERRIDES[m] || {} })
      });
      if (r.ok) {
        const d = await r.json();
        if (!applyModelReceipt(m, d, write, { reset: true })) return;
        toast('已恢复 ' + m + ' 默认参数');
      } else toast(await responseError(r, '清除失败'));
    } catch (e) {
      toast('❌ 网络请求失败');
    } finally {
      MODEL_WRITES.delete(m);
    }
  }
  function modelOptions(models, categories, capabilities, lab = false) {
    const available = new Set(models);
    const groups = new Map();
    const add = (label, model) => {
      if (!groups.has(label)) groups.set(label, []);
      groups.get(label).push(model);
      available.delete(model);
    };
    for (const group of Array.isArray(categories) ? categories : []) {
      if (typeof group?.label !== 'string' || !Array.isArray(group.models)) continue;
      for (const model of group.models) if (available.has(model)) add(group.label, model);
    }
    for (const model of available) {
      const cap = Object.hasOwn(capabilities, model) && capabilities[model];
      const label = cap?.is_image
        ? '生图模型'
        : /(^|\/)gemini-4(?:[.-]|$)/i.test(model)
          ? 'Gemini 4'
          : cap?.family === 'g3'
            ? 'Gemini 3'
            : '其他模型';
      add(label, model);
    }
    return [...groups].map(([label, names]) => {
      const group = document.createElement('optgroup');
      group.label = label;
      group.append(
        ...names.map(
          (name) => new Option(name + (lab && capabilities[name]?.is_image ? ' [生图]' : ''), name)
        )
      );
      return group;
    });
  }

  function refreshModelSelStars() {
    const sel = $('model-sel');
    const cur = sel.value;
    [...sel.options].forEach((o) => {
      const base = o.value;
      o.textContent =
        (base === '__global__'
          ? '＊ 全局默认（对所有模型）'
          : base + (hasModelOverride(base) ? ' ★' : '')) +
        (MODEL_DRAFTS.has(base) ? ' · 草稿' : '');
    });
    sel.value = cur;
  }
  function chip(t, accent, sampling = false) {
    return `<span class="pill${accent ? ' pill-accent' : ''}"${sampling ? ' data-sampling' : ''}>${esc(t)}</span>`;
  }
  function fillARFor(cap) {
    const sel = $('image_aspect_ratio');
    const list =
      cap?.is_image && cap.image_aspect_ratios?.length ? cap.image_aspect_ratios : COMMON_ARS;
    sel.innerHTML =
      '<option value="">自动</option>' +
      list.map((a) => `<option value="${esc(a)}">${esc(a)}</option>`).join('');
    if (curAR && !list.includes(curAR))
      sel.insertAdjacentHTML(
        'beforeend',
        `<option value="${esc(curAR)}" disabled>${esc(curAR)}（当前模型不支持）</option>`
      );
    sel.value = curAR || '';
  }
  function renderCaps(capture = true) {
    if (capture) captureModelDraft();
    const m = $('model-sel').value;
    const readOnly = m !== '__global__' && CAPS[m]?.settings_read_only === true;
    $('view-params').classList.toggle('model-read-only', readOnly);
    if (m === '__global__') {
      applyModelParamFields(m);
      $('anti_truncation_mode').disabled = true;
      [
        'anti_truncation_transport_tool_name',
        'anti_truncation_meow_compat',
        'anti_truncation_tag_stop',
        'anti_truncation_stop_tag',
        'anti_truncation_stop_count',
        'anti_truncation_stop_exempt_tag',
        'anti_truncation_stop_usage_wait'
      ].forEach((id) => {
        const el = $(id);
        if (el) el.disabled = false;
      });
      $('anti-truncation-note').textContent =
        '请先选择具体模型再设置其后缀；普通无后缀名称始终不启用抗截断。下方预设工具与标签截停可在此配置全局默认。';
      $('caps-summary').innerHTML =
        '<span class="field-hint">全局默认作用域：下面的值对所有未设 ★ 专属的模型生效。切到具体模型可查看该模型的能力与专属值。</span>';
      ['thinking_g3_level', 'image_size', 'image_aspect_ratio'].forEach((id) => {
        const el = $(id);
        if (el) el.disabled = false;
      });
      $('wrap-g3level').style.opacity = '1';
      $('think-note').textContent =
        '全局默认：具体下发时仍按各模型能力自动裁剪（例如 Pro 上 minimal 会就近取 low）。';
      $('image-note').textContent = '全局默认：仅生图模型会用到。';
      $('sampling-note').textContent = '全局默认：已废弃采样参数的模型会自动剥离。';
      fillARFor(null);
      finishModelRender(m);
      return;
    }
    if (!modelScopeAvailable(m)) return;
    const cap = CAPS[m];
    const th = cap.thinking || {};
    let sum = [chip('家族 ' + cap.family, true)];
    if (th.kind === 'level') sum.push(chip('思考档位 ' + (th.levels || []).join(' / ')));
    else sum.push(chip('无思考调节'));
    if (cap.max_nonstream_output_tokens)
      sum.push(chip('非流式上限 ' + Math.round(cap.max_nonstream_output_tokens / 1024) + 'K'));
    if (cap.is_image) {
      sum.push(chip('分辨率 ' + cap.image_sizes.join('/')));
      sum.push(chip('比例 ' + cap.image_aspect_ratios.length + ' 种'));
      sum.push(chip('不支持函数调用'));
    } else {
      if (!readOnly) sum.push(chip('采样', false, true));
      else if (Array.isArray(cap.sampling)) {
        const fields = ['temperature', 'top_p', 'top_k'].filter((k) => cap.sampling.includes(k));
        sum.push(
          chip(
            '采样：' +
              (fields.length ? '可传 ' + fields.join(' / ') : '不传 temperature / top_p / top_k')
          )
        );
      }
      sum.push(chip('支持函数调用'));
    }
    if (cap.supports_search) sum.push(chip('支持搜索'));
    $('caps-summary').innerHTML = sum.join('');

    if (readOnly) {
      // 不把不可编辑的资源当作参数表单，也不显示可能失真的继承值。
      renderedModel = null;
      modelSnapshot = null;
      refreshModelSelStars();
      return;
    }
    applyModelParamFields(m); // 按模型填入专属/全局参数值（含 curAR）
    $('anti_truncation_mode').disabled = !cap.supports_anti_truncation;
    [
      'anti_truncation_transport_tool_name',
      'anti_truncation_meow_compat',
      'anti_truncation_tag_stop',
      'anti_truncation_stop_tag',
      'anti_truncation_stop_count',
      'anti_truncation_stop_exempt_tag',
      'anti_truncation_stop_usage_wait'
    ].forEach((id) => {
      const el = $(id);
      if (el) el.disabled = !cap.supports_anti_truncation;
    });
    $('anti-truncation-note').textContent = cap.supports_anti_truncation
      ? '保存为该模型专属后刷新客户端列表；仅选择已开启的抗截断后缀才使用抗截断，普通名称不启用。'
      : '该模型不支持文本函数传输，不提供抗截断版本。';
    const isLevel = th.kind === 'level';
    $('thinking_g3_level').disabled = !isLevel;
    $('wrap-g3level').style.opacity = isLevel ? '1' : '.4';
    let tn = '';
    if (cap.is_image) tn = '生图模型思考档位（默认 high，可在上方调整）。';
    else if (isLevel)
      tn =
        '该模型用思考档位' +
        (th.levels && !th.levels.includes('minimal')
          ? '（此模型最低 low，无 minimal，且无法关闭）'
          : '（无法完全关闭，最省为 minimal）') +
        '。';
    else tn = '该模型不支持思考调节。';
    $('think-note').textContent = tn;

    const imgOn = cap.is_image;
    $('image_size').disabled = !imgOn;
    $('image_aspect_ratio').disabled = !imgOn;
    fillARFor(cap);
    $('image-note').textContent = imgOn
      ? '该模型支持比例：' +
        cap.image_aspect_ratios.join('、') +
        '；分辨率 ' +
        cap.image_sizes.join('/') +
        '。选到不支持的比例不会报错，会自动回退为“由模型决定”。'
      : '仅生图模型（名称含 image）使用此项。';

    finishModelRender(m);
  }
  function updateSamplingDisplay() {
    const model = $('model-sel').value,
      cap = CAPS[model],
      policy = $('sampling_policy').value;
    if (model === '__global__') {
      $('sampling-note').textContent =
        policy === 'allowed'
          ? '全局默认选择强制保留采样；生图模型仍会剥离，请确认其他模型支持。'
          : policy === 'deprecated'
            ? '全局默认选择强制剥离采样参数。'
            : '全局默认：按各模型内置规则自动处理采样参数。';
      return;
    }
    if (!cap) return;
    const advice =
      policy === 'auto'
        ? (cap.default_sampling_advice ?? cap.sampling_advice)
        : policy === 'deprecated'
          ? 'deprecated'
          : 'recommend_default';
    const label = cap.is_image
      ? '生图模型 · 自动剥离'
      : policy === 'allowed'
        ? '强制保留'
        : policy === 'deprecated'
          ? '强制剥离'
          : advice === 'deprecated'
            ? '自动剥离'
            : '自动判定';
    const chip = $('caps-summary').querySelector('[data-sampling]');
    if (chip) chip.textContent = '采样 ' + label;
    $('sampling-note').textContent = cap.is_image
      ? '生图模型会自动剥离采样参数。'
      : policy === 'allowed'
        ? '当前选择强制保留采样参数；请确认上游模型支持此设置。保存后生效。'
        : policy === 'deprecated'
          ? '当前选择强制剥离 temperature / top_p / top_k；保存后生效，其他参数仍按模型能力处理。'
          : advice === 'deprecated'
            ? '⚠️ 该模型已废弃 temperature/top_p/top_k（官方要求移除，现忽略、未来 400），代理会自动移除；如需更确定的输出请改用系统指令。candidate_count 在 3.x 也不支持。'
            : advice === 'recommend_default'
              ? '官方建议 Gemini 3.x 保持采样默认值（可调，但改动可能致循环/降智）；留空即用模型默认。'
              : '该模型支持采样参数；留空即用模型默认。';
  }
  // 说明折叠：点 ⓘ 展开/收起对应的说明块
  function hlp(el, id) {
    const b = $(id);
    const on = b.classList.toggle('show');
    b.hidden = !on;
    el.classList.toggle('on', on);
    el.setAttribute('aria-expanded', String(on));
    el.setAttribute('aria-label', on ? '收起说明' : '展开说明');
  }
  async function saveSettings() {
    if (!settingsLoaded) {
      toast('设置尚未加载，请先重新加载配置');
      return;
    }
    // 只保存全局运行设置。
    // 模型行为字段显示的是当前编辑对象的生效值，不能在这里一并提交。
    // 一起提交会把某个模型的专属值（比如生图的注入内容）写成全局默认。
    const values = {
      ...Object.fromEntries(
        RUNTIME_NUMERIC_KEYS.map((key) => [key, runtimeNumericValue(key, $(key).value)])
      ),
      img_compress_enabled: $('img_compress_enabled').checked,
      cross_channel_fallback: $('cross_channel_fallback').checked,
      fake_streaming: $('fake_streaming').checked,
      safety_score: $('safety_score').checked,
      cookie_debug: $('cookie_debug').checked,
      cookie_structured_output: $('cookie_structured_output').checked,
      debug_outbound: $('debug_outbound').checked,
      debug_failed_request_body: $('debug_failed_request_body').checked,
      prefill_mode: $('prefill_mode').value,
      retry_backoff_mode: $('retry_backoff_mode').value,
      express_location: $('express_location').value,
      express_location_fallback_enabled: $('express_location_fallback_enabled').checked,
      express_location_fallbacks: [
        ...new Set(
          $('express_location_fallbacks')
            .value.split(/[,，\s]+/)
            .map((region) => region.trim())
            .filter(Boolean)
        )
      ],
      prefill_suppress_thinking: $('prefill_suppress_thinking').checked,
      resumable_enabled: $('resumable_enabled').checked,
      keepalive_url: $('keepalive_url').value.trim(),
      cookie_auto_refresh: $('cookie_auto_refresh').checked
    };
    const m = $('model-sel').value;
    const overriding = !!(OVERRIDES[m] && Object.keys(OVERRIDES[m]).length > 0);
    await postFormSettings(
      values,
      () => toast(overriding ? '全局运行设置已保存；模型专属参数保持不变' : '全局运行设置已保存'),
      'runtime'
    );
  }

  Object.assign(window, {
    PER_MODEL_KEYS,
    RUNTIME_NUMERIC_KEYS,
    MODEL_DRAFTS,
    chip,
    clearModelOverride,
    discardModelDraft,
    hlp,
    loadParams,
    modelFieldEdit,
    modelOptions,
    postFormSettings,
    protectSettingsReads,
    recordModelField,
    refreshModelDraft,
    renderCaps,
    runtimeNumericValue,
    saveModelOverride,
    saveSettings,
    setFieldInheritance,
    setV,
    settingsExpectation,
    updateModelCapabilities,
    updateSamplingDisplay
  });
  Object.defineProperty(window, 'CAPS', {
    get: () => CAPS,
    set: (v) => {
      CAPS = v;
    }
  });
  Object.defineProperty(window, 'GLOBAL_SETTINGS', {
    get: () => GLOBAL_SETTINGS,
    set: (v) => {
      GLOBAL_SETTINGS = v;
    }
  });
  Object.defineProperty(window, 'curAR', {
    get: () => curAR,
    set: (v) => {
      curAR = v;
    }
  });
  Object.defineProperty(window, 'SAVED_MODEL_OVERRIDES', {
    get: () => SAVED_MODEL_OVERRIDES,
    set: (v) => {
      SAVED_MODEL_OVERRIDES = v;
    }
  });
})();
