/* =====================================================================
   agentplatform2api · Persistent Call Records Panel
   ===================================================================== */
(function (global) {
  'use strict';

  global.createConsoleRecords = function (ctx) {
    const { $, escHtml, fmtNum, fmtTok, openConfirmModal, showToast, apiFetch } = ctx;
    const recordsPoll = global.createConsolePoll('调用记录', apiFetch);
    let lastRecordsVersion = -1;

    let CALL_RECORDS = [];
    let recFilter = 'all';
    let openRecIds = {};
    let recordLimit = 50;
    let recordModel = '';
    let recordTotal = 0;
    let matchingRecordTotal = 0;
    let recordSearchTimer;
    let deferredRecordRender = false;
    const truncatedRecordReasons = new Set([
      'LENGTH',
      'MAX_TOKENS',
      'MALFORMED_FUNCTION_CALL',
      'MALFORMED_RESPONSE',
      'UNEXPECTED_TOOL_CALL'
    ]);

    function setRecFilter(f, skipFetch) {
      recFilter = f;
      recordLimit = 50;
      document.querySelectorAll('[data-recfilter]').forEach((b) => {
        const on = b.dataset.recfilter === f;
        b.classList.toggle('active', on);
        b.setAttribute('aria-pressed', on ? 'true' : 'false');
      });
      if (!skipFetch) fetchRecords(true);
    }

    function resetRecordFilters() {
      const search = $('recordSearch');
      search.value = '';
      recordModel = '';
      setRecFilter('all');
      search.focus();
    }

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

    function onRecordToggle(rid, isOpen) {
      if (isOpen) openRecIds[rid] = true;
      else delete openRecIds[rid];
    }

    $('recordSearch').addEventListener('input', () => {
      recordLimit = 50;
      recordsPoll.invalidate();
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
    function fetchRecords(force = false) {
      const query = new URLSearchParams({
        limit: String(recordLimit),
        group: recFilter,
        model: recordModel,
        search: $('recordSearch').value.trim().slice(0, 512)
      }).toString();
      return recordsPoll.load(`/api/records?${query}`, (d) => {
        const changed =
          query !== lastRecordQuery ||
          typeof d.version !== 'number' ||
          d.version !== lastRecordsVersion;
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
          d.avg_cache_pct != null
            ? `平均缓存 ${Number(d.avg_cache_pct).toFixed(1)}%`
            : '平均缓存 —';
        if (changed) {
          const ids = new Set(CALL_RECORDS.map((row) => String(row.id)));
          openRecIds = Object.fromEntries(Object.entries(openRecIds).filter(([id]) => ids.has(id)));
          renderCallRecords(force);
        }
        lastRecordQuery = query;
        lastRecordsVersion = typeof d.version === 'number' ? d.version : lastRecordsVersion;
      });
    }

    function clearCallRecords() {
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
    }

    return {
      setRecFilter,
      resetRecordFilters,
      onRecordToggle,
      fetchRecords,
      clearCallRecords,
      setRecordModel(model) {
        recordModel = model;
      },
      getRecordsVersion() {
        return lastRecordsVersion;
      },
      isPollFailed() {
        return recordsPoll.failed;
      }
    };
  };
})(window);
