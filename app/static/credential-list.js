/* 参数化凭证列表骨架（2026-11 P2-6）。
 *
 * Express Key（dashboard.js）与 Cookie 账号（channel-config.js）此前各持
 * 六对平行函数：load / save / add / remove 的编排完全同构，仅端点、响应
 * 字段、空记录模板与文案不同——漏改一处即行为分叉（本文件收敛前，
 * 「空列表确认」与「保存响应校验」只在单侧存在）。
 *
 * 本模块只持有共享编排；调用方通过 config 描述差异。全局函数名
 * （loadExpressKeys / saveCookieAccounts …）保持不变，HTML 的 onclick
 * 契约不受影响。运行期依赖 dashboard.js 的共享基座（readJSON / toast /
 * responseError / loadNotice / credentialCopy），函数体内延迟解析，因此
 * 本文件在 dashboard.js 之前加载也安全。
 */
(() => {
  if (window.credentialList) return;

  // Each channel dataset has its own clock. Order successful snapshots, not
  // attempts: a failed retry can still leave the startup GET as the only data.
  function orderedReads(endpoint, publish, errorText) {
    let issued = 0,
      applied = 0,
      reported = 0;
    async function load() {
      const order = ++issued;
      try {
        const data = await readJSON(endpoint);
        if (order > applied) {
          publish(data); // validation must succeed before advancing the clock
          applied = order;
        }
        if (order > reported) {
          reported = order;
          loadNotice('channel', '', endpoint);
        }
      } catch (e) {
        if (order > reported) {
          reported = order;
          loadNotice('channel', errorText(e), endpoint);
        }
      }
    }
    function confirmed() {
      // A GET started even during the POST may have sampled pre-commit data.
      // Do not block GETs started after this authoritative acknowledgement.
      applied = reported = issued;
      loadNotice('channel', '', endpoint);
    }
    return { load, confirmed };
  }
  const validRevision = (value) => typeof value === 'string' && value.trim() !== '';

  /* cfg 字段：
   *   endpoint       列表端点（GET 加载 / POST 保存）
   *   itemsKey       请求与响应里的列表字段名（'keys' / 'accounts'）
   *   noticeLabel / loadRetryHint / notLoadedToast / toastNoun
   *   formsGroup     consoleForms.saved(...) 的分组名
   *   accountGroup   consoleForms.openAccount(...) 的分组名
   *   emptyConfirm   空列表保存前的确认（仅 Express Key 需要）
   *   getItems / setItems / getSaved / setSaved / getRevision /
   *   setRevision / isLoaded / markLoaded   —— 调用方闭包状态的读写面
   *   render / collect / prepareSave (optional) / blankRecord / focusNew / afterRemove
   */
  function create(cfg) {
    // A 2xx alone does not confirm what was durably saved. Validate and copy
    // before touching any row, revision or dirty baseline (a valid [] is fine).
    function listReceipt(data) {
      const rows = data?.[cfg.itemsKey];
      if (
        !Array.isArray(rows) ||
        rows.some((row) => !row || typeof row !== 'object' || Array.isArray(row))
      ) {
        const error = new Error('响应中缺少有效的账号列表；草稿已保留，请重新加载并核对结果');
        error.ui = true;
        throw error;
      }
      const revision = data.revision ?? null;
      // Older consoles may genuinely have no revision. Once the server has
      // demonstrated compare-and-set support, a partial receipt cannot turn it off.
      if ((revision !== null || cfg.getRevision() !== null) && !validRevision(revision)) {
        const error = new Error('响应中缺少有效的账号列表版本；草稿已保留，请重新加载并核对结果');
        error.ui = true;
        throw error;
      }
      const targets =
        Array.isArray(data.lab_targets) && data.lab_targets.length === rows.length
          ? data.lab_targets
          : null;
      return { rows, revision, targets };
    }
    function publishList({ rows, revision, targets }) {
      const items = rows.map((row, index) => {
        const item = credentialCopy(row);
        if (typeof targets?.[index] === 'string') item.lab_target = targets[index];
        return item;
      });
      const saved = items.map(credentialCopy);
      cfg.setItems(items);
      cfg.setSaved(saved);
      cfg.setRevision(revision);
      cfg.markLoaded();
      cfg.render();
      window.consoleForms?.saved(cfg.formsGroup);
    }

    const reads = orderedReads(
      cfg.endpoint,
      (data) => publishList(listReceipt(data)),
      (e) => cfg.noticeLabel + e.message + '。' + cfg.loadRetryHint
    );

    async function save() {
      if (!cfg.isLoaded()) {
        toast(cfg.notLoadedToast);
        return;
      }
      let payload;
      try {
        const rows = cfg.collect();
        payload = cfg.prepareSave ? cfg.prepareSave(rows) : rows;
      } catch (error) {
        toast('❌ 收集账号信息失败：' + error.message);
        return;
      }
      if (cfg.emptyConfirm && payload.length === 0 && !cfg.emptyConfirm()) {
        cfg.render();
        return;
      }
      try {
        const before = cfg.getRevision();
        const r = await fetch(cfg.endpoint, {
          signal: AbortSignal.timeout(30000),
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ [cfg.itemsKey]: payload, revision: before })
        });
        const d = await r.json();
        if (r.ok) {
          const receipt = listReceipt(d);
          // An opaque revision is comparable only for equality. If a reload
          // already published another revision, do not rewind it (or redraw
          // drafts when that reload already showed this very receipt).
          if (cfg.getRevision() === before) publishList(receipt);
          reads.confirmed();
          window.proxyPool?.changed();
          toast('已保存 ' + receipt.rows.length + ' 个' + cfg.toastNoun + '（已热生效）');
        } else {
          const message = await responseError(r, '保存失败', d);
          if (r.status === 409) loadNotice('channel', message);
          toast('❌ ' + message);
        }
      } catch (e) {
        // ui 标记 = 保存响应形态问题（文案可直接展示）；其余为网络失败。
        toast(e && e.ui ? '❌ ' + e.message : '❌ 网络请求失败');
      }
    }

    function add() {
      if (!cfg.isLoaded()) {
        toast(cfg.notLoadedToast);
        return;
      }
      cfg.collect();
      cfg.getItems().push(cfg.blankRecord());
      cfg.render();
      const n = cfg.getItems().length - 1;
      window.consoleForms?.openAccount(cfg.accountGroup, n);
      cfg.focusNew(n);
    }

    function remove(i) {
      cfg.collect();
      cfg.getItems().splice(i, 1);
      cfg.render();
      if (cfg.afterRemove) cfg.afterRemove();
    }

    function confirmRevision(revision) {
      if (!validRevision(revision)) return;
      cfg.setRevision(revision);
      reads.confirmed();
    }
    return { load: reads.load, save, add, remove, confirmRevision };
  }

  window.credentialList = { create, orderedReads };
})();
