/* Each panel owns its request order, last successful render and failure notice. */
(() => {
  'use strict';
  const failures = new Map();

  function updateNotice(label, message) {
    if (message) failures.set(label, message);
    else if (!failures.delete(label)) return;
    const banner = document.getElementById('pollStatus');
    banner.textContent = [...failures.values()].join('。');
    banner.classList.toggle('is-hidden', failures.size === 0);
  }

  window.createConsolePoll = function (label, request) {
    let revision = 0;
    let lastSuccess = '';
    return {
      invalidate() {
        revision++;
      },
      get failed() {
        return failures.has(label);
      },
      async load(url, render) {
        const current = ++revision;
        let reason = '连接失败';
        try {
          const response = await request(url, { signal: AbortSignal.timeout(15000) });
          if (current !== revision) return;
          if (!response.ok) {
            reason = 'HTTP ' + response.status;
            throw new Error(reason);
          }
          reason = '数据格式错误';
          const data = await response.json();
          if (current !== revision) return;
          reason = '页面更新失败';
          render(data);
          lastSuccess = new Date().toLocaleTimeString();
          updateNotice(label, '');
        } catch (error) {
          if (
            current !== revision ||
            error.name === 'AbortError' ||
            error.message === 'unauthorized'
          )
            return;
          if (error.name === 'TimeoutError') reason = '请求超时';
          const previous = lastSuccess ? '，上次更新于 ' + lastSuccess : '';
          updateNotice(label, label + '刷新失败（' + reason + '）' + previous);
        }
      }
    };
  };
})();
