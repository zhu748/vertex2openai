/* Recent request diagnostics. */
(() => {
  /* Recent diagnostics are a bounded retained sample, not a lifetime counter. */
  let recentLoading = false;
  async function fetchRecentMetrics() {
    if (recentLoading || document.hidden || $('view-overview').classList.contains('hidden')) return;
    recentLoading = true;
    try {
      const d = await readJSON('/api/recent-metrics'),
        completed = d.success + d.error;
      $('recent-rate').textContent = completed
        ? ((d.success / completed) * 100).toFixed(1) + '%'
        : '—';
      const duration = (v) => (v == null ? '—' : (v / 1000).toFixed(1) + 's');
      $('recent-latency').textContent =
        duration(d.first_reply_p50_ms) + ' / ' + duration(d.first_reply_p95_ms);
      $('recent-errors').textContent = fmt(d.error);
      $('recent-note').textContent =
        `近 15 分钟接收且仍保留的主请求 ${d.sample_count} 条，首回复样本 ${d.reply_samples} 条；` +
        Object.entries(d.channels)
          .map(([name, c]) => `${name}：成功 ${c.success} / 失败 ${c.error} / 运行 ${c.active}`)
          .join('；') +
        '。重启和记录回收会缩短样本范围；取消不计入成功率。';
    } catch (error) {
      $('recent-note').textContent = '近期统计暂不可用：' + error.message;
    } finally {
      recentLoading = false;
    }
  }

  window.fetchRecentMetrics = fetchRecentMetrics;
})();
