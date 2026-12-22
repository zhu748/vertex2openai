(function () {
  'use strict';
  var T = window.AP2A_THEMES;
  var curTheme = T.normalizeTheme(
    document.documentElement.getAttribute('data-theme') || T.resolveInitialTheme()
  );
  var EYE_OPEN =
    '<svg aria-hidden="true" viewBox="0 0 24 24" width="16" height="16" fill="none" stroke="currentColor" stroke-width="1.75" stroke-linecap="round" stroke-linejoin="round"><path d="M1 12s4-8 11-8 11 8 11 8-4 8-11 8-11-8-11-8z"/><circle cx="12" cy="12" r="3"/></svg>';
  var EYE_OFF =
    '<svg aria-hidden="true" viewBox="0 0 24 24" width="16" height="16" fill="none" stroke="currentColor" stroke-width="1.75" stroke-linecap="round" stroke-linejoin="round"><path d="M17.94 17.94A10.07 10.07 0 0 1 12 20c-7 0-11-8-11-8a18.45 18.45 0 0 1 5.06-5.94M9.9 4.24A9.12 9.12 0 0 1 12 4c7 0 11 8 11 8a18.5 18.5 0 0 1-2.16 3.19m-6.72-1.07a3 3 0 1 1-4.24-4.24"/><line x1="1" y1="1" x2="23" y2="23"/></svg>';

  function renderThemes() {
    var grid = document.getElementById('loginThemeGrid');
    if (grid) grid.innerHTML = T.renderThemePickerHtml(curTheme);
    T.renderThemeFx(curTheme, { compact: true });
    T.syncThemeColorMeta(curTheme);
  }

  window.setTheme = function (id, ev) {
    var norm = T.normalizeTheme(id);
    if (norm === curTheme && document.documentElement.getAttribute('data-theme') === norm) return;
    T.transitionTheme(norm, ev, function (applied) {
      curTheme = applied;
      renderThemes();
    });
  };

  window.togglePwd = function () {
    var inp = document.getElementById('loginPwd');
    var btn = document.getElementById('pwdEyeBtn');
    var show = inp.type === 'password';
    inp.type = show ? 'text' : 'password';
    if (btn) {
      btn.setAttribute('aria-pressed', show ? 'true' : 'false');
      btn.setAttribute('aria-label', show ? '隐藏密码' : '显示密码');
      btn.innerHTML = show ? EYE_OFF : EYE_OPEN;
    }
  };

  window.handleLogin = async function (ev) {
    ev.preventDefault();
    var inp = document.getElementById('loginPwd');
    var btn = document.getElementById('loginBtn');
    var err = document.getElementById('loginErr');
    err.classList.remove('show');
    err.textContent = '';
    btn.disabled = true;
    btn.textContent = '验证中…';
    try {
      var r = await fetch('/api/login', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ password: inp.value }),
        signal: AbortSignal.timeout(10000)
      });
      var d = {};
      try {
        d = await r.json();
      } catch (e) {}
      if (r.ok && d.ok) {
        location.href = location.pathname === '/proxies' ? '/proxies' : '/';
        return false;
      }
      err.textContent = d.error
        ? d.error + ''
        : '登录失败（HTTP ' + r.status + '），请核对密码后重试。';
      err.classList.add('show');
      inp.focus();
    } catch (e) {
      err.textContent = '无法连接服务，请确认容器已启动且网络通畅后重试。';
      err.classList.add('show');
    } finally {
      btn.disabled = false;
      btn.textContent = '进入控制台';
    }
    return false;
  };

  renderThemes();
  /* Only auto-focus password input on fine-pointer desktop so mobile keeps theme picker unobstructed */
  if (window.matchMedia && window.matchMedia('(hover: hover) and (pointer: fine)').matches) {
    var pwd = document.getElementById('loginPwd');
    if (pwd) pwd.focus();
  }
})();
