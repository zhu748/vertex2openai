/* Real Uvicorn lifecycle, temporary state, fake credentials, no provider calls. */
const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const { once } = require('node:events');
const { mkdtemp, rm, mkdir } = require('node:fs/promises');
const { tmpdir } = require('node:os');
const path = require('node:path');
const net = require('node:net');
const { chromium } = require('playwright');
const wait = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const password = 'proxy-integration-fixture';
const fixture = [
  'from main import app',
  'import model_loader, uvicorn, os',
  'model_loader._next_refresh_allowed = float("inf")',
  'model_loader._model_cache = model_loader._load_local_models_config()',
  'uvicorn.run(app, host="127.0.0.1", port=int(os.environ["POOL_PORT"]), log_level="warning", lifespan="on")'
].join('\n');

async function main() {
  const dir = await mkdtemp(path.join(tmpdir(), 'v2-proxy-'));
  const reservation = net.createServer();
  reservation.listen(0, '127.0.0.1');
  await once(reservation, 'listening');
  const port = reservation.address().port;
  await new Promise((resolve) => reservation.close(resolve));
  const origin = 'http://127.0.0.1:' + port;
  let server,
    browser,
    context,
    log = '';
  const errors = [];
  async function stop() {
    if (context) {
      await context.close();
      context = null;
    }
    if (server && server.exitCode === null && server.signalCode === null) {
      const ended = once(server, 'exit');
      server.kill('SIGTERM');
      await ended;
    }
  }
  async function boot() {
    await stop();
    server = spawn(process.env.PYTHON || 'python', ['-c', fixture], {
      cwd: path.resolve(__dirname, '../app'),
      env: {
        ...process.env,
        STATE_DIR: dir,
        POOL_PORT: String(port),
        API_KEY: password,
        ADMIN_PASSWORD: password,
        VERTEX_EXPRESS_API_KEYS: '[]',
        GOOGLE_COOKIES: '[]',
        PROXY_URLS: '[]',
        UPSTREAM_MODE: 'mixed',
        KEEPALIVE_URL: ''
      }
    });
    for (const stream of [server.stdout, server.stderr])
      stream.on('data', (data) => {
        log = (log + data).slice(-3500);
      });
    for (let i = 0; i < 150; i++) {
      if (server.exitCode !== null) throw Error(log);
      if (
        await fetch(origin + '/healthz').then(
          (r) => r.ok,
          () => false
        )
      )
        break;
      await wait(100);
    }
    context = await browser.newContext({ baseURL: origin, viewport: { width: 1280, height: 940 } });
    context.setDefaultTimeout(10000);
    context.on('page', (p) => p.on('pageerror', (e) => errors.push(e.message)));
    await send('/api/login', { password });
    console.log('Started Uvicorn process', server.pid);
  }
  async function send(url, data, method = data ? 'POST' : 'GET') {
    const r = await context.request.fetch(url, { method, data });
    assert.equal(r.status(), 200, await r.text());
    return r.json();
  }
  const snapshot = () => send('/api/proxies');
  const map = (s) => Object.fromEntries(s.accounts.map((a) => [a.ref, a.node]));
  const image = async (page, name) => {
    if (!process.env.UI_SCREENSHOT_DIR) return;
    await mkdir(process.env.UI_SCREENSHOT_DIR, { recursive: true });
    await page.screenshot({ path: path.join(process.env.UI_SCREENSHOT_DIR, name + '.png') });
  };
  const act = (p, name) => p.locator('[data-pm-action="' + name + '"]').first();
  const submit = async (p) => p.locator('.pm-dialog[open] [type=submit]').click();
  const settled = async (p) => p.locator('.pm-dialog').waitFor({ state: 'hidden' });
  try {
    browser = await chromium.launch({
      executablePath: process.env.PLAYWRIGHT_CHROMIUM_EXECUTABLE || undefined
    });
    await boot();
    await send('/api/settings', { cookie_auto_refresh: false });
    await send('/api/express-keys', {
      keys: Array.from({ length: 10 }, (_, i) => ({
        key: 'key-fixture-' + i,
        project_id: 'project',
        note: 'Key fixture ' + i
      }))
    });
    await send('/api/cookie-accounts', {
      accounts: Array.from({ length: 10 }, (_, i) => ({
        id: 'row-' + i,
        cookie: 'SAPISID=cookie-fixture-' + i + '; SID=test',
        project_id: 'project'
      }))
    });
    const page = await context.newPage();
    await page.goto('/#channel');
    await page
      .locator('#keys-list details')
      .first()
      .evaluate((d) => (d.open = true));
    await page.fill('#key-note-0', '未提交的备注');
    const popupReady = page.waitForEvent('popup');
    await act(page, 'window').click();
    const popup = await popupReady;
    await popup.waitForURL('**/proxies');
    await act(popup, 'add').click();
    await popup.fill(
      '[name=text]',
      'http://alice:password@one.invalid:80#东京\nsocks5://two.invalid:1080#新加坡\nhttp://three.invalid:8888#首尔'
    );
    await submit(popup);
    await settled(popup);
    await popup.locator('.pm-node').nth(2).waitFor();
    assert(!(await popup.locator('body').innerText()).includes('password'));
    await act(popup, 'allocate').click();
    await submit(popup);
    await popup.getByRole('heading', { name: '确认随机分配' }).waitFor();
    assert.equal(await popup.locator('.pm-dialog .pm-line').count(), 20);
    await submit(popup);
    await settled(popup);
    await page
      .locator('.pm-route')
      .filter({ hasText: '随机固定' })
      .nth(19)
      .waitFor({ state: 'attached' });
    assert.equal(await page.inputValue('#key-note-0'), '未提交的备注');
    const before = map(await snapshot());
    assert.equal(Object.keys(before).length, 20);
    assert(Object.values(before).every(Boolean));
    let calls = 0;
    await context.route('**/api/proxy/test', async (route) => {
      const body = route.request().postDataJSON();
      assert(body.node_id || body.ref);
      assert(!body.proxy_url);
      calls++;
      await route.fulfill({
        json: {
          ok: true,
          latency_ms: body.target === 'cookie' ? 82 : 56,
          status_code: 403,
          setup_ms: 3,
          message: 'ok'
        }
      });
    });
    await act(popup, 'all').click();
    await popup.locator('.pm-measure .pm-ok').nth(5).waitFor();
    assert.equal(calls, 6);
    await page.locator('#keys-list .pm-quick .pm-ok').nth(9).waitFor();
    await page.locator('#cookies-list .pm-quick .pm-ok').nth(9).waitFor();
    const quickReady = page.waitForResponse((r) => r.url().endsWith('/api/proxy/test'));
    await act(page, 'quick-test').click();
    await quickReady;
    await page.locator('#keys-list .pm-quick .pm-ok').first().waitFor();
    assert.equal(calls, 7);
    await image(popup, 'pool-desktop');
    for (const width of [320, 390, 768, 1024]) {
      await popup.setViewportSize({ width, height: 820 });
      assert(await popup.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
      if (width === 390) await image(popup, 'pool-phone');
    }
    // Only retry the failed target, never change a binding because of a failed
    // or interrupted probe. Hold requests until Stop so this needs no sleeps.
    const pathTest = '**/api/proxy/test';
    await context.route(
      pathTest,
      (route) => route.fulfill({ json: { ok: false, status_code: 407, message: '代理认证失败' } }),
      { times: 1 }
    );
    await act(popup, 'test').click();
    await act(popup, 'failed').waitFor();
    await popup.locator('.pm-measure .pm-error').filter({ hasText: '代理认证失败' }).waitFor();
    const beforeRetry = calls;
    await act(popup, 'failed').click();
    await popup.locator('.pm-measure .pm-ok').nth(5).waitFor();
    assert.equal(calls, beforeRetry + 1);
    let release;
    const gate = new Promise((resolve) => (release = resolve));
    const held = async (route) => {
      await gate;
      await route.abort().catch(() => {});
    };
    await context.route(pathTest, held);
    try {
      const started = popup.waitForRequest(pathTest);
      await act(popup, 'all').click();
      await started;
      await act(popup, 'stop').click();
      await popup.locator('.pm-notice').filter({ hasText: '测速已停止' }).waitFor();
    } finally {
      release();
      await context.unroute(pathTest, held);
    }
    assert.deepEqual(map(await snapshot()), before);
    await act(popup, 'add').click();
    await popup.fill('[name=text]', 'https://four.invalid:443#香港');
    await submit(popup);
    await settled(popup);
    assert.deepEqual(map(await snapshot()), before);
    await boot();
    let data = await snapshot();
    assert.deepEqual(map(data), before);
    const victim = Object.values(before)[0];
    const deletion = await context.newPage();
    await deletion.goto('/proxies');
    const planReady = deletion.waitForResponse((r) => r.url().endsWith('/api/proxies/preview'));
    await deletion.locator('[data-pm-action=delete][data-key="' + victim + '"]').click();
    const preview = await (await planReady).json();
    await deletion.getByRole('button', { name: '确认删除' }).waitFor();
    await image(deletion, 'pool-delete');
    assert.deepEqual(map(await snapshot()), before);
    const affected = Object.keys(before).filter((ref) => before[ref] === victim);
    assert.deepEqual(Object.keys(preview.plan).sort(), affected.sort());
    await submit(deletion);
    await settled(deletion);
    const after = map(await snapshot());
    for (const [ref, id] of Object.entries(before)) {
      if (id === victim) {
        assert(after[ref] && after[ref] !== victim);
        assert.equal(after[ref], preview.plan[ref]);
      } else assert.equal(after[ref], id);
    }
    await boot();
    data = await snapshot();
    assert.deepEqual(map(data), after);
    console.log(
      '20 stable bindings after first restart,',
      affected.length,
      'reassigned after deletion,',
      20 - affected.length,
      'untouched, all stable after second restart.'
    );
    const mainPage = await context.newPage();
    await mainPage.goto('/#channel');
    for (const selector of ['#keys-list', '#cookies-list']) {
      const first = mainPage.locator(selector + ' .pm-quick').first();
      await first.locator('[data-pm-action=pick]').click();
      await mainPage.locator('.pm-dialog input[value="' + data.nodes[0].id + '"]').check();
      await submit(mainPage);
      await settled(mainPage);
      await first.getByText(/手动固定/).waitFor();
    }
    await mainPage.click('#tab-proxies');
    await mainPage.locator('#panel-proxies .pm-node').first().waitFor();
    await image(mainPage, 'pool-in-console');
    await act(mainPage, 'bind').click();
    await mainPage.locator('.pm-dialog .pm-line').first().waitFor();
    await act(mainPage, 'close').click();
    await act(mainPage, 'delete').click();
    await mainPage
      .locator('.pm-dialog [role=alert]')
      .filter({ hasText: '请先切换手动固定' })
      .waitFor();
    await act(mainPage, 'close').click();
    const switched = map(await snapshot());
    assert.equal(switched[data.accounts[0].ref], data.nodes[0].id);
    assert.equal(switched[data.accounts[10].ref], data.nodes[0].id);
    const autoSaved = mainPage.waitForResponse(
      (r) => r.request().method() === 'PATCH' && r.url().endsWith('/api/proxies')
    );
    await mainPage.click('#pm-auto');
    assert.equal((await autoSaved).status(), 200);
    await mainPage.click('#tab-channel');
    await mainPage.click('[onclick="addKeyRow()"]');
    await mainPage.fill('#key-10', 'offline-new-1');
    await mainPage.fill('#project-10', 'project-one');
    await mainPage.click('[onclick="addKeyRow()"]');
    await mainPage.fill('#key-11', 'offline-new-2');
    await mainPage.fill('#project-11', 'project-two');
    await mainPage.locator('#keys-list [data-pm-action=pick]').last().click();
    await mainPage.locator('.pm-dialog input[value="' + data.nodes[1].id + '"]').check();
    await submit(mainPage);
    await settled(mainPage);
    const listSaved = mainPage.waitForResponse(
      (r) => r.request().method() === 'POST' && r.url().endsWith('/api/express-keys')
    );
    await mainPage.click('[onclick*="saveExpressKeys"]');
    assert.equal((await listSaved).status(), 200);
    const saved = await snapshot();
    assert.equal(saved.accounts[10].mode, 'random');
    assert(saved.accounts[10].node);
    assert.equal(saved.accounts[11].mode, 'fixed');
    assert.equal(saved.accounts[11].node, data.nodes[1].id);
    for (const [ref, id] of Object.entries(switched)) assert.equal(map(saved)[ref], id);
    assert.deepEqual(errors, []);
    console.log(
      'Dual windows, drafts, switching, deletion guard, probe retry/cancel and mobile layout passed.'
    );
  } catch (error) {
    console.error(log, errors);
    throw error;
  } finally {
    await stop();
    await browser?.close();
    await rm(dir, { recursive: true, force: true });
  }
}
main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
