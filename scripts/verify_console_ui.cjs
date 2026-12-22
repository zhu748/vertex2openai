/* Optional browser regression. Requires Playwright + Chromium and requirements-dev.txt.
 * Run: node scripts/verify_console_ui.cjs
 * PLAYWRIGHT_CHROMIUM_EXECUTABLE can select an existing Chromium binary.
 * UI_SCREENSHOT_DIR optionally saves screenshots. Uses temporary state and fake keys;
 * UI_TEST_CJK_FONT optionally supplies a local CJK font for minimal CI images.
 * lifespan is disabled and probes are intercepted, so no Google requests are made.
 */
const assert = require('node:assert/strict');
const {spawn} = require('node:child_process');
const {mkdtemp, rm, mkdir, readFile} = require('node:fs/promises');
const {tmpdir} = require('node:os');
const path = require('node:path');
const http = require('node:http');
const {chromium} = require('playwright');

const root = path.resolve(__dirname, '..');
const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));
const fixtureAPIKey = 'ui-browser-test';
const fixtureAdminPassword = process.env.UI_USE_API_KEY_LOGIN === '1' ? '' : 'ui-browser-admin-secret';
const fixtureConsolePassword = fixtureAdminPassword || fixtureAPIKey;
const modelLeaf = 'gemini-3.5-flash-lite';
const bareAlias = modelLeaf + '-search';
const scopedModel = `projects/fixture-project/locations/global/publishers/google/models/${modelLeaf}`;
const opaqueModel = 'projects/fixture-project/locations/global/endpoints/example';
const opaqueAlias = opaqueModel + '-search';
const strippedModel = opaqueModel + '-other';
const ownershipModels = ['constructor', 'toString', 'valueOf', 'hasOwnProperty', 'ordinary-control'];
const fixture = `
import time
from main import app
import model_loader
model_loader._next_refresh_allowed = float('inf')  # use only the packaged model catalog
model_loader._model_cache = model_loader._load_local_models_config()
model_loader._model_cache['models'].extend(['${scopedModel}', '${bareAlias}', '${opaqueModel}', '${opaqueAlias}', '${strippedModel}'])
model_loader._model_cache['models'].extend(${JSON.stringify(ownershipModels)})
from logger import stats, rt_logger
from request_tracking import request_registry
from runtime_state import app_state
import uvicorn, os
app_state.set_express_keys([{'key':'ui-fixture-key','project_id':'fixture-project','project_source':'auto','enabled':True}])
app_state.set_cookie_accounts([])
app_state.set_model_override('${modelLeaf}', {'default_max_tokens':321,'first_reply_timeout_seconds':23})
app_state.set_model_override('${opaqueModel}', {'default_max_tokens':321,'sampling_policy':'allowed'})
app_state.set_model_override('${strippedModel}', {'sampling_policy':'deprecated'})
# Start disabled so checking the guard below makes a real model-specific edit.
# Its production default is already enabled; an unchanged value is not posted.
app_state.update_settings({'default_max_tokens':41,'image_aspect_ratio':'16:9','express_location':'us-west2','express_ua_profile':'custom','express_ua_custom':'fixture-gateway/'+'x'*360,
                          'hide_thoughts':True,'native_thinking_mode':'request','prefill_cot_guard':False})
stats.total_requests=32
stats.success_requests=25
stats.error_requests=5
stats.retry_counts=4
stats.prompt_tokens=900
stats.completion_tokens=100
for i in range(32):
    trace=request_registry.create('/v1/chat/completions')
    trace.started-=30+i
    trace.configure(model='gemini-4-argon' if i<30 else 'gemini-4-argon-antitruncation-stream',
                    protocol='openai',channel='express',stream=True,mode='stream',
                    upstream_model='projects/fixture-project/locations/global/publishers/google/models/gemini-4-argon',
                    project_id='fixture-project')
    trace.start_generation()
    trace.attempt()
    trace.upstream_chunk()
    trace.milestone('first_reply','收到模型首回复（包含思考）。',phase='thinking')
    trace.log('诊断内容 <img src=x onerror="window.uiInjected=true">')
    if i<30:
        trace.milestone('first_content','已发送正文首字。',phase='streaming')
        if i<5: trace.fail('测试上游错误：连接中断，请稍后重试。',502)
        trace.end_generation('error' if i<5 else 'succeeded')
        trace.end_connection()
    elif i==31:
        trace.add_retry()
        trace.retry(30,'测试 429：正在等待下一次尝试。')
        trace.end_connection(disconnected=True)
rt_logger.push('ERROR UI_TEST_ERROR 测试错误日志')
rt_logger.push('WARN UI_TEST_WARN 测试警告与重试')
rt_logger.push('UI_TEST_INFO <img src=x onerror="window.uiInjected=true">')
uvicorn.run(app,host='127.0.0.1',port=int(os.environ['UI_TEST_PORT']),lifespan='off',log_level='warning')
`;

// Second writer uses the real fixture API, not the open editor's JavaScript state.
async function checkFieldActionFocus(page, origin, savedModel) {
  const key = 'default_max_tokens';
  const field = page.locator('#' + key);
  const button = page.locator('#source-' + key + ' button');
  const draft = page.locator('#scope-draft-state');
  const discard = page.getByRole('button', { name: '撤销本模型修改' });
  const reload = () => page.evaluate(() => loadParams());
  const write = async (model, data) => {
    const response = await page.request.post(
      origin + '/api/model-overrides/' + encodeURIComponent(model),
      { data }
    );
    assert.equal(response.status(), 200, await response.text());
  };
  const owned = (value) => ({ present: true, value });
  const tabToAction = async () => {
    await field.focus();
    await page.keyboard.press('Tab');
    const node = await button.elementHandle();
    assert.ok(
      await node.evaluate((el) => el === document.activeElement),
      'Tab should reach the field action'
    );
    return node;
  };
  const expectAction = async (node, retained, reason) => {
    const state = await node.evaluate((el) => [
      el.isConnected,
      el === document.querySelector('#source-default_max_tokens button'),
      el === document.activeElement
    ]);
    assert.deepEqual(state, [retained, retained, retained], reason);
  };

  await page.selectOption('#model-sel', scopedModel);
  assert.equal(await field.inputValue(), '321');
  const pin = await tabToAction();
  await reload();
  await expectAction(pin, true, 'unchanged GET must keep the focused pin action');
  await write(modelLeaf, {
    first_reply_timeout_seconds: 27,
    _expected: { first_reply_timeout_seconds: owned(23) }
  });
  await reload();
  assert.equal(await page.inputValue('#first_reply_timeout_seconds'), '27');
  await expectAction(pin, true, 'a change to a different field must not steal focus');
  await page.keyboard.press('Enter');
  assert.equal(await button.getAttribute('data-value'), 'true');
  assert.equal(await draft.isVisible(), true);
  await discard.click();

  const oldPin = await tabToAction();
  await write(modelLeaf, { [key]: 377, _expected: { [key]: owned(321) } });
  await reload();
  assert.equal(await field.inputValue(), '377');
  await expectAction(oldPin, false, 'do not pin a newly inherited value with stale Enter');
  await page.keyboard.press('Enter');
  assert.equal(await draft.isVisible(), false);
  await tabToAction();
  await page.keyboard.press('Enter');
  assert.deepEqual(await savedModel(), { [key]: 377, _expected: { [key]: { present: false } } });

  const oldRemoval = await tabToAction();
  await write(modelLeaf, { [key]: 488, _expected: { [key]: owned(377) } });
  await reload();
  assert.equal(await field.inputValue(), '377'); // Visible own value unchanged, removal now restores 488.
  await expectAction(oldRemoval, false, 'a different inheritance target is a new action');
  await page.keyboard.press('Enter');
  assert.equal(await draft.isVisible(), false);
  assert.equal(await button.getAttribute('data-value'), 'true');

  await field.fill('431');
  const oldDraft = await tabToAction();
  await write(scopedModel, { [key]: 421, _expected: { [key]: owned(377) } });
  await reload();
  assert.equal(await field.inputValue(), '431'); // Same draft and target, different saved baseline.
  assert.match(await draft.innerText(), /另一页面修改/);
  await expectAction(oldDraft, false, 'a different compare-and-set baseline is a new action');
  await page.keyboard.press('Enter');
  assert.equal(await field.inputValue(), '431');
  await discard.click();

  await write(scopedModel, { _inherit: [key], _expected: { [key]: owned(421) } });
  await write(modelLeaf, {
    [key]: 321,
    first_reply_timeout_seconds: 23,
    _expected: { [key]: owned(488), first_reply_timeout_seconds: owned(27) }
  });
  await reload();
  assert.equal(await field.inputValue(), '321');
  assert.equal(await page.inputValue('#first_reply_timeout_seconds'), '23');
}

// Hold delivery, not persistence: both the catalog read and the override receipt
// come from the fixture server. Other reads must be free to finish first.
async function withHeldResponse(page, pattern, start, during) {
  let announce, release;
  const ready = new Promise(resolve => { announce = resolve; });
  const resume = new Promise(resolve => { release = resolve; });
  await page.route(pattern, async route => {
    const response = await route.fetch();
    announce(response);
    await resume;
    await route.fulfill({response});
  }, {times: 1});
  const pending = start();
  try {
    const response = await Promise.race([ready, pending.then(() => {
      throw new Error('Expected a pending request to ' + pattern);
    })]);
    assert.equal(response.status(), 200);
    await during(response);
  } finally {
    release();
    await pending;
  }
}

async function checkOrphanDiscardFocus(page, origin, hidden, writes) {
  const model = 'ordinary-control', sibling = 'gemini-4-carbon';
  const cap = '#default_max_tokens', reply = '#first_reply_timeout_seconds';
  const path = '/api/model-overrides/' + model;
  const reload = () => page.evaluate(() => loadParams());
  const pick = id => page.selectOption('#model-sel', id);
  const focus = async id => {
    const button = page.getByRole('button', {name: '撤销 ' + id + ' 的草稿', exact: true});
    await button.focus();
    return button.elementHandle();
  };
  const focused = node => node.evaluate(el => el.isConnected && el === document.activeElement);
  const saved = async () => (await page.request.get(origin + '/api/model-overrides')).json();
  const before = await saved(), count = writes.length;
  await pick(model);
  await page.fill(cap, '71');
  await page.fill(reply, '17');
  await pick(sibling);
  const siblingValue = await page.inputValue(cap);
  await page.fill(cap, String(Number(siblingValue) + 1));
  await pick('__global__');
  hidden.add(model); hidden.add(sibling);
  await reload();
  const idle = await focus(sibling);
  await withHeldResponse(page, '**/api/capabilities', reload, async response => {
    assert.ok((await response.json()).models.includes(sibling)); // Older list restores it.
    await reload(); // Newer snapshot still has both drafts unavailable.
    assert.ok(await focused(idle), 'an unchanged catalog refresh must retain keyboard focus');
  });
  assert.ok(await focused(idle), 'the late older catalog must not replace the discard target');
  await page.keyboard.press('Space');
  hidden.clear(); await reload();
  await pick(sibling);
  assert.equal(await page.inputValue(cap), siblingValue);
  await pick(model);
  assert.deepEqual([await page.inputValue(cap), await page.inputValue(reply)], ['71', '17']);
  assert.equal(writes.length, count, 'keyboard discard is local to the chosen sibling');

  // Exercise the save lifecycle directly; the regular save button locks its
  // fieldset. Only browser delivery of the genuine two-field POST is delayed.
  let old;
  await withHeldResponse(page, '**' + path, () => page.evaluate(() => saveModelOverride()), async response => {
    assert.deepEqual((await response.json()).saved_override, {default_max_tokens: 71, first_reply_timeout_seconds: 17});
    await page.fill(cap, '83'); // Newer than the submitted edit.
    await pick('__global__');
    hidden.add(model); await reload();
    old = await focus(model);
  });
  const staleConnected = await old.evaluate(el => el.isConnected);
  await page.keyboard.press('Enter');
  hidden.clear(); await reload(); await pick(model);
  assert.deepEqual([staleConnected, await page.inputValue(cap), await page.inputValue(reply)],
    [false, '83', '17'], 'a stale Enter must not discard the rebased edit');
  assert.deepEqual(writes.slice(count), [{default_max_tokens: 71, first_reply_timeout_seconds: 17,
    _expected: {default_max_tokens: {present: false}, first_reply_timeout_seconds: {present: false}}}]);
  assert.deepEqual(await saved(), {...before, [model]: {default_max_tokens: 71, first_reply_timeout_seconds: 17}});
}

async function main() {
  const state = await mkdtemp(path.join(tmpdir(), 'vertex-console-ui-'));
  const reservation = http.createServer();
  await new Promise(resolve => reservation.listen(0, '127.0.0.1', resolve));
  const port = reservation.address().port;
  await new Promise(resolve => reservation.close(resolve));
  const origin = `http://127.0.0.1:${port}`;
  const server = spawn(process.env.PYTHON || 'python', ['-u', '-c', fixture], {
    cwd: path.join(root, 'app'),
    env: {...process.env, STATE_DIR: state, API_KEY: fixtureAPIKey, ADMIN_PASSWORD: fixtureAdminPassword, UI_TEST_PORT: String(port),
      VERTEX_EXPRESS_API_KEY: '', VERTEX_EXPRESS_API_KEYS: '', GOOGLE_COOKIE: '', GOOGLE_COOKIES: '',
      GOOGLE_PROJECT_ID: '', GOOGLE_PROJECT_IDS: '', PROXY_URL: '', PROXY_URLS: '', UPSTREAM_MODE: 'api_key', MODELS_CONFIG_URL: ''},
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let serverOutput = '';
  for (const stream of [server.stdout, server.stderr]) stream.on('data', data => { serverOutput = (serverOutput + data).slice(-5000); });
  let browser;
  let passed = 0;
  const check = label => { console.log('✓ ' + label); passed++; };
  const screenshots = process.env.UI_SCREENSHOT_DIR;
  if (screenshots) await mkdir(screenshots, {recursive: true});
  try {
    for (let i = 0; i < 100; i++) {
      if (server.exitCode !== null) throw new Error('Fixture server failed: ' + serverOutput);
      try { if ((await fetch(origin)).ok) break; } catch {}
      if (i === 99) throw new Error('Fixture server did not start: ' + serverOutput);
      await sleep(100);
    }
    browser = await chromium.launch({headless: true,
      executablePath: process.env.PLAYWRIGHT_CHROMIUM_EXECUTABLE || undefined,
      args: ['--no-sandbox']});
    // SEC-P2-5 后服务端响应携带 CSP（script-src 无 unsafe-eval），
    // Playwright 的 evaluate/waitForFunction 需要页内 eval——测试上下文
    // 显式 bypassCSP（生产 CSP 不放宽，仅测试工具链豁免）。
    const context = await browser.newContext({viewport: {width: 1440, height: 1000}, bypassCSP: true});
    // Ordinary remote HTTP origins do not expose randomUUID. Account creation
    // must work there too; the server owns durable Cookie account identities.
    await context.addInitScript(() => Object.defineProperty(Crypto.prototype, 'randomUUID', {value: undefined}));
    const errors = [], external = [];
    context.on('page', page => {page.on('pageerror', error => errors.push(error.message));
      // SEC-P3-4：Cookie reveal 的二次口令 prompt 用独立控制台口令应答。
      page.on('dialog', dialog => dialog.type() === 'prompt' ? dialog.accept(fixtureConsolePassword) : dialog.accept());});
    await context.route('**/*', route => {
      if (!route.request().url().startsWith(origin)) {external.push(route.request().url());return route.abort();}
      return route.continue();
    });
    if(process.env.UI_TEST_CJK_FONT){
      await context.route('**/__ui-test-font.otf',route=>route.fulfill({path:process.env.UI_TEST_CJK_FONT,contentType:'font/otf'}));
      await context.addInitScript(()=>document.addEventListener('DOMContentLoaded',()=>{
        const style=document.createElement('style');
        style.textContent="@font-face{font-family:ConsoleReviewCJK;src:url('/__ui-test-font.otf')}body{font-family:ConsoleReviewCJK,sans-serif!important}";
        document.head.append(style);
      }));
    }
    const page = await context.newPage();
    const responseFor = (pathname, method = 'POST') => page.waitForResponse(r => new URL(r.url()).pathname === pathname && r.request().method() === method);
    const screenshot = async name => {if (screenshots) await page.screenshot({path: path.join(screenshots, name + '.png'), fullPage: false});};
    const openTab = async tab => {
      await page.evaluate(t => switchTab(t), tab);
      if(tab==='channel') {
        // Keep locator indexes stable as clicks remove the closed state.
        const summaries = page.locator('#view-channel .account-editor > summary:visible');
        for(const summary of await summaries.all()) {
          if(!await summary.evaluate(el => el.parentElement.open)) await summary.click();
        }
        assert.equal(await page.locator('#view-channel .account-editor:not([open]) > summary:visible').count(), 0);
      }
    };
    const openProxyForm = async () => {await page.click('#proxy-tab-form');};
    const finishProxyBatch = async (allowEmpty=false) => {
      await page.waitForSelector('#proxy-panel-import:not(.hidden)');
      await page.click('#proxy-import-preview');
      await page.waitForFunction(()=>!document.querySelector('#proxy-import-preview-panel').classList.contains('hidden') && document.querySelector('#proxy-stop-tests').classList.contains('hidden') && !document.querySelector('#proxy-import-preview').matches(':disabled'));
      if(allowEmpty){assert.equal(await page.locator('#proxy-import-add').isDisabled(),true);await page.click('#proxy-tab-list');}
      else {await page.click('#proxy-import-add');await page.waitForSelector('#proxy-panel-list:not(.hidden)');}
    };
    await page.goto(origin);
    await page.fill('#loginPwd', 'wrong-password');
    await page.click('#loginBtn');
    await page.waitForFunction(() => document.querySelector('#loginErr').textContent.includes('密码错误'));
    await page.click('#pwdEyeBtn');
    assert.equal(await page.getAttribute('#loginPwd', 'type'), 'text');
    await page.fill('#loginPwd', fixtureConsolePassword);
    await page.click('#loginBtn');
    await page.waitForSelector('#kpiTotal');
    if(process.env.UI_TEST_CJK_FONT)await page.evaluate(()=>document.fonts.ready);
    await page.waitForFunction(() => document.querySelector('#kpiTotal').textContent === '32');
    await page.waitForFunction(() => document.querySelector('#model-sel').options.length > 1);
    assert.equal(await page.textContent('#kpiOkSub'), '成功率 83.3%');
    assert.match(await page.textContent('#tokenRadarList'), /900/);
    assert.match(await page.textContent('#tokenRadarList'), /100/);
    await screenshot('overview-desktop');
    check('登录错误、密码显隐、真实统计比例和本地资源');

    for (const id of ['paper-day', 'pop-day', 'star-night', 'lacquer-night', 'vinyl-night', 'sky-day']) {
      await page.locator(`#sideThemeGrid button[onclick*="${id}"]`).click();
      await page.waitForFunction(theme => document.documentElement.dataset.theme === theme, id);
    }
    await page.reload();
    await page.waitForFunction(() => document.documentElement.dataset.theme === 'sky-day');
    await page.waitForFunction(() => settingsLoaded && capabilitiesLoaded);
    await openTab('channel');
    await page.click('#subChanTestBtn');
    await page.waitForFunction(() => document.querySelector('#labTarget').options.length > 1);
    await page.fill('#labPrompt', 'fixture input');
    let submittedLab;
    await page.route('**/api/lab/run', async route => {
      submittedLab = route.request().postDataJSON();
      const mockEvents = [
        {type:'thought',delta:'test reasoning'}, {type:'content',delta:'test reply <b>'},
        {type:'done',finish_reason:'stop',meta:{channel:'express'},
         usage:{prompt_tokens:12,output_tokens:4,cached_tokens:6,thoughts_tokens:2},
         timing:{conn:0.1,think:0.2,gen:0.4,total:0.7,tps:10}}
      ];
      await route.fulfill({ contentType:'text/event-stream',
        body:mockEvents.map(event=>'data: '+JSON.stringify(event)+'\n\n').join('') });
    });
    const target = await page.locator('#labTarget option[value^="key:"]').first().getAttribute('value');
    await page.selectOption('#labTarget', target);
    await page.click('#labSendBtn');
    await page.waitForFunction(() => document.querySelector('#labStreamText').textContent.includes('test reply <b>'));
    assert.equal(submittedLab.target, target);
    assert.equal(submittedLab.prompt, 'fixture input');
    assert.equal(await page.locator('#labStreamText b').count(), 0);
    await page.locator('[data-labview=tokens]').click();
    assert.match(await page.textContent('#labTokTotal'), /18/);
    await page.unroute('**/api/lab/run');

    await page.evaluate(() => {
      const originalFetch = window.fetch;
      window.fetch = (url, opts) => {
        if (url !== '/api/lab/run') return originalFetch(url, opts);
        window.fetch = originalFetch;
        return Promise.resolve(new Response(new ReadableStream({ start(controller) {
          const encoder = new TextEncoder();
          window.pushLabPacket = (packet, end) => {
            controller.enqueue(encoder.encode(packet));
            if (end) controller.close();
          };
        } })));
      };
    });
    await page.click('#labSendBtn');
    await page.waitForFunction(() => window.pushLabPacket);
    const labFrame = (type, fields) => 'data: ' + JSON.stringify({ type, ...fields }) + '\n\n';
    const pushLab = (packet, end = false) => page.evaluate(([part, complete]) => window.pushLabPacket(part, complete), [packet, end]);
    const thoughtFrame = labFrame('thought', {delta:'分段思考'});
    await pushLab(thoughtFrame.slice(0, -1));
    await pushLab('\n' + labFrame('content', {delta:'正文 <em>\n![fixture](dat'}));
    await page.waitForFunction(() => document.getElementById('labStreamText').textContent.includes('正文 <em>'));
    assert.equal(await page.textContent('#labThoughtText'), '分段思考');
    assert.equal(await page.locator('#labStreamText em').count(), 0);
    const imageFrame = labFrame('content', {delta:'a:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+jf2YAAAAASUVORK5CYII=)'});
    for (const fragment of imageFrame.match(/.{1,13}|\n/g)) await pushLab(fragment);
    await page.waitForFunction(() => document.getElementById('labStreamText').textContent.includes('正在接收图像数据'));
    await pushLab(labFrame('done', {meta:{channel:'express'}}) + labFrame('error', {code:500}), true);
    await page.locator('#labImageGallery img').waitFor();
    assert.equal(await page.textContent('#labStreamText'), '正文 <em>');
    assert.equal(await page.locator('#labErrorCard').isVisible(), false);
    check('实测增量渲染、分段 SSE、跨片图像与结束状态');

    await page.click('#subChanConfigBtn');
    await openTab('overview');
    check('六套离线主题、定向实测、流式正文转义和 Token 统计');

    await openTab('channel');
    const savedLab = page.locator('#keys-list [data-lab-credential]').first();
    const savedTarget = await savedLab.getAttribute('data-lab-credential');
    await savedLab.click();
    await page.waitForFunction(value => document.querySelector('#labTarget').value === value, savedTarget);
    assert.ok(await page.locator('#labModel optgroup').count());
    assert.ok(await page.locator('#labModel option[value$="-search"]').count());
    await page.click('#subChanConfigBtn');

    await page.goto(origin + '/#params?scope=' + encodeURIComponent(scopedModel));
    await page.waitForFunction(value => document.querySelector('#model-sel').value === value, scopedModel);
    await page.setViewportSize({width:390,height:900});
    await page.selectOption('#mobile-nav','runtime');
    assert.equal(await page.locator('#view-runtime').isVisible(), true);
    await page.selectOption('#mobile-nav','requests');
    assert.equal(await page.locator('#view-requests').isVisible(), true);
    await page.setViewportSize({width:1440,height:1000});
    check('原有移动页选择与模型深链接，已保存凭证入口与实测变体目录');

    let sawLiveAction = false, charCount = 3;
    const fakeTrace = 'trace-1234567890abcdef';
    await page.route('**/api/live', route => route.fulfill({ json: { active: [
      { req_id:fakeTrace, model:'fixture-live', phase:'retrying', is_stream:true, chars:charCount,
        can_abort:true, can_retry:true, cred_label:'Express', status:'running', retries:1 }
    ] } }));
    await page.route('**/api/live/' + fakeTrace + '/retry', route => {
      sawLiveAction = true;
      return route.fulfill({ json: {ok:true} });
    });
    await openTab('overview');
    const retryLive = page.locator('#pulseStack [data-live-action=retry]');
    await retryLive.waitFor();
    await retryLive.focus();
    charCount = 15;
    await page.waitForFunction(() => document.getElementById('pulseStack').textContent.includes('15 字'));
    assert.equal(await retryLive.evaluate(el => document.activeElement === el), true);
    await retryLive.click();
    await page.waitForFunction(() => document.getElementById('toastHost').textContent.includes('本地退避'));
    assert.equal(sawLiveAction, true);
    await page.unroute('**/api/live');
    await page.unroute('**/api/live/' + fakeTrace + '/retry');
    check('实时脉冲原位更新保留键盘焦点，提前重试正确发送到受控接口');

    const fixtureRecord = (id, model, group, finish_reason, code=200) =>
      ({id,model,group,finish_reason,code,trace_id:fakeTrace,total_time:1});
    const recordPath = /\/api\/records\?/;
    const fixtureRecords = [
        fixtureRecord(54,'fixture-success','ok','stop'),
        fixtureRecord(53,'fixture-trunc','ok','length'),
        fixtureRecord(52,'fixture-failure','err','',502),
        fixtureRecord(51,'fixture-cancel','cancel','',499),
        ...Array.from({length:50},(_,i)=>fixtureRecord(50-i,'other-'+i,'ok','stop'))
    ];
    await page.route(recordPath,route=>{
      const q = new URL(route.request().url()).searchParams;
      const group = q.get('group');
      const term = q.get('search') || '';
      const model = q.get('model');
      const filtered = fixtureRecords.filter(row =>
        (!group || group === 'all' || row.group === group) &&
        (!model || row.model === model) && `${row.model} ${row.trace_id}`.includes(term));
      return route.fulfill({json:{
        version:99999, total:54, ok_count:52, err_count:1, filtered_total:filtered.length,
        records:filtered.slice(0,Number(q.get('limit'))), models:fixtureRecords.map(row=>row.model)
      }});
    });
    await openTab('logs');
    await page.click('#logsSubRecBtn');
    await page.waitForFunction(() => document.querySelectorAll('#recordList .record-item').length === 50);
    const record = (model) => page.locator('#recordList .record-item').filter({hasText:model});
    assert.match(await record('fixture-success').locator('.pill.success').textContent(), /成功/);
    assert.match(await record('fixture-trunc').locator('.pill.warning').textContent(), /截断/);
    assert.match(await record('fixture-failure').locator('.pill.danger').textContent(), /502/);
    assert.match(await record('fixture-cancel').textContent(), /已取消/);
    await page.click('#recordMore');
    await page.waitForFunction(() => document.querySelectorAll('#recordList .record-item').length === 54);
    await page.fill('#recordSearch','fixture-success');
    await page.waitForFunction(() => document.querySelectorAll('#recordList .record-item').length === 1);
    await record('fixture-success').locator('summary').click();
    assert.equal(await record('fixture-success').getByRole('button',{name:'打开请求诊断'}).getAttribute('data-request'),fakeTrace);
    await page.click('#fltRecErr');
    assert.equal(await page.inputValue('#recordSearch'), 'fixture-success');
    await page.waitForFunction(() => document.querySelectorAll('#recordList .record-item').length === 0);
    const showAll = page.getByRole('button', {name:'显示全部记录'});
    await showAll.focus();
    await showAll.press('Enter');
    assert.equal(await page.inputValue('#recordSearch'), '');
    assert.equal(await page.getAttribute('#fltRecAll', 'aria-pressed'), 'true');
    assert.equal(await page.evaluate(() => document.activeElement.id), 'recordSearch');
    await page.waitForFunction(() => document.querySelectorAll('#recordList .record-item').length === 50);
    await page.click('#recordMore');
    await page.waitForFunction(() => document.querySelectorAll('#recordList .record-item').length === 54);
    await page.unroute(recordPath);
    await openTab('overview');
    check('调用摘要兼容旧状态格式，支持分页加载、搜索与请求详情跳转');



    await page.focus('#tab-overview');
    await page.keyboard.press('ArrowRight');
    assert.equal(await page.getAttribute('#tab-channel', 'aria-selected'), 'true');
    check('导航支持键盘与 ARIA 状态');

    await openTab('params');
    assert.equal(await page.inputValue('#native_thinking_mode'), 'request');
    await page.selectOption('#model-sel', scopedModel);
    const tokens = '#default_max_tokens';
    const firstReply = '#first_reply_timeout_seconds';
    const savedModel = async (button = '#btn-scope-save', method = 'POST', model = scopedModel) => {
      const complete = responseFor('/api/model-overrides/' + encodeURIComponent(model), method);
      await page.click(button);
      const result = await complete;
      assert.equal(result.status(), 200, await result.text());
      await page.waitForFunction(() => !document.querySelector('#btn-scope-save').disabled);
      return result.request().postDataJSON();
    };
    assert.equal(await page.inputValue(tokens), '321');
    assert.equal(await page.inputValue(firstReply), '23');
    assert.equal(await page.inputValue('#anti_truncation_mode'), 'both');
    assert.match(await page.textContent('#source-default_max_tokens'), /继承基础模型/);
    assert.doesNotMatch(await page.textContent('#model-sel option:checked'), /★/);
    await page.fill(tokens, '987');
    await page.fill(firstReply, '44');
    assert.deepEqual(await savedModel(), {
      default_max_tokens: 987, first_reply_timeout_seconds: 44,
      _expected: {default_max_tokens:{present:false}, first_reply_timeout_seconds:{present:false}},
    });
    assert.match(await page.textContent('#model-sel option:checked'), /★/);
    assert.equal(await page.inputValue('#anti_truncation_mode'), 'off');
    await page.selectOption('#model-sel', modelLeaf);
    assert.equal(await page.inputValue(tokens), '321');
    await page.selectOption('#model-sel', scopedModel);
    assert.equal(await page.inputValue(tokens), '987');
    await page.click('#source-first_reply_timeout_seconds button[data-value=true]');
    assert.equal(await page.inputValue(firstReply), '0');
    await page.click('#source-default_max_tokens button[data-value=true]');
    assert.equal(await page.inputValue(firstReply), '23');
    assert.equal(await page.inputValue(tokens), '321');
    const inherit = await savedModel();
    assert.deepEqual(new Set(inherit._inherit), new Set(['default_max_tokens', 'first_reply_timeout_seconds']));
    assert.equal(await page.inputValue(tokens), '321');
    assert.doesNotMatch(await page.textContent('#model-sel option:checked'), /★/);
    await page.fill(tokens, '555');
    await savedModel();
    assert.deepEqual(await savedModel('#btn-scope-clear', 'DELETE'), {expected_override:{default_max_tokens:555}});
    assert.equal(await page.inputValue(tokens), '321');
    assert.equal(await page.inputValue(firstReply), '23');
    assert.equal(await page.inputValue('#anti_truncation_mode'), 'both');
    await page.selectOption('#model-sel', bareAlias);
    assert.equal(await page.inputValue(tokens), '321');
    assert.match(await page.textContent('#source-default_max_tokens'), /继承基础模型/);
    await page.click('#source-default_max_tokens button[data-value=false]');
    assert.deepEqual(await savedModel('#btn-scope-save', 'POST', bareAlias), {
      default_max_tokens: 321, _expected: {default_max_tokens: {present: false}}
    });
    assert.equal(await page.inputValue(firstReply), '0'); // exact record now owns this alias
    assert.deepEqual(await savedModel('#btn-scope-clear', 'DELETE', bareAlias), {expected_override:{default_max_tokens:321}});
    assert.equal(await page.inputValue(firstReply), '23');
    check('带路径的模型与裸别名均按完整 ID 保存；固定和重置只影响所选记录，继承显示与基础模型一致');

    // A configured name that is also an Object method is still an ordinary model ID.
    const absentLabels = [], absentDeletes = [];
    const countDeletes = request => {
      if (request.method() === 'DELETE' && new URL(request.url()).pathname.startsWith('/api/model-overrides/'))
        absentDeletes.push(new URL(request.url()).pathname);
    };
    page.on('request', countDeletes);
    try {
      for (const model of ownershipModels) {
        await page.selectOption('#model-sel', model);
        absentLabels.push(await page.textContent('#model-sel option:checked'));
        await page.evaluate(() => clearModelOverride()); // wait for the clear action to settle
      }
    } finally { page.off('request', countDeletes); }
    assert.deepEqual({ labels:absentLabels, deletes:absentDeletes }, { labels:ownershipModels, deletes:[] });

    const ownedName = ownershipModels[0];
    await page.selectOption('#model-sel', ownedName);
    await page.fill(tokens, '77');
    assert.deepEqual(await savedModel('#btn-scope-save', 'POST', ownedName), {
      default_max_tokens:77, _expected:{default_max_tokens:{present:false}}
    });
    assert.equal(await page.textContent('#model-sel option:checked'), ownedName + ' ★');
    assert.deepEqual(await savedModel('#btn-scope-clear', 'DELETE', ownedName), {
      expected_override:{default_max_tokens:77}
    });
    assert.equal(await page.textContent('#model-sel option:checked'), ownedName);
    check('已配置的模型名只按自身记录标星；无记录清除不写入，真实记录按快照保存和清除');

    await checkFieldActionFocus(page, origin, savedModel);
    check('字段操作经无关刷新保留 Tab/Enter；继承值、恢复目标或并发基线改变时旧焦点失效');

    // An opaque resource is a real model, but not a writable settings scope.
    for (const width of [1440, 390]) {
      await page.setViewportSize({width, height: 900});
      for (const [model, sampling] of [[opaqueAlias, '可传'], [strippedModel, '不传']]) {
        await page.selectOption('#model-sel', model);
        assert.equal(await page.locator('.scope-readonly-note').isVisible(), true);
        assert.match(await page.locator('#caps-summary').innerText(), new RegExp('采样：' + sampling));
        for (const selector of [tokens, '#btn-scope-save', '#btn-scope-clear', '.model-save-footer button'])
          assert.equal(await page.locator(selector).isVisible(), false, model + ' ' + selector);
      }
      await page.selectOption('#model-sel', '__global__');
      assert.equal(await page.locator(tokens).isVisible(), true);
      assert.equal(await page.locator('#btn-scope-save').isVisible(), true);
      if (width === 390) assert.equal(await page.locator('.model-save-footer button').isVisible(), true);
    }

    // An older capability read must not reopen a now read-only scope or discard its earlier draft.
    let legacy = true, holdNext = false, announce, release;
    const paused = new Promise(resolve => { announce = resolve; });
    const resume = new Promise(resolve => { release = resolve; });
    const scopeMetadata = async route => {
      const old = legacy, wait = holdNext;
      holdNext = false;
      const res = await route.fetch(), data = await res.json();
      if (old) delete data.capabilities[opaqueAlias].settings_read_only;
      if (wait) {announce(); await resume;}
      await route.fulfill({response: res, json: data});
    };
    await page.route('**/api/capabilities', scopeMetadata);
    await page.evaluate(() => loadParams());
    await page.selectOption('#model-sel', opaqueAlias);
    await page.fill('#inject_prefill', 'keep the prior draft');
    holdNext = true;
    const older = page.evaluate(() => loadParams());
    await paused; legacy = false;
    try { await page.evaluate(() => loadParams()); } finally { release(); }
    await older;
    assert.equal(await page.locator('.scope-readonly-note').isVisible(), true);
    let writes = 0;
    const countScopeWrite = r => {if (r.method() !== 'GET' && r.url().includes('/api/model-overrides/')) writes++;};
    page.on('request', countScopeWrite);
    await page.evaluate(async () => {
      await saveModelOverride(); await clearModelOverride();
      setFieldInheritance('default_max_tokens', false); discardModelDraft();
    });
    assert.equal(writes, 0);
    assert.ok((await page.locator('#orphaned-model-draft-list').innerText()).includes(opaqueAlias));
    legacy = true; await page.evaluate(() => loadParams());
    assert.equal(await page.inputValue('#inject_prefill'), 'keep the prior draft');
    await page.evaluate(() => discardModelDraft());
    page.off('request', countScopeWrite);
    await page.unroute('**/api/capabilities', scopeMetadata);
    await page.evaluate(() => loadParams());
    await page.setViewportSize({width:1440,height:1000});
    check('只读模型仍展示真实采样能力，旧刷新不会重开表单，隐藏操作不写入或丢草稿');

    await page.selectOption('#model-sel', 'gemini-4-argon');
    await page.fill('#first_reply_timeout_seconds', '28.5');
    assert.equal(await page.locator('#prefill_cot_guard').isChecked(), false);
    await page.check('#prefill_cot_guard');
    let pending = responseFor('/api/model-overrides/gemini-4-argon');
    await page.click('#btn-scope-save');
    let response = await pending;
    assert.equal(response.status(), 200);
    assert.equal(response.request().postDataJSON().prefill_cot_guard, true);
    assert.equal(response.request().postDataJSON().first_reply_timeout_seconds, 28.5);
    assert.deepEqual(Object.keys(response.request().postDataJSON()).sort(),['_expected','first_reply_timeout_seconds','prefill_cot_guard']);
    assert.equal((await response.json()).override.prefill_cot_guard, true);
    await page.waitForFunction(() => !document.querySelector('#btn-scope-save').disabled);
    await openTab('runtime');
    assert.equal(await page.inputValue('#express_location'),'us-west2');
    assert.match(await page.locator('#express_location option:checked').textContent(),/us-west2/);
    assert.equal(await page.locator('#cross_channel_fallback').isChecked(),false);
    assert.equal(await page.locator('#cookie_structured_output').isChecked(),false);
    await page.locator('#cookie_structured_output').check();
    assert.equal(await page.locator('#cookie_auto_refresh').isChecked(),true);
    assert.equal(await page.inputValue('#cookie_refresh_interval_seconds'),'600');
    await page.locator('#cookie_auto_refresh').check();
    await page.fill('#cookie_refresh_interval_seconds','900');
    pending = responseFor('/api/settings');
    await page.locator('button[onclick*="saveSettings"]').click();
    response = await pending;
    assert.equal(response.status(), 200);
    assert.ok(!('first_reply_timeout_seconds' in response.request().postDataJSON()));
    assert.ok(!('prefill_cot_guard' in response.request().postDataJSON()));
    assert.equal(response.request().postDataJSON().cookie_structured_output,true);
    assert.equal(response.request().postDataJSON().cookie_auto_refresh,undefined);
    assert.equal(response.request().postDataJSON().express_location,undefined);
    const runtimeReceipt=await response.json();
    assert.equal(runtimeReceipt.cookie_auto_refresh,true);
    assert.equal(runtimeReceipt.express_location,'us-west2');
    assert.equal(response.request().postDataJSON().cookie_refresh_interval_seconds,900);
    const upstreamSettingsPage=await context.newPage();
    await upstreamSettingsPage.goto(origin+'/#params');
    await upstreamSettingsPage.waitForFunction(()=>document.querySelector('#cookie_structured_output')?.checked===true);
    await upstreamSettingsPage.waitForFunction(()=>document.querySelector('#cookie_auto_refresh')?.checked===true && document.querySelector('#cookie_refresh_interval_seconds')?.value==='900');
    await upstreamSettingsPage.close();
    await page.bringToFront();
    check('Cookie 结构化输出默认关闭、自动续期默认开启，保存后在新页面正确回填');
    await openTab('params');
    await page.selectOption('#model-sel', '__global__');
    assert.equal(await page.inputValue('#image_aspect_ratio'), '16:9');
    assert.match(await page.locator('#model-sel option').first().textContent(), /全局默认/);
    assert.equal(await page.locator('.model-scope-section #prefill_cot_guard').count(), 1);
    check('模型与全局保存作用域、思维链守卫分组、生图比例回填');

    await page.fill('#first_reply_timeout_seconds', '35');
    await page.selectOption('#model-sel', 'gemini-4-argon');
    await page.fill('#first_reply_timeout_seconds', '41');
    await page.fill('#inject_prefill', '模型草稿：保留切换前的文字');
    await page.selectOption('#model-sel', '__global__');
    assert.equal(await page.inputValue('#first_reply_timeout_seconds'), '35');
    assert.equal(await page.locator('#scope-draft-state').isVisible(), true);
    await page.selectOption('#model-sel', 'gemini-4-argon');
    assert.equal(await page.inputValue('#first_reply_timeout_seconds'), '41');
    assert.equal(await page.inputValue('#inject_prefill'), '模型草稿：保留切换前的文字');
    await page.selectOption('#sampling_policy', 'allowed');
    assert.match(await page.textContent('#sampling-note'), /强制保留/);
    await page.selectOption('#sampling_policy', 'deprecated');
    assert.match(await page.textContent('#sampling-note'), /强制剥离/);
    await page.selectOption('#sampling_policy', 'auto');
    assert.match(await page.textContent('#sampling-note'), /自动移除/);
    await page.fill('#default_top_p', '2');
    await page.click('#btn-scope-save');
    await page.waitForFunction(()=>document.querySelector('#default_top_p').getAttribute('aria-invalid')==='true' && document.activeElement.id==='default_top_p');
    assert.equal(await page.locator('#default_top_p-error').isVisible(),true);
    await page.fill('#default_top_p','');
    assert.equal(await page.getAttribute('#default_top_p','aria-invalid'),null);
    let releaseModel, modelStarted;
    const modelGate=new Promise(resolve=>{releaseModel=resolve;});
    const modelReady=new Promise(resolve=>{modelStarted=resolve;});
    await page.route('**/api/model-overrides/gemini-4-argon',async route=>{modelStarted();await modelGate;await route.continue();});
    pending=responseFor('/api/model-overrides/gemini-4-argon');
    await page.click('#btn-scope-save');
    await modelReady;
    assert.equal(await page.locator('#first_reply_timeout_seconds').isDisabled(),true);
    assert.equal(await page.locator('#model-sel').isDisabled(),true);
    assert.equal(await page.locator('#btn-scope-clear').isDisabled(),true);
    await page.evaluate(()=>loadNotice('params','测试：保存期间不应重载表单'));
    await page.locator('#params-load-error button').click();
    assert.match(await page.textContent('#toast'),/正在处理/);
    assert.equal(await page.locator('#model-sel').isDisabled(),true);
    releaseModel();
    response=await pending;
    assert.equal(response.status(),200);
    await page.waitForFunction(()=>!document.querySelector('#model-sel').matches(':disabled'));
    assert.equal(await page.locator('#scope-draft-state').isVisible(),false);
    await page.unroute('**/api/model-overrides/gemini-4-argon');
    await page.evaluate(()=>loadNotice('params',''));
    await page.selectOption('#model-sel','__global__');
    assert.equal(await page.inputValue('#first_reply_timeout_seconds'),'35');
    check('模型草稿隔离、慢保存防覆盖、具体参数报错与采样提示');

    const staleSettings=await (await page.request.get(origin+'/api/settings')).json();
    let releaseRuntime, runtimeStarted;
    const runtimeGate=new Promise(resolve=>{releaseRuntime=resolve;});
    const runtimeReady=new Promise(resolve=>{runtimeStarted=resolve;});
    await page.route('**/api/settings',async route=>{
      const patch=route.request().postDataJSON();
      if(!patch || !('retry_max' in patch)) return route.continue();
      runtimeStarted();await runtimeGate;
      return route.fulfill({json:{...staleSettings,...patch}});
    });
    await openTab('runtime');
    await page.fill('#retry_max','11');
    const runtimeResponse=page.waitForResponse(r=>new URL(r.url()).pathname==='/api/settings' && r.request().postDataJSON()?.retry_max!==undefined);
    await page.locator('button[onclick*="saveSettings"]').click();
    await runtimeReady;
    await openTab('params');
    await page.fill('#inject_system_instruction','concurrent section save');
    pending=responseFor('/api/settings');
    await page.click('#btn-scope-save');
    response=await pending;
    assert.equal(response.status(),200);
    releaseRuntime();
    await runtimeResponse;
    await page.waitForFunction(()=>!document.querySelector('.global-settings-section').disabled);
    await page.selectOption('#model-sel','gemini-4-argon');
    await page.selectOption('#model-sel','__global__');
    assert.equal(await page.inputValue('#first_reply_timeout_seconds'),'35');
    await page.unroute('**/api/settings');
    check('不同分区同时保存时，延迟的旧响应不会回滚模型默认值');

    await openTab('channel');
    await page.waitForSelector('.k-key');
    await page.fill('.k-project', 'unsaved-manual-project');
    await page.fill('.k-proxy', 'direct');
    await page.locator('button[onclick="addKeyRow()"]').click();
    const draft = 'draft<&\"\'><img src=x onerror=window.uiInjected=true>';
    await page.locator('.k-key').nth(1).fill(draft);
    await page.route('**/api/express-keys/probe', route => route.fulfill({json: {
      keys: [{key: 'ui-fixture-key', project_id: 'probe-project', project_source: 'auto'}],
      results: [{key: 'ui-fixture-key', project_id: 'probe-project', ok: true, message: '项目探测成功'}],
    }}));
    await page.locator('.key-actions button').first().click();
    await page.waitForFunction(() => document.querySelector('.key-meta[role="status"]'));
    assert.equal(await page.locator('.k-key').count(), 2);
    assert.equal(await page.locator('.k-key').nth(1).inputValue(), draft);
    assert.equal(await page.locator('.k-project').first().inputValue(), 'unsaved-manual-project');
    assert.equal(await page.locator('.k-proxy').first().inputValue(), 'direct');
    assert.equal(await page.evaluate(() => Boolean(window.uiInjected)), false);
    await page.route('**/api/settings/mode', route => route.fulfill({status: 503, json: {error: '测试失败'}}));
    await page.click('input[name=mode][value=web_proxy]');
    await page.waitForFunction(() => document.querySelector('input[name=mode][value=api_key]').checked);
    assert.equal(await page.locator('#cookie-box').isVisible(), false);
    assert.equal(await page.locator('#keys-box').isVisible(), true);
    await page.unroute('**/api/settings/mode');
    check('凭证探测保留草稿、服务端字符串转义、通道失败回滚');
    assert.ok((await page.textContent('#fp2-status')).length<60);
    assert.equal((await page.getAttribute('#fp2-status','title')).length,376);
    await page.locator('.k-project').nth(1).fill('second-fixture-project');
    let releaseKeys, keysStarted;
    const keysGate=new Promise(resolve=>{releaseKeys=resolve;});
    const keysReady=new Promise(resolve=>{keysStarted=resolve;});
    await page.route('**/api/express-keys',async route=>{
      if(route.request().method()!=='POST') return route.continue();
      keysStarted();await keysGate;return route.continue();
    });
    pending=responseFor('/api/express-keys');
    await page.locator('button[onclick*="saveExpressKeys"]').click();
    await keysReady;
    assert.equal(await page.locator('.k-key').first().isDisabled(),true);
    assert.equal(await page.locator('button[onclick="addKeyRow()"]').isDisabled(),true);
    releaseKeys();
    response=await pending;
    assert.equal(response.status(),200);
    await page.waitForFunction(()=>!document.querySelector('.k-key').matches(':disabled'));
    assert.equal(await page.locator('.k-key').nth(1).inputValue(),draft);
    await page.unroute('**/api/express-keys');
    check('凭证保存期间隔离编辑与探测，长请求头状态不撑开页面');

    await page.getByRole('button',{name:'管理 / 添加代理',exact:true}).click();
    await openProxyForm();
    await page.fill('#proxy-paste','socks5://127.0.0.1:1080:proxy-user:p%40ss');
    await page.click('.proxy-recognize');
    await page.waitForFunction(()=>document.querySelector('#proxy-username').value==='proxy-user' && !document.querySelector('#proxy-form-add').matches(':disabled'));
    assert.equal(await page.inputValue('#proxy-password'),'p@ss');
    await openProxyForm();
    await page.click('#proxy-form-add');
    await page.waitForFunction(()=>document.querySelectorAll('[data-proxy-index]').length===1);
    await openProxyForm();
    await page.selectOption('#proxy-type','http');
    await openProxyForm();
    await page.fill('#proxy-paste','proxy-second.invalid:8080');
    await page.click('.proxy-recognize');
    await page.waitForFunction(()=>document.querySelector('#proxy-host').value==='proxy-second.invalid' && !document.querySelector('#proxy-form-add').matches(':disabled'));
    assert.equal(await page.inputValue('#proxy-type'),'http');
    await openProxyForm();
    await page.click('#proxy-form-add');
    await page.waitForFunction(()=>document.querySelectorAll('[data-proxy-index]').length===2);
    await page.click('#proxy-tab-list');
    await page.locator('[data-proxy-index="1"]').getByRole('button',{name:'将第 2 条设为首选',exact:true}).click();
    await page.click('#proxy-tab-list');
    await page.locator('[data-proxy-index="0"]').getByRole('button',{name:'编辑',exact:true}).click();
    await page.waitForFunction(()=>document.querySelector('#proxy-host').value==='proxy-second.invalid' && !document.querySelector('#proxy-form-add').matches(':disabled'));
    await openProxyForm();
    await page.fill('#proxy-port','8081');
    await page.click('#proxy-tab-list');
    await page.locator('[data-proxy-index="0"]').getByRole('button',{name:'下移第 1 条',exact:true}).click();
    assert.equal(await page.inputValue('#proxy-port'),'8081');
    assert.equal(await page.locator('[data-proxy-index="1"]').evaluate(el=>el.classList.contains('is-editing')),true);
    assert.equal(await page.textContent('#proxy-form-add'),'更新第 2 条');
    await page.click('#proxy-tab-list');
    await page.locator('[data-proxy-index="1"]').getByRole('button',{name:'上移第 2 条',exact:true}).click();
    assert.equal(await page.inputValue('#proxy-port'),'8081');
    assert.equal(await page.textContent('#proxy-form-add'),'更新第 1 条');
    await openProxyForm();
    await page.click('#proxy-form-add');
    await page.waitForFunction(()=>document.querySelector('[data-proxy-index="0"] strong').textContent.includes('8081'));
    await page.route('**/api/proxy/test',route=>route.fulfill({json:{ok:true,via_proxy:true,message:'代理连通成功',latency_ms:75,status_code:403}}));
    await page.click('#proxy-tab-list');
    await page.locator('[data-proxy-index="0"]').getByRole('button',{name:'测试',exact:true}).click();
    await page.waitForFunction(()=>document.querySelector('#proxy-result-0').textContent.includes('75 ms') && !document.querySelector('#proxy-form-add').matches(':disabled'));
    await screenshot('proxy-editor-desktop');
    await page.click('#proxy-dialog-apply');
    await page.waitForFunction(()=>!document.querySelector('#proxy-dialog').open);
    assert.equal(await page.inputValue('#proxy-input'),'http://proxy-second.invalid:8081\nsocks5://proxy-user:p%40ss@127.0.0.1:1080');
    // The raw editor accepts the same comma-separated complete URLs as env.
    await page.fill('#proxy-input','http://proxy-second.invalid:8081, socks5://proxy-user:p%40ss@127.0.0.1:1080');
    pending=responseFor('/api/settings');
    await page.locator('button[onclick*="saveProxy()"]').click();
    response=await pending;
    assert.equal(response.status(),200);
    assert.equal(response.request().postDataJSON().proxy_urls.length,2);
    await page.waitForFunction(()=>document.querySelector('#proxy-draft-state').classList.contains('hidden') && !document.querySelector('#proxy-input').matches(':disabled'));
    check('代理弹窗识别供应商格式、字段填写、特殊字符、排序、编辑、测试与持久化');

    const savedProxyText=await page.inputValue('#proxy-input');
    await page.locator('button[onclick*="testProxy()"]').click();
    await page.waitForFunction(()=>document.querySelector('#proxy-test-result').textContent.includes('75 ms') && !document.querySelector('#proxy-input').matches(':disabled'));
    await page.fill('#proxy-input','socks5://invalid.example:0');
    assert.equal(await page.locator('#proxy-draft-state').isVisible(),true);
    assert.equal(await page.locator('#proxy-test-result').isVisible(),false);
    pending=responseFor('/api/settings');
    await page.locator('button[onclick*="saveProxy()"]').click();
    assert.equal((await pending).status(),400);
    await page.waitForFunction(()=>document.activeElement.id==='proxy-input' && document.querySelector('#proxy-input').getAttribute('aria-invalid')==='true');
    await page.fill('#proxy-input',savedProxyText);
    assert.equal(await page.locator('#proxy-draft-state').isVisible(),false);
    const expiredProxyTest=route=>route.fulfill({status:401,json:{detail:'未登录'}});
    await page.route('**/api/proxy/test',expiredProxyTest);
    await page.locator('button[onclick*="testProxy()"]').click();
    await page.waitForFunction(()=>document.querySelector('#proxy-test-result').textContent.includes('登录已过期') && !document.querySelector('#proxy-input').matches(':disabled'));
    await page.unroute('**/api/proxy/test',expiredProxyTest);
    await page.fill('#proxy-input',savedProxyText);
    check('代理草稿提示、编辑后清除旧测试结果、错误定位与会话过期反馈');

    await page.getByRole('button',{name:'管理 / 添加代理',exact:true}).click();
    await openProxyForm();
    await page.selectOption('#proxy-type','sstp');
    await openProxyForm();
    await page.fill('#proxy-host','vpn.example.com');
    await openProxyForm();
    await page.fill('#proxy-username','domain\\fixture');
    await openProxyForm();
    await page.fill('#proxy-password','private:@password');
    await page.locator('#proxy-advanced summary').click();
    await openProxyForm();
    await page.fill('#proxy-sni','certificate.example.com');
    await openProxyForm();
    await page.fill('#proxy-ca','/app/certificates/company.pem');
    await openProxyForm();
    await page.fill('#proxy-mtu','1280');
    await openProxyForm();
    await page.click('#proxy-form-add');
    await page.waitForFunction(()=>document.querySelectorAll('[data-proxy-index]').length===3 && !document.querySelector('#proxy-form-add').matches(':disabled'),undefined,{polling:100});
    assert.ok(!(await page.locator('[data-proxy-index="2"] strong').textContent()).includes('private'));
    await page.click('#proxy-tab-list');
    await page.locator('[data-proxy-index="2"]').getByRole('button',{name:'编辑',exact:true}).click();
    await page.waitForFunction(()=>document.querySelector('#proxy-type').value==='sstp' && !document.querySelector('#proxy-form-add').matches(':disabled'));
    assert.equal(await page.inputValue('#proxy-port'),'443');
    assert.equal(await page.inputValue('#proxy-password'),'private:@password');
    assert.equal(await page.inputValue('#proxy-sni'),'certificate.example.com');
    assert.equal(await page.inputValue('#proxy-ca'),'/app/certificates/company.pem');
    assert.equal(await page.inputValue('#proxy-mtu'),'1280');
    await screenshot('proxy-editor-sstp');
    await openProxyForm();
    await page.click('#proxy-form-add');
    await page.waitForFunction(()=>document.querySelector('#proxy-type').value==='sstp' && !document.querySelector('#proxy-form-add').matches(':disabled'));
    await openProxyForm();
    await page.fill('#proxy-paste','turn:relay.example.com:3478?transport=tcp&username=fixture&password=private-turn-password');
    await page.click('.proxy-recognize');
    await page.waitForFunction(()=>document.querySelector('#proxy-type').value==='turn' && !document.querySelector('#proxy-form-add').matches(':disabled'));
    assert.equal(await page.inputValue('#proxy-host'),'relay.example.com');
    assert.equal(await page.locator('#proxy-tls-fields').isVisible(),false);
    await openProxyForm();
    await page.click('#proxy-form-add');
    await page.waitForFunction(()=>document.querySelectorAll('[data-proxy-index]').length===4 && !document.querySelector('#proxy-form-add').matches(':disabled'),undefined,{polling:100});
    await openProxyForm();
    await page.selectOption('#proxy-type','turns');
    await openProxyForm();
    await page.fill('#proxy-host','relay-tls.example.com');
    await openProxyForm();
    await page.fill('#proxy-username','fixture');
    await openProxyForm();
    await page.fill('#proxy-password','private-turns-password');
    await openProxyForm();
    await page.click('#proxy-form-add');
    await page.waitForFunction(()=>document.querySelectorAll('[data-proxy-index]').length===5 && !document.querySelector('#proxy-form-add').matches(':disabled'));
    await openProxyForm();
    await page.selectOption('#proxy-type','sstp');
    await openProxyForm();
    await page.fill('#proxy-paste','vpn-supplier.example|443|domain\\fixture|private@password');
    // Add also recognizes fresh paste without clicking Recognize first.
    await openProxyForm();
    await page.click('#proxy-form-add');
    await page.waitForFunction(()=>document.querySelectorAll('[data-proxy-index]').length===6 && !document.querySelector('#proxy-form-add').matches(':disabled'),undefined,{polling:100});
    assert.match(await page.locator('[data-proxy-index="5"] strong').textContent(),/sstp:\/\/\*\*\*@vpn-supplier.example:443/);
    await openProxyForm();
    await page.fill('#proxy-paste',JSON.stringify({iceServers:[{urls:'stun:discovery.example'},{
      urls:['turn:ice.example:3478?transport=tcp','turns:ice.example:5349?transport=tcp'],username:'fixture',credential:'private+ice%password'}]}));
    await page.click('.proxy-recognize');
    await finishProxyBatch();
    await page.waitForFunction(()=>document.querySelectorAll('[data-proxy-index]').length===8 && !document.querySelector('#proxy-form-add').matches(':disabled'));
    const node={type:'sstp',server:'json-vpn.example',username:'fixture',password:'private-json-password',name:'办公 VPN',options:{sni:'cert.example',mtu:1280}};
    await openProxyForm();
    await page.fill('#proxy-paste',JSON.stringify(node));
    await page.click('.proxy-recognize');
    await page.waitForFunction(()=>document.querySelector('#proxy-name').value==='办公 VPN' && !document.querySelector('#proxy-form-add').matches(':disabled'));
    // A changed paste takes precedence over the previous recognized fields.
    node.server='updated-json-vpn.example';node.name='备用 VPN';
    await openProxyForm();
    await page.fill('#proxy-paste',JSON.stringify(node));
    await openProxyForm();
    await page.click('#proxy-form-add');
    await page.waitForFunction(()=>document.querySelectorAll('[data-proxy-index]').length===9 && !document.querySelector('#proxy-form-add').matches(':disabled'));
    assert.match(await page.locator('[data-proxy-index="8"] strong').textContent(),/updated-json-vpn.example:443 · 备用 VPN/);
    assert.ok(!(await page.textContent('#proxy-editor-list')).includes('private'));
    await page.click('#proxy-tab-list');
    await page.locator('[data-proxy-index="8"]').getByRole('button',{name:'编辑',exact:true}).click();
    await page.waitForFunction(()=>document.querySelector('#proxy-name').value==='备用 VPN' && !document.querySelector('#proxy-form-add').matches(':disabled'));
    assert.equal(await page.inputValue('#proxy-sni'),'cert.example');
    assert.equal(await page.inputValue('#proxy-mtu'),'1280');
    await openProxyForm();
    await page.fill('#proxy-name','VPN 备份');
    await openProxyForm();
    await page.click('#proxy-form-add');
    await page.waitForFunction(()=>document.querySelector('[data-proxy-index="8"] strong').textContent.includes('VPN 备份') && !document.querySelector('#proxy-form-add').matches(':disabled'));
    await screenshot('proxy-editor-import-formats');
    await page.click('#proxy-dialog-cancel');
    check('TURN / TURNS / SSTP 多格式识别、ICE / 节点 JSON、直接添加粘贴、备注编辑与凭据脱敏');

    const originalProxyDraft=await page.inputValue('#proxy-input');
    await page.fill('#proxy-input',JSON.stringify({urls:['turn:raw-ice.example?transport=tcp','turns:raw-ice.example?transport=tcp'],username:'fixture',credential:'private-raw-ice'}));
    await page.getByRole('button',{name:'管理 / 添加代理',exact:true}).click();
    await page.click('#proxy-tab-list');
    await page.locator('[data-proxy-index="0"]').getByRole('button',{name:'编辑',exact:true}).click();
    await page.waitForFunction(()=>document.querySelectorAll('[data-proxy-index]').length===2 && !document.querySelector('#proxy-form-add').matches(':disabled'));
    assert.match(await page.locator('[data-proxy-index="0"] strong').textContent(),/turn:\/\//);
    assert.match(await page.locator('[data-proxy-index="1"] strong').textContent(),/turns:\/\//);
    await page.click('#proxy-dialog-cancel');
    await page.fill('#proxy-input',originalProxyDraft);
    check('原始 ICE JSON 编辑先展开全部节点，取消保留配置草稿');

    await page.getByRole('button',{name:'管理 / 添加代理',exact:true}).click();
    await openProxyForm();
    await page.selectOption('#proxy-type','turn');
    const pasteProxy=async value=>{
      await openProxyForm();
      await page.evaluate(text=>{
        const input=document.querySelector('#proxy-paste');
        input.value=text;input.dispatchEvent(new Event('paste',{bubbles:true}));
      },value);
    };
    await pasteProxy('test:1234@192.0.2.10:3478');
    await page.waitForFunction(()=>document.querySelector('#proxy-password').value==='1234' && !document.querySelector('#proxy-form-add').matches(':disabled'),undefined,{polling:100});
    assert.equal(await page.inputValue('#proxy-type'),'turn');
    assert.equal(await page.inputValue('#proxy-host'),'192.0.2.10');
    await openProxyForm();
    await page.click('#proxy-form-add');
    await page.waitForFunction(()=>document.querySelectorAll('[data-proxy-index]').length===3 && !document.querySelector('#proxy-form-add').matches(':disabled'),undefined,{polling:100});
    assert.equal(await page.inputValue('#proxy-type'),'turn');
    await pasteProxy('192.0.2.20:5349');
    await page.waitForFunction(()=>document.querySelector('#proxy-host').value==='192.0.2.20' && !document.querySelector('#proxy-form-add').matches(':disabled'));
    assert.equal(await page.inputValue('#proxy-type'),'turn'); // Port does not choose TLS.
    assert.equal(await page.inputValue('#proxy-port'),'5349');
    assert.equal(await page.inputValue('#proxy-username'),'');
    // 匿名 TURN（RFC 7065）合法：不再提示补齐凭据，前后端 missing_fields 均为空。
    assert.match(await page.textContent('#proxy-paste-hint'),/已识别.*检查后加入列表/);
    assert.deepEqual(await page.evaluate(()=>proxyMissingFields('turn://12.192.169.147:3479')),[]);
    // SSTP 的 MS-CHAPv2 认证协议强制：无凭据节点仍被标记待补齐（与后端同口径）。
    assert.deepEqual(await page.evaluate(()=>proxyMissingFields('sstp://192.0.2.50:443')),['账号','密码']);
    await openProxyForm();
    await page.fill('#proxy-username','test');await page.fill('#proxy-password','test');
    await openProxyForm();
    await page.click('#proxy-form-add');
    await page.waitForFunction(()=>document.querySelectorAll('[data-proxy-index]').length===4 && !document.querySelector('#proxy-form-add').matches(':disabled'),undefined,{polling:100});
    await pasteProxy('test:1234@192.0.2.30:3478\n192.0.2.40:3479');
    await finishProxyBatch();
    await page.waitForFunction(()=>document.querySelectorAll('[data-proxy-index]').length===6 && !document.querySelector('#proxy-form-add').matches(':disabled'),undefined,{polling:100});
    // 无凭据 TURN 节点直接加入：可测试、可直接应用，不再阻断保存。
    assert.equal((await page.locator('[data-proxy-index="5"] small').textContent()).includes('待补齐'),false);
    assert.equal(await page.locator('[data-proxy-index="5"]').getByRole('button',{name:'测试',exact:true}).isDisabled(),false);
    await page.click('#proxy-dialog-apply');
    await page.waitForFunction(()=>!document.querySelector('#proxy-dialog').open);
    assert.equal((await page.inputValue('#proxy-input')).split('\n').length,6);
    await page.fill('#proxy-input',originalProxyDraft);
    check('所选协议下粘贴即填字段，匿名 TURN 免凭据直通，SSTP 仍强制凭据');

    await page.getByRole('button',{name:'管理 / 添加代理',exact:true}).click();
    const legacySsPayload=Buffer.from('chacha20-ietf-poly1305:private-password@9.9.9.9:9999').toString('base64');
    await openProxyForm();
    await page.fill('#proxy-paste','ss://'+legacySsPayload);
    await page.click('.proxy-recognize');
    await page.waitForFunction(()=>document.querySelector('#proxy-type').value==='singbox' && !document.querySelector('#proxy-form-add').matches(':disabled'));
    await openProxyForm();
    await page.click('#proxy-form-add');
    await page.waitForFunction(()=>document.querySelectorAll('[data-proxy-index]').length===3 && !document.querySelector('#proxy-form-add').matches(':disabled'),undefined,{polling:100});
    assert.ok(!(await page.locator('[data-proxy-index="2"] strong').textContent()).includes(legacySsPayload));
    await page.click('#proxy-tab-list');
    await page.locator('[data-proxy-index="2"]').getByRole('button',{name:'删除第 3 条代理',exact:true}).click();
    // 分享链接协议：下拉统一归入 sing-box 节点选项，列表行显示协议://端点 与节点名。
    await openProxyForm();
    await page.fill('#proxy-paste','vless://12345678-90ab-4cde-8f90-1234567890ab@203.0.113.10:2096?security=tls&type=ws&path=%2F#NL%20Node');
    await page.click('.proxy-recognize');
    await page.waitForFunction(()=>document.querySelector('#proxy-type').value==='singbox' && !document.querySelector('#proxy-form-add').matches(':disabled'));
    // 选中 sing-box 节点后：结构化字段隐藏，粘贴框切换为节点链接输入。
    assert.equal(await page.locator('#proxy-structured-fields').evaluate(el=>el.classList.contains('hidden')),true);
    assert.equal(await page.textContent('#proxy-paste-label'),'节点链接');
    assert.equal(await page.inputValue('#proxy-paste'),'vless://12345678-90ab-4cde-8f90-1234567890ab@203.0.113.10:2096?security=tls&type=ws&path=%2F#NL%20Node');
    await screenshot('proxy-editor-singbox-node');
    await openProxyForm();
    await page.click('#proxy-form-add');
    await page.waitForFunction(()=>document.querySelectorAll('[data-proxy-index]').length===3 && !document.querySelector('#proxy-form-add').matches(':disabled'),undefined,{polling:100});
    const vlessLabel=await page.locator('[data-proxy-index="2"] strong').textContent();
    assert.ok(vlessLabel.includes('vless://203.0.113.10:2096') && vlessLabel.includes('NL Node'),vlessLabel);
    const vmessPayload=Buffer.from(JSON.stringify({v:'2',ps:'东京 01',add:'vm.example.com',port:'443',id:'11111111-2222-3333-4444-555555555555',aid:'0',scy:'auto',net:'ws',type:'none',host:'',path:'/ws',tls:'tls',sni:'',alpn:'',fp:''})).toString('base64');
    await openProxyForm();
    await page.fill('#proxy-paste','vmess://'+vmessPayload);
    await page.click('.proxy-recognize');
    await page.waitForFunction(()=>document.querySelector('#proxy-type').value==='singbox' && !document.querySelector('#proxy-form-add').matches(':disabled'));
    await openProxyForm();
    await page.click('#proxy-form-add');
    await page.waitForFunction(()=>document.querySelectorAll('[data-proxy-index]').length===4 && !document.querySelector('#proxy-form-add').matches(':disabled'),undefined,{polling:100});
    const vmessLabel=await page.locator('[data-proxy-index="3"] strong').textContent();
    assert.ok(vmessLabel.includes('vmess://vm.example.com:443') && vmessLabel.includes('东京 01'),vmessLabel);
    assert.ok(!vmessLabel.includes(vmessPayload));
    await page.click('#proxy-tab-list');
    await page.locator('[data-proxy-index="3"]').getByRole('button',{name:'删除第 4 条代理',exact:true}).click();
    await page.click('#proxy-tab-list');
    await page.locator('[data-proxy-index="2"]').getByRole('button',{name:'删除第 3 条代理',exact:true}).click();
    await openProxyForm();
    await page.fill('#proxy-paste',JSON.stringify(Array.from({length:30},(_,index)=>`http://draft-${index}.invalid:8080`)));
    await page.click('.proxy-recognize');
    await finishProxyBatch();
    await page.waitForFunction(()=>document.querySelectorAll('[data-proxy-index]').length===32 && !document.querySelector('#proxy-form-add').matches(':disabled'));
    await openProxyForm();
    await page.fill('#proxy-paste','["http://draft-0.invalid:8080","http://draft-1.invalid:8080"]');
    await page.click('.proxy-recognize');
    await finishProxyBatch(true);
    await page.waitForFunction(()=>document.querySelector('#proxy-paste').value==='' && !document.querySelector('#proxy-form-add').matches(':disabled'));
    assert.equal(await page.textContent('#proxy-editor-error'),'');
    assert.equal(await page.locator('[data-proxy-index]').count(),32);
    await page.click('#proxy-dialog-cancel');
    assert.equal(await page.inputValue('#proxy-input'),'http://proxy-second.invalid:8081\nsocks5://proxy-user:p%40ss@127.0.0.1:1080');
    check('编辑代理时排序保留输入，重复批量导入按去重后的数量校验，取消不保存草稿');

    const batchBaseline=await page.inputValue('#proxy-input');
    const batchCalls=[];
    let batchActive=0,batchMaxActive=0,failBatchNode=true,slowBatch=false;
    const slowBatchReleases=[];
    const batchProbe=async route=>{
      const body=route.request().postDataJSON();batchCalls.push(body);batchActive++;
      batchMaxActive=Math.max(batchMaxActive,batchActive);
      try{
        if(slowBatch&&body.proxy_url.includes('cancel-batch-')) await new Promise(resolve=>slowBatchReleases.push(resolve));
        else await sleep(80);
        const failed=body.proxy_url.includes('all-fail-')||(failBatchNode&&body.proxy_url.includes('batch-retry.invalid'));
        await route.fulfill({json:{ok:!failed,via_proxy:true,latency_ms:failed?8000:120,status_code:failed?504:403,
          message:failed?'本次连接超时，可重试':'目标站可达 <img src=x onerror="window.uiInjected=true">'}});
      }catch{/* Aborted browser requests have no response recipient. */}
      finally{batchActive--;}
    };
    await page.route('**/api/proxy/test',batchProbe);
    await page.getByRole('button',{name:'批量导入',exact:true}).click();
    const batchText=['http://batch-user:batch-private@batch-fast.invalid:8080#主用出口',
      'http://batch-retry.invalid:8080','socks5://batch-third.invalid:1080',
      'http://batch-user:batch-private@batch-fast.invalid:8080#同节点不同备注',
      'socks5://bad-batch.invalid:0',batchBaseline.split('\n')[0]].join('\n');
    await page.fill('#proxy-import-text',batchText);
    await page.click('#proxy-import-preview');
    await page.waitForFunction(()=>document.querySelector('#proxy-stop-tests').classList.contains('hidden')&&document.querySelector('#proxy-import-summary').textContent.includes('失败 1')&&!document.querySelector('#proxy-import-preview').matches(':disabled'));
    assert.equal(await page.locator('[data-import-id]').count(),6);
    assert.equal(await page.locator('[data-import-id] input:checked').count(),2);
    assert.equal(await page.locator('[data-import-id] [data-state="invalid"]').count(),1);
    assert.equal(await page.locator('[data-import-id] [data-state="duplicate"]').count(),2);
    assert.equal(batchMaxActive,3);
    assert.ok(!(await page.textContent('#proxy-import-list')).includes('batch-private'));
    assert.equal(await page.evaluate(()=>Boolean(window.uiInjected)),false);
    await screenshot('proxy-import-results-desktop');
    await page.click('#proxy-tab-list');
    await page.locator('[data-proxy-index="0"]').getByRole('button',{name:'下移第 1 条',exact:true}).click();
    assert.ok((await page.textContent('#proxy-result-1')).includes('75 ms'));
    await page.locator('[data-proxy-index="1"]').getByRole('button',{name:'上移第 2 条',exact:true}).click();
    await page.click('#proxy-tab-import');
    await page.selectOption('#proxy-test-target','cookie');
    assert.equal(await page.locator('[data-import-id] input:checked').count(),0);
    await page.selectOption('#proxy-test-target','vertex');
    assert.equal(await page.locator('[data-import-id] input:checked').count(),2);
    await page.locator('[data-import-id="0"] input').uncheck();
    const callsBeforeRetry=batchCalls.length;failBatchNode=false;
    await page.click('#proxy-import-retry');
    await page.waitForFunction(()=>document.querySelector('#proxy-stop-tests').classList.contains('hidden')&&document.querySelector('#proxy-import-summary').textContent.includes('通过 3'));
    assert.equal(batchCalls.length,callsBeforeRetry+1);
    assert.equal(await page.locator('[data-import-id] input:checked').count(),2);
    await page.click('#proxy-import-select');
    const failBatchSave=route=>route.request().method()==='POST'?route.fulfill({status:503,json:{error:'测试落盘失败'}}):route.fallback();
    await page.route('**/api/settings',failBatchSave);
    await page.click('#proxy-import-commit');
    await page.waitForFunction(()=>document.querySelector('#proxy-editor-error').textContent.includes('测试落盘失败')&&!document.querySelector('#proxy-import-commit').matches(':disabled'));
    assert.equal(await page.inputValue('#proxy-import-text'),batchText);
    assert.equal(await page.locator('[data-import-id] input:checked').count(),3);
    assert.equal(await page.locator('[data-proxy-index]').count(),2);
    assert.equal(await page.inputValue('#proxy-input'),batchBaseline);
    await page.unroute('**/api/settings',failBatchSave);
    let releaseBatchSave;
    const batchSaveGate=new Promise(resolve=>{releaseBatchSave=resolve;});
    const delayedBatchSave=async route=>{if(route.request().method()==='POST')await batchSaveGate;await route.fallback();};
    await page.route('**/api/settings',delayedBatchSave);
    const savingBatchRequest=page.waitForRequest(r=>new URL(r.url()).pathname==='/api/settings'&&r.method()==='POST');
    await page.click('#proxy-import-commit');await savingBatchRequest;
    assert.equal(await page.locator('#proxy-dialog-close').isDisabled(),true);
    assert.equal(await page.locator('#proxy-dialog-cancel').isDisabled(),true);
    releaseBatchSave();
    await page.waitForFunction(()=>!document.querySelector('#proxy-dialog').open);
    await page.unroute('**/api/settings',delayedBatchSave);
    const importedSettings=await (await page.request.get(origin+'/api/settings')).json();
    assert.equal(importedSettings.cookie_structured_output,true,'Proxy import must preserve the upstream structured output setting');
    const importedGlobal=importedSettings.proxy_urls;
    assert.equal(importedGlobal.length,5);
    assert.deepEqual(importedGlobal.slice(2).map(uri=>new URL(uri).hostname),['batch-fast.invalid','batch-retry.invalid','batch-third.invalid']);
    assert.equal(await page.locator('#proxy-draft-state').isVisible(),false);
    await page.fill('#proxy-input',batchBaseline);
    await page.locator('button[onclick*="saveProxy()"]').click();
    await page.waitForFunction(()=>document.querySelector('#proxy-draft-state').classList.contains('hidden')&&!document.querySelector('#proxy-input').matches(':disabled'));
    check('批量导入逐条错误、去重、三路并发、目标隔离、重试、结果保留、保存失败回滚和按原序保存');

    await page.getByRole('button',{name:'批量导入',exact:true}).click();
    await page.fill('#proxy-import-text','http://untested-one.invalid:8080\nhttp://untested-two.invalid:8080');
    await page.locator('#proxy-import-tested').uncheck();
    const callsBeforeUntested=batchCalls.length;
    await page.click('#proxy-import-preview');
    await page.waitForFunction(()=>!document.querySelector('#proxy-import-add').matches(':disabled'));
    assert.equal(batchCalls.length,callsBeforeUntested);
    await page.click('#proxy-import-add');
    await page.waitForSelector('#proxy-panel-list:not(.hidden)');
    assert.equal(await page.textContent('#proxy-result-2'),'未测试');
    await page.click('#proxy-dialog-close');
    await page.waitForSelector('#proxy-close-prompt:not(.hidden)');
    await page.locator('#proxy-close-prompt').getByRole('button',{name:'继续编辑',exact:true}).click();
    assert.equal(await page.locator('[data-proxy-index]').count(),4);
    await page.click('#proxy-dialog-cancel');
    assert.equal(await page.inputValue('#proxy-input'),batchBaseline);
    check('可选跳过测试、未测试状态、关闭前草稿保护和明确放弃操作');

    await page.getByRole('button',{name:'批量导入',exact:true}).click();
    await page.fill('#proxy-import-text',Array.from({length:40},(_,index)=>`http://capacity-${index}.invalid:8080`).join('\n'));
    await page.locator('#proxy-import-tested').uncheck();
    await page.click('#proxy-import-preview');
    await page.waitForFunction(()=>document.querySelector('#proxy-import-summary').textContent.includes('识别 40'));
    assert.equal(await page.locator('#proxy-import-commit').isDisabled(),true);
    await page.click('#proxy-import-select');
    assert.equal(await page.locator('[data-import-id] input:checked').count(),30);
    assert.equal(await page.locator('#proxy-import-commit').isDisabled(),false);
    assert.equal(await page.locator('#proxy-dialog-save').isVisible(),false);
    assert.equal(await page.locator('#proxy-dialog-apply').isVisible(),false);
    await page.click('#proxy-dialog-cancel');
    check('候选列表可超过 32 条，按剩余容量一键选择，导入视图只提供对应导入动作');

    await page.getByRole('button',{name:'批量导入',exact:true}).click();
    await page.fill('#proxy-import-text','http://all-fail-one.invalid:8080\nhttp://all-fail-two.invalid:8080');
    await page.click('#proxy-import-preview');
    await page.waitForFunction(()=>document.querySelector('#proxy-stop-tests').classList.contains('hidden')&&document.querySelector('#proxy-import-summary').textContent.includes('失败 2'));
    assert.equal(await page.locator('#proxy-import-commit').isDisabled(),true);
    assert.equal((await (await page.request.get(origin+'/api/settings')).json()).proxy_urls.length,2);
    await page.click('#proxy-dialog-cancel');
    check('全部探测失败时禁止空导入，保留原有生效代理');

    await page.getByRole('button',{name:'批量导入',exact:true}).click();
    await page.fill('#proxy-import-text',Array.from({length:8},(_,index)=>`http://cancel-batch-${index}.invalid:8080`).join('\n'));
    slowBatch=true;const callsBeforeCancel=batchCalls.length;
    await page.click('#proxy-import-preview');
    await page.waitForFunction(()=>document.querySelector('#proxy-job-state').textContent.includes('0 / 8'));
    for(let i=0;i<30&&batchCalls.length<callsBeforeCancel+3;i++)await sleep(20);
    assert.equal(batchCalls.length,callsBeforeCancel+3);
    assert.equal(await page.locator('#proxy-import-text').getAttribute('readonly'),'');
    await page.click('#proxy-stop-tests');
    await page.waitForFunction(()=>document.querySelector('#proxy-stop-tests').classList.contains('hidden'));
    assert.equal(await page.locator('[data-import-id] [data-state="cancelled"]').count(),8);
    assert.equal(await page.locator('#proxy-import-commit').isDisabled(),true);
    slowBatch=false;slowBatchReleases.splice(0).forEach(resolve=>resolve());
    await sleep(100);assert.equal(batchCalls.length,callsBeforeCancel+3);
    await page.click('#proxy-import-retry');
    await page.waitForFunction(()=>document.querySelector('#proxy-stop-tests').classList.contains('hidden')&&document.querySelector('#proxy-import-summary').textContent.includes('通过 8'));
    assert.equal(await page.locator('[data-import-id] input:checked').count(),8);
    await page.setViewportSize({width:390,height:900});
    assert.ok(await page.locator('#proxy-dialog').evaluate(el=>el.scrollWidth<=el.clientWidth));
    assert.equal(await page.locator('#proxy-import-source').evaluate(el=>el.open),false);
    assert.ok(await page.locator('[data-import-id]').first().evaluate(el=>el.getBoundingClientRect().bottom<=document.querySelector('.proxy-import-selection').getBoundingClientRect().top),'Mobile results should be visible without scrolling through the original input');
    await screenshot('proxy-import-results-mobile');
    await page.click('#proxy-dialog-cancel');
    await page.setViewportSize({width:1440,height:1000});
    await page.unroute('**/api/proxy/test',batchProbe);
    check('停止测试立即取消在途与排队项，忽略迟到结果，并可重试未完成节点；移动端导入布局');

    await page.evaluate(()=>consoleForms.openAccount('key',0));
    await page.locator('#keys-list .field-heading button').first().click();
    await page.click('#proxy-tab-list');
    await page.locator('[data-proxy-index="0"]').getByRole('button',{name:'删除第 1 条代理',exact:true}).click();
    await openProxyForm();
    await page.fill('#proxy-paste','["socks5://10.0.0.1:1080:user:pass","http://dedicated-backup:8080"]');
    await page.click('.proxy-recognize');
    await finishProxyBatch();
    await page.waitForFunction(()=>document.querySelectorAll('[data-proxy-index]').length===2 && !document.querySelector('#proxy-form-add').matches(':disabled'));
    await page.click('#proxy-dialog-apply');
    await page.waitForFunction(()=>!document.querySelector('#proxy-dialog').open);
    await page.locator('.k-fallback').first().uncheck();
    pending=responseFor('/api/express-keys');
    await page.locator('button[onclick*="saveExpressKeys"]').click();
    response=await pending;
    assert.equal(response.status(),200);
    const savedKeys=await response.json();
    assert.equal(savedKeys.keys[0].proxies.length,2);
    assert.equal(savedKeys.keys[0].proxy_fallback,false);
    check('账号专属代理批量导入与全局回退开关保存');

    pending=responseFor('/api/settings/mode');
    await page.click('input[name=mode][value=mixed]');
    response=await pending;
    assert.equal(response.status(),200);
    await page.getByRole('button',{name:'＋ 添加 Cookie',exact:true}).click();
    assert.equal(await page.evaluate(() => typeof crypto.randomUUID), 'undefined');
    await page.locator('.c-cookie').first().fill('SAPISID=ui-cookie-one; SID=ui-sid-one');
    await page.locator('.c-project').first().fill('https://console.cloud.google.com/?project=cookie-project-one');
    await page.getByRole('button',{name:'＋ 添加 Cookie',exact:true}).click();
    await page.locator('.c-cookie').nth(1).fill('SAPISID=ui-cookie-two; SID=ui-sid-two');
    await page.locator('.c-project').nth(1).fill('cookie-project-two');
    await page.locator('#cookies-list .field-heading button').first().click();
    await openProxyForm();
    await page.fill('#proxy-host','cookie-proxy.invalid');
    await openProxyForm();
    await page.fill('#proxy-port','1080');
    await openProxyForm();
    await page.fill('#proxy-username','cookie-user');
    await openProxyForm();
    await page.fill('#proxy-password','private:password');
    await openProxyForm();
    await page.click('#proxy-form-add');
    await page.waitForFunction(()=>document.querySelectorAll('[data-proxy-index]').length===1);
    await page.click('#proxy-dialog-apply');
    await page.waitForFunction(()=>!document.querySelector('#proxy-dialog').open);
    assert.equal(await page.locator('.c-cookie').nth(1).inputValue(),'SAPISID=ui-cookie-two; SID=ui-sid-two');
    await page.locator('.c-fallback').first().uncheck();
    const cookieSaveLabel='保存 Cookie 列表';
    const saveCookieList=page.getByRole('button',{name:cookieSaveLabel,exact:true});
    pending=responseFor('/api/cookie-accounts');
    await saveCookieList.click();
    response=await pending;
    assert.equal(response.status(),200);
    assert.ok(!(await response.text()).includes('ui-cookie-one'));
    await page.waitForFunction(()=>document.querySelector('.c-cookie').value==='' && !document.querySelector('.c-cookie').matches(':disabled'));
    assert.equal(await page.locator('.c-project').first().inputValue(),'cookie-project-one');
    const firstCookie=page.locator('[data-cookie-index="0"]');
    const savedCookiePreview=firstCookie.locator('.cookie-secret-preview');
    assert.equal(await savedCookiePreview.isVisible(),false);
    pending=responseFor('/api/cookie-accounts/reveal');
    await firstCookie.getByRole('button',{name:'显示 Cookie',exact:true}).click();
    response=await pending;
    assert.equal(response.status(),200);
    assert.equal(response.headers()['cache-control'],'no-store');
    await page.waitForFunction(()=>document.querySelector('.cookie-secret-preview').value==='SAPISID=ui-cookie-one; SID=ui-sid-one');
    assert.equal(await savedCookiePreview.isVisible(),true);
    assert.equal(await savedCookiePreview.evaluate(el=>el.readOnly),true);
    assert.equal(await firstCookie.locator('.c-cookie').inputValue(),'');
    assert.equal(await page.evaluate(()=>consoleForms.dirty()),false);
    if(screenshots) await firstCookie.screenshot({path:path.join(screenshots,'cookie-saved-desktop.png')});
    await firstCookie.getByRole('button',{name:'隐藏 Cookie',exact:true}).click();
    assert.equal(await savedCookiePreview.isVisible(),false);
    assert.equal(await savedCookiePreview.inputValue(),'');
    await page.evaluate(()=>Object.defineProperty(navigator,'clipboard',{configurable:true,value:{
      writeText:async text=>{window.uiCopiedCookie=text;}
    }}));
    await firstCookie.getByRole('button',{name:'复制 Cookie',exact:true}).click();
    await page.waitForFunction(()=>window.uiCopiedCookie==='SAPISID=ui-cookie-one; SID=ui-sid-one');
    assert.equal(await savedCookiePreview.isVisible(),false);
    assert.equal(await page.evaluate(()=>consoleForms.dirty()),false);
    await page.locator('.c-project').first().fill('changed-cookie-project');
    await page.locator('.c-enabled').nth(1).uncheck();
    pending=responseFor('/api/cookie-accounts');
    await saveCookieList.click();
    response=await pending;
    assert.equal(response.status(),200);
    const savedCookies=await response.json();
    assert.equal(savedCookies.enabled,1);
    assert.equal(savedCookies.accounts[0].cookie_configured,true);
    assert.equal(savedCookies.accounts[0].proxy_fallback,false);
    assert.equal(savedCookies.accounts[0].proxies[0],'socks5://cookie-user:private%3Apassword@cookie-proxy.invalid:1080');
    await page.waitForFunction(()=>!document.querySelector('.c-cookie').matches(':disabled'));
    await firstCookie.getByRole('button',{name:'显示 Cookie',exact:true}).click();
    await page.waitForFunction(()=>document.querySelector('.cookie-secret-preview').value==='SAPISID=ui-cookie-one; SID=ui-sid-one');
    await firstCookie.getByRole('button',{name:'隐藏 Cookie',exact:true}).click();
    const disabledCookie=page.locator('[data-cookie-index="1"]');
    await disabledCookie.getByRole('button',{name:'显示 Cookie',exact:true}).click();
    await page.waitForFunction(()=>document.querySelectorAll('.cookie-secret-preview')[1].value==='SAPISID=ui-cookie-two; SID=ui-sid-two');
    await disabledCookie.getByRole('button',{name:'隐藏 Cookie',exact:true}).click();
    check('保存后 Cookie 可显示、隐藏和复制；查看不产生草稿，修改其他字段后保留原值，停用账号仍可查看');
    assert.equal((await (await page.request.get(origin+'/api/settings/runtime')).json()).mode,'mixed');
    for(const selected of ['api_key','web_proxy','mixed']){
      pending=responseFor('/api/settings/mode');
      await page.click(`input[name=mode][value=${selected}]`);
      assert.equal((await pending).status(),200);
      await page.waitForFunction(mode=>!document.querySelector(`input[name=mode][value=${mode}]`).disabled,selected);
      assert.equal(await page.locator('#keys-box').isVisible(),selected!=='web_proxy');
      assert.equal(await page.locator('#cookie-box').isVisible(),selected!=='api_key');
      assert.equal(await page.locator('.k-key').count(),savedKeys.keys.length);
      assert.equal(await page.locator('.c-cookie').count(),savedCookies.accounts.length);
      assert.deepEqual((await (await page.request.get(origin+'/api/express-keys')).json()).keys,savedKeys.keys);
      assert.deepEqual((await (await page.request.get(origin+'/api/cookie-accounts')).json()).accounts,savedCookies.accounts);
    }
    await page.selectOption('#credential-strategy','roundrobin');
    await page.waitForFunction(()=>!document.querySelector('#credential-strategy').disabled);
    assert.equal((await (await page.request.get(origin+'/api/settings')).json()).roundrobin,true);
    check('三种模式显示隔离且保留两类凭证，混合模式支持多 Cookie 和轮询');

    await page.route('**/api/cookie-accounts/refresh',route=>route.fulfill({json:{
      results:[{id:savedCookies.accounts[0].id,label:'Cookie 1',status:'refreshed',detail:'已更新 SIDCC <img src=x>'}],
      total:1,refreshed:1,unchanged:0,errors:0,
    }}));
    pending=responseFor('/api/cookie-accounts/refresh');
    await page.getByRole('button',{name:'立即刷新',exact:true}).first().click();
    response=await pending;
    assert.deepEqual(response.request().postDataJSON(),{id:savedCookies.accounts[0].id});
    await page.waitForFunction(()=>document.querySelector('#cookie-accounts-refresh-result').textContent.includes('已更新 SIDCC'));
    assert.equal(await page.locator('#cookie-accounts-refresh-result img').count(),0);
    await page.unroute('**/api/cookie-accounts/refresh');
    check('单账号立即刷新显示结果，服务端文本按纯文本渲染');

    pending=responseFor('/api/settings');
    await page.selectOption('#credential-strategy','random');
    assert.equal((await pending).status(),200);
    assert.equal(await page.locator('#roundrobin').count(),0);
    check('账号调度仅有一个入口，选择后立即保存');

    await openTab('requests');
    await page.waitForSelector('#request-rows tr[data-request]');
    assert.equal(await page.locator('#request-rows tr[data-request]').count(), 25);
    await page.click('#request-next');
    await page.waitForFunction(() => document.querySelector('#request-page-info').textContent.startsWith('26'));
    assert.equal(await page.locator('#request-rows tr[data-request]').count(), 7);
    await page.click('#request-prev');
    await page.waitForFunction(() => document.querySelector('#request-page-info').textContent.startsWith('1–'));
    await page.selectOption('#request-filter', 'error');
    await page.waitForFunction(() => document.querySelectorAll('#request-rows tr[data-request]').length === 5);
    await page.fill('#request-search', 'missing-model-for-empty-state');
    await page.waitForSelector('#request-rows .empty-title');
    await page.fill('#request-search', '');
    await page.selectOption('#request-filter', 'all');
    await page.waitForSelector('#request-rows tr[data-request]');
    await page.locator('#request-rows tr[data-request]').first().focus();
    const focusedId = await page.locator('#request-rows tr[data-request]').first().getAttribute('data-request');
    await sleep(2200);
    assert.equal(await page.evaluate(() => document.activeElement.dataset.request), focusedId);
    await page.keyboard.press('Enter');
    await page.waitForSelector('#request-advanced');
    assert.equal(await page.locator('#request-detail-content > .request-metrics > div').count(), 6);
    await page.click('#request-advanced summary');
    await sleep(2200);
    assert.equal(await page.locator('#request-advanced').evaluate(el => el.open), true);
    assert.equal(await page.evaluate(() => document.activeElement.matches('#request-advanced > summary')), true);
    const copied = await page.evaluate(() => {
      const range=document.createRange();range.selectNodeContents(document.querySelector('#request-detail-logs'));
      const selection=getSelection();selection.removeAllRanges();selection.addRange(range);return selection.toString();
    });
    await sleep(2200);
    assert.equal(await page.evaluate(() => getSelection().toString()), copied);
    await page.evaluate(() => getSelection().removeAllRanges());
    assert.equal(await page.evaluate(() => Boolean(window.uiInjected)), false);
    await screenshot('request-detail-desktop');
    await page.keyboard.press('Escape');
    await page.route('**/api/requests?*', route => route.fulfill({status: 503, json: {error: '暂不可用'}}));
    await page.click('#request-refresh');
    await page.waitForSelector('#request-refresh-state.error-message');
    await page.unroute('**/api/requests?*');
    await page.click('#request-refresh');
    await page.waitForFunction(() => !document.querySelector('#request-refresh-state').classList.contains('error-message'));
    check('请求分页、筛选、空态、失败恢复、详情展开与刷新焦点');

    for (const width of [1440, 1024, 768, 390, 320]) {
      await page.setViewportSize({width, height: 900});
      for (const tab of ['overview', 'channel', 'params', 'runtime', 'requests', 'logs']) {
        await openTab(tab);
        await page.evaluate(() => scrollTo(0, 0));
        assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), `${width}px ${tab}: horizontal overflow`);
        if (width === 390 || width === 1440) await screenshot(`${tab}-${width}`);
        if(tab==='channel'){
          if(width===390 || width===320){
            await firstCookie.getByRole('button',{name:'显示 Cookie',exact:true}).click();
            await page.waitForFunction(()=>!document.querySelector('.cookie-secret-preview').hidden);
            assert.ok(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth),`${width}px Cookie preview overflow`);
            if(screenshots && width===390) await firstCookie.screenshot({path:path.join(screenshots,'cookie-saved-mobile.png')});
            await firstCookie.getByRole('button',{name:'隐藏 Cookie',exact:true}).click();
          }
          await page.locator('.account-editor').evaluateAll(items=>items.forEach(el=>el.open=false));
          assert.ok(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth));
        }
        if(tab==='params'||tab==='runtime'){
          const target=tab==='params'?'model-instructions':'runtime-compatibility';
          await page.click(`#view-${tab} .settings-jump a[href="#${target}"]`);
          await page.waitForFunction(id=>{
            const nav=document.querySelector('.mobile-header');
            const scope=document.querySelector('#model-scope');
            const scopeBottom=scope.getClientRects().length&&getComputedStyle(scope).position==='sticky'?scope.getBoundingClientRect().bottom:0;
            const top=document.getElementById(id).getBoundingClientRect().top;
            return top>=Math.max(nav?.getBoundingClientRect().bottom||0,scopeBottom)-1&&top<innerHeight;
          },target);
        }
      }
      if (width === 390) {
        const polls = await page.locator('#mobile-nav').evaluate(select => {
          const original = window.fetch, started = [];
          window.fetch = (url, options) => {
            if (String(url).startsWith('/api/requests?')) started.push(options.signal);
            return original.call(window, url, options);
          };
          try {
            select.value = 'requests';
            select.dispatchEvent(new Event('change', { bubbles: true }));
            return started.map(signal => signal.aborted);
          } finally { window.fetch = original; }
        });
        assert.deepEqual(polls, [false], 'one mobile navigation starts one live request-list read');
      } else await openTab('requests');
      await page.locator('#request-rows tr[data-request]').first().click();
      await page.waitForSelector('#request-advanced');
      assert.ok(await page.locator('#request-dialog').evaluate(el => el.scrollWidth <= el.clientWidth), `${width}px dialog overflow`);
      if (width === 390) await screenshot('request-detail-mobile');
      await page.keyboard.press('Escape');
      await openTab('channel');
      await page.getByRole('button',{name:'管理 / 添加代理',exact:true}).click();
      assert.ok(await page.locator('#proxy-dialog').evaluate(el=>el.scrollWidth<=el.clientWidth),`${width}px proxy dialog overflow`);
      assert.ok(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth),`${width}px modal page overflow`);
      if(width===390) await screenshot('proxy-editor-mobile');
      if(width===320 || width===390){
        await openProxyForm();
        await page.selectOption('#proxy-type','sstp');
        await page.locator('#proxy-advanced summary').click();
        await openProxyForm();
        await page.fill('#proxy-ca','/app/certificates/company.pem');
        await openProxyForm();
        await page.fill('#proxy-mtu','1280');
        assert.ok(await page.locator('#proxy-dialog').evaluate(el=>el.scrollWidth<=el.clientWidth),`${width}px SSTP advanced settings overflow`);
        await page.locator('#proxy-password').click();
        await openProxyForm();
        await page.fill('#proxy-host','mobile-draft.invalid');
        await openProxyForm();
        await page.fill('#proxy-port','1080');
        await openProxyForm();
        await page.fill('#proxy-password','mobile-draft');
        const fieldBounds=await page.locator('#proxy-password').evaluate(el=>{
          const rect=el.getBoundingClientRect(), header=document.querySelector('.proxy-dialog-head').getBoundingClientRect(), footer=document.querySelector('.proxy-dialog-foot').getBoundingClientRect();
          return {top:rect.top,bottom:rect.bottom,header:header.bottom,footer:footer.top};
        });
        await screenshot(`proxy-editor-${width}-fields`);
        // Layout coordinates use fractional CSS pixels while native focus
        // scrolling rounds to device pixels. Allow one pixel of rounding.
        assert.ok(fieldBounds.top>=fieldBounds.header-1 && fieldBounds.bottom<=fieldBounds.footer+1,`${width}px mobile password field obscured: ${JSON.stringify(fieldBounds)}`);
      }
      await page.keyboard.press('Escape');
      if(await page.locator('#proxy-close-prompt').isVisible()) await page.locator('#proxy-close-prompt').getByRole('button',{name:'放弃并关闭',exact:true}).click();
      assert.equal(await page.locator('#proxy-dialog').evaluate(el=>el.open),false);
    }
    check('六个配置与诊断视图、分区跳转及长请求详情通过 320 / 390 / 768 / 1024 / 1440px 宽度检查');

    await openTab('logs');
    await page.waitForSelector('.log-line.error');
    await page.selectOption('#log-level', 'error');
    assert.equal(await page.locator('.log-line:not([hidden]):not(.error)').count(), 0);
    await page.fill('#log-search', 'UI_TEST_ERROR');
    assert.equal(await page.locator('.log-line:not([hidden])').count(), 1);
    await page.fill('#log-search', 'NO_MATCH_LOG');
    assert.equal(await page.getAttribute('#logwin', 'data-empty'), 'true');
    await page.selectOption('#log-level','all');
    await page.fill('#log-search','');
    if(await page.getAttribute('#log-follow','aria-pressed')==='true') await page.click('#log-follow');
    await page.evaluate(()=>{const box=document.querySelector('#logwin');box.scrollTop=box.scrollHeight;});
    await sleep(100);
    assert.equal(await page.getAttribute('#log-follow','aria-pressed'),'false');
    await page.click('#log-clear');
    assert.equal(await page.locator('.log-line').count(), 0);
    await page.click('#log-follow');
    assert.equal(await page.getAttribute('#log-follow', 'aria-pressed'), 'true');
    check('日志搜索、级别、空态、清空与自动滚动');

    await page.route('**/api/console/overview?*', route => route.fulfill({json: {total: 0, success: 0, error: 0, retries: 0, uptime: 0}}));
    await openTab('overview');
    await page.evaluate(() => fetchStats());
    await page.waitForFunction(() => document.querySelector('#kpiTotal').textContent === '0');
    assert.equal(await page.textContent('#tokenGrandTotal'), '0');
    assert.equal(await page.textContent('#kpiOkSub'), '待命');
    check('零请求与零 Token 正确显示，避免 NaN 或虚假比例');

    const cachedComponentPage=await context.newPage();
    let componentRequests=0;
    await cachedComponentPage.route('**/static/channel-config.js*',route=>{
      componentRequests++;
      // A previous deployment used top-level names. Retrying the current
      // component must not collide with those cached declarations.
      return componentRequests===1?route.fulfill({contentType:'application/javascript',body:'let COOKIE_ACCOUNTS=[], cookiesLoaded=false, proxyEditor=null;'}):route.continue();
    });
    await cachedComponentPage.goto(origin+'/#channel');
    await cachedComponentPage.waitForFunction(()=>window.consoleChannels && document.querySelectorAll('[data-cookie-index]').length===2 && document.querySelectorAll('.k-key').length===2);
    assert.equal(componentRequests,2);
    assert.equal(await cachedComponentPage.inputValue('#first_reply_timeout_seconds'),'35');
    await cachedComponentPage.getByRole('button',{name:'管理 / 添加代理',exact:true}).click();
    await cachedComponentPage.waitForSelector('#proxy-dialog[open]');
    await cachedComponentPage.keyboard.press('Escape');
    await cachedComponentPage.close();
    check('旧版缓存脚本自动重新加载，账号与代理组件重试不发生全局变量冲突');

    const originalSettings=await (await page.request.get(origin+'/api/settings')).json();
    const offlineProxy='socks5://invalid-user:invalid-pass@127.0.0.1:9';
    assert.equal((await page.request.post(origin+'/api/settings',{data:{proxy_urls:[offlineProxy]}})).status(),200);
    const offlinePage=await context.newPage();
    await offlinePage.route('**/static/channel-config.js*',route=>route.abort());
    await offlinePage.goto(origin+'/#channel');
    await offlinePage.waitForSelector('#console-assets-error:not(.hidden)');
    await offlinePage.waitForFunction(()=>settingsLoaded && keysLoaded && runtimeLoaded && capabilitiesLoaded);
    assert.equal(await offlinePage.locator('.k-key').count(),2);
    assert.ok(await offlinePage.locator('#model-sel option').count()>1);
    assert.equal(await offlinePage.inputValue('#proxy-input'),offlineProxy);
    await offlinePage.fill('#proxy-input','http://replacement.invalid:8080');
    pending=offlinePage.waitForResponse(r=>new URL(r.url()).pathname==='/api/settings' && r.request().method()==='POST');
    await offlinePage.locator('button[onclick*="saveProxy()"]').click();
    response=await pending;
    assert.equal(response.status(),200);
    assert.deepEqual((await response.json()).proxy_urls,['http://replacement.invalid:8080']);
    await offlinePage.unroute('**/static/channel-config.js*');
    await offlinePage.evaluate(()=>reloadConfiguration());
    await offlinePage.waitForFunction(()=>window.consoleChannels && document.querySelectorAll('[data-cookie-index]').length===2);
    assert.equal(await offlinePage.locator('#console-assets-error').isHidden(),true);
    await offlinePage.getByRole('button',{name:'管理 / 添加代理',exact:true}).click();
    await offlinePage.waitForSelector('#proxy-dialog[open]');
    await offlinePage.keyboard.press('Escape');
    await offlinePage.close();
    assert.equal((await page.request.post(origin+'/api/settings',{data:{proxy_urls:originalSettings.proxy_urls}})).status(),200);
    check('代理离线且编辑器脚本不可用时，Key、模型与参数仍加载，原代理可修改保存，组件可重新加载恢复');

    // The proxy script alone can fail while the Cookie component, credentials
    // and all other controls are already loaded. Retrying must not reload forms.
    const partialPage=await context.newPage();
    let proxyBlocked=true,proxyLoads=0,channelLoads=0,cookieGets=0;
    partialPage.on('request',r=>{
      const pathname=new URL(r.url()).pathname;
      if(pathname==='/static/channel-config.js')channelLoads++;
      if(pathname==='/api/cookie-accounts'&&r.method()==='GET')cookieGets++;
    });
    await partialPage.route('**/static/proxy-editor.js*',route=>{
      proxyLoads++;return proxyBlocked?route.abort():route.continue();
    });
    await partialPage.goto(origin+'/#channel');
    await partialPage.waitForSelector('#console-assets-error:not(.hidden)');
    await partialPage.waitForFunction(()=>window.consoleChannels?.isLoaded()&&keysLoaded);
    assert.equal(channelLoads,1);assert.equal(proxyLoads,2);  // initial + automatic retry
    const cookieRow=partialPage.locator('[data-cookie-index="0"]');
    await cookieRow.locator('summary').click();await cookieRow.locator('.c-note').fill('保留的组件重试草稿');
    const beforeGets=cookieGets;proxyBlocked=false;
    await partialPage.locator('#console-assets-error button').click();
    await partialPage.waitForSelector('#console-assets-error',{state:'hidden'});
    assert.equal(channelLoads,1);assert.equal(proxyLoads,3);assert.equal(cookieGets,beforeGets);
    await cookieRow.locator('button[onclick*="manageProxies"]').click();
    await partialPage.waitForSelector('#proxy-dialog[open]');await partialPage.keyboard.press('Escape');
    assert.equal(await cookieRow.locator('.c-note').inputValue(),'保留的组件重试草稿');
    assert.equal(await partialPage.evaluate(()=>consoleForms.dirty()),true);
    await partialPage.close();
    check('仅代理脚本失败时 Cookie 仍可编辑；原地只重试缺失脚本并恢复账号弹窗，不清空草稿');

    const mismatchedPage=await context.newPage();
    await mismatchedPage.route(origin+'/',async route=>{
      const response=await route.fetch();
      await route.fulfill({response,body:(await response.text()).replace('id="proxy-dialog-close"','id="old-proxy-dialog-close"')});
    });
    await mismatchedPage.goto(origin+'/#channel');
    await mismatchedPage.waitForSelector('#console-assets-error:not(.hidden)');
    await mismatchedPage.waitForFunction(()=>settingsLoaded && keysLoaded && capabilitiesLoaded && document.querySelectorAll('[data-cookie-index]').length===2);
    assert.ok(await mismatchedPage.locator('#model-sel option').count()>1);
    assert.equal(await mismatchedPage.inputValue('#proxy-input'),originalSettings.proxy_urls.join('\n'));
    assert.ok((await mismatchedPage.textContent('#console-assets-error')).includes('版本不一致'));
    await mismatchedPage.close();
    await page.bringToFront();
    check('弹窗初始化异常不阻断 Cookie、Key、代理和本地模型目录加载');

    const failedPage = await context.newPage();
    await failedPage.route('**/api/settings', route => route.fulfill({status: 503, json: {error: 'test'}}));
    await failedPage.goto(origin + '/#params');
    await failedPage.waitForSelector('#params-load-error:not(.hidden)');
    await failedPage.locator('#btn-scope-save').click();
    await failedPage.waitForFunction(() => document.querySelector('#toast').textContent.includes('尚未加载'));
    await failedPage.unroute('**/api/settings');
    await failedPage.locator('#params-load-error button').click();
    await failedPage.waitForFunction(() => document.querySelector('#params-load-error').classList.contains('hidden'));
    await failedPage.waitForFunction(() => document.querySelector('#first_reply_timeout_seconds').value === '35' && !document.querySelector('#params-load-error button').disabled);
    assert.equal(await failedPage.getAttribute('#tab-params', 'aria-selected'), 'true');
    check('配置加载失败提示、禁止空数据保存、重试与链接定位');
    await failedPage.goto(origin+'/#global-settings');
    await failedPage.waitForFunction(()=>document.querySelector('#subParamGlobalBtn').getAttribute('aria-selected')==='true');
    await failedPage.reload();
    await failedPage.waitForFunction(()=>document.querySelector('#subParamGlobalBtn').getAttribute('aria-selected')==='true');
    assert.equal(await failedPage.locator('#global-settings').isVisible(),true);
    await failedPage.goto(origin+'/#model-scope');
    await failedPage.waitForFunction(()=>document.querySelector('#tab-params').getAttribute('aria-selected')==='true');
    await failedPage.waitForFunction(()=>document.querySelector('#first_reply_timeout_seconds').value==='35');
    assert.equal(await failedPage.locator('#scope-draft-state').isVisible(),false);
    check('参数分区链接在直接打开及刷新后定位正确，本页草稿不会跨刷新残留');
    await page.bringToFront();
    // Two real editors share an initial snapshot; the stale editor must not
    // undo a newer enable/disable change or lose its unsaved note.
    for(const [endpoint,field,kind,prefix,saveLabel] of [
      ['express-keys','keys','key','k','保存 Key 列表'],
      ['cookie-accounts','accounts','cookie','c',cookieSaveLabel]
    ]){
      const initial=await (await page.request.get(origin+'/api/'+endpoint)).json();
      const editorA=await context.newPage(), editorB=await context.newPage();
      for(const editor of [editorA,editorB]){
        await editor.goto(origin+'/#channel');
        await editor.waitForFunction(()=>keysLoaded && document.querySelectorAll('[data-cookie-index]').length===2);
        await editor.evaluate(kind=>consoleForms.openAccount(kind,0),kind);
      }
      const toggle=editorA.locator('.'+prefix+'-enabled').first();
      const enabled=await toggle.isChecked();
      await toggle.setChecked(!enabled);
      let save=editorA.waitForResponse(r=>new URL(r.url()).pathname==='/api/'+endpoint && r.request().method()==='POST');
      await editorA.getByRole('button',{name:saveLabel,exact:true}).click();
      assert.equal((await save).status(),200);
      const note='stale editor draft '+kind;
      await editorB.locator('.'+prefix+'-note').first().fill(note);
      save=editorB.waitForResponse(r=>new URL(r.url()).pathname==='/api/'+endpoint && r.request().method()==='POST');
      await editorB.getByRole('button',{name:saveLabel,exact:true}).click();
      assert.equal((await save).status(),409);
      await editorB.waitForFunction(()=>document.querySelector('#channel-load-error').textContent.includes('草稿已保留'));
      assert.equal(await editorB.locator('.'+prefix+'-note').first().inputValue(),note);
      assert.equal(await editorB.evaluate(()=>consoleForms.dirty()),true);
      const latest=await (await page.request.get(origin+'/api/'+endpoint)).json();
      assert.equal(latest[field][0].enabled,!enabled);
      assert.notEqual(latest[field][0].note,note);
      assert.equal((await page.request.post(origin+'/api/'+endpoint,{data:{[field]:initial[field],revision:latest.revision}})).status(),200);
      await editorA.close();await editorB.close();
      check(kind+' 跨标签页保存冲突返回 409，保留草稿及服务器新状态');
    }
    await page.bringToFront();
    const runtimeA=await context.newPage(), runtimeB=await context.newPage();
    for(const editor of [runtimeA,runtimeB]){
      await editor.goto(origin+'/#runtime');
      await editor.waitForFunction(()=>settingsLoaded && capabilitiesLoaded);
    }
    const oldRetry=Number(await runtimeA.inputValue('#retry_max'));
    const oldKeepalive=Number(await runtimeB.inputValue('#keepalive_interval'));
    async function saveRuntime(editor){
      const saved=editor.waitForResponse(r=>new URL(r.url()).pathname==='/api/settings' && r.request().method()==='POST');
      await editor.locator('button[onclick*="saveSettings"]').click();
      return await saved;
    }
    assert.equal(await runtimeA.inputValue('#retry_backoff_mode'),'fixed');
    assert.equal(await runtimeA.inputValue('#image_max_concurrency'),'1');
    await runtimeA.selectOption('#retry_backoff_mode','exponential');
    await runtimeA.fill('#image_max_concurrency','3');
    const resources=await saveRuntime(runtimeA);
    assert.equal(resources.status(),200);
    assert.deepEqual(resources.request().postDataJSON(),{retry_backoff_mode:'exponential',image_max_concurrency:3,
      _expected:{retry_backoff_mode:{present:true,value:'fixed'},image_max_concurrency:{present:true,value:1}}});
    assert.equal((await resources.json()).image_max_concurrency,3);
    await runtimeA.waitForFunction(()=>!consoleForms.dirty());

    await runtimeB.fill('#image_max_concurrency','2');
    const capConflict=await saveRuntime(runtimeB);
    assert.equal(capConflict.status(),409);
    assert.equal((await capConflict.json()).field,'image_max_concurrency');
    await runtimeB.waitForFunction(()=>!document.querySelector('button[onclick*="saveSettings"]').disabled);
    await runtimeB.evaluate(()=>loadParams());
    assert.equal(await runtimeB.inputValue('#retry_backoff_mode'),'exponential');
    assert.equal(await runtimeB.inputValue('#image_max_concurrency'),'2');
    await runtimeB.locator('[data-draft-group=runtime] [data-discard]').click();
    assert.equal(await runtimeB.inputValue('#image_max_concurrency'),'3');
    await runtimeB.reload();
    await runtimeB.waitForFunction(()=>settingsLoaded && capabilitiesLoaded);
    assert.equal(await runtimeB.inputValue('#retry_backoff_mode'),'exponential');
    assert.equal(await runtimeB.inputValue('#image_max_concurrency'),'3');
    await runtimeB.fill('#image_max_concurrency','');
    await runtimeB.selectOption('#retry_backoff_mode','fixed');
    const clearedCap=await saveRuntime(runtimeB);
    assert.equal(clearedCap.status(),200);
    assert.deepEqual(clearedCap.request().postDataJSON(),{retry_backoff_mode:'fixed',image_max_concurrency:1,
      _expected:{retry_backoff_mode:{present:true,value:'exponential'},image_max_concurrency:{present:true,value:3}}});
    await runtimeB.waitForFunction(()=>!consoleForms.dirty());
    check('退避模式和生图并发使用真实 API 保存并重新加载；并发冲突保留草稿，清空后恢复默认上限');
    await runtimeA.fill('#retry_max',String(oldRetry+1));
    assert.equal((await saveRuntime(runtimeA)).status(),200);
    await runtimeB.fill('#keepalive_interval',String(oldKeepalive+5));
    const disjoint=await saveRuntime(runtimeB);
    assert.equal(disjoint.status(),200);
    assert.deepEqual(Object.keys(disjoint.request().postDataJSON()).sort(),['_expected','keepalive_interval']);
    assert.equal((await disjoint.json()).retry_max,oldRetry+1);
    await runtimeB.waitForFunction(()=>!document.querySelector('button[onclick*="saveSettings"]').disabled);
    await runtimeB.fill('#retry_max',String(oldRetry+2));
    assert.equal((await saveRuntime(runtimeB)).status(),409);
    await runtimeB.waitForFunction(()=>document.querySelector('#toast').textContent.includes('另一页面'));
    assert.equal(await runtimeB.inputValue('#retry_max'),String(oldRetry+2));
    assert.equal(await runtimeB.evaluate(()=>consoleForms.dirty()),true);
    await runtimeB.evaluate(async()=>{await loadParams();await loadParams()});
    const stillConflicting=await saveRuntime(runtimeB);
    assert.equal(stillConflicting.status(),409);
    assert.deepEqual(stillConflicting.request().postDataJSON()._expected.retry_max,{present:true,value:oldRetry});
    assert.equal(await runtimeB.inputValue('#retry_max'),String(oldRetry+2));
    await runtimeB.locator('[data-draft-group=runtime] [data-discard]').click();
    assert.equal(await runtimeB.inputValue('#retry_max'),String(oldRetry+1));
    await runtimeB.fill('#keepalive_interval',String(oldKeepalive+7));
    await runtimeA.fill('#retry_max',String(oldRetry+3));
    assert.equal((await saveRuntime(runtimeA)).status(),200);
    await runtimeB.evaluate(()=>loadParams());
    assert.equal(await runtimeB.inputValue('#retry_max'),String(oldRetry+3));
    const merged=await saveRuntime(runtimeB);
    assert.equal(merged.status(),200);
    assert.deepEqual(Object.keys(merged.request().postDataJSON()).sort(),['_expected','keepalive_interval']);
    assert.equal((await merged.json()).retry_max,oldRetry+3);
    check('重新加载时仅合并实际编辑字段；同字段冲突在多次刷新后仍返回 409');
    // Hold a real committed receipt, then exercise the settings reload lifecycle
    // before the browser receives it. The normal save interaction still locks
    // its fieldset (this is not a claim that the user can type into a busy form).
    const lateBase=Number(await runtimeA.inputValue('#retry_max'));
    let announceCommit,deliverReceipt;
    const receiptCommitted=new Promise(resolve=>{announceCommit=resolve;});
    const receiptReady=new Promise(resolve=>{deliverReceipt=resolve;});
    const heldRuntimeSave=async route=>{
      if(route.request().method()!=='POST')return route.continue();
      const response=await route.fetch();
      announceCommit(response.status());
      await receiptReady;
      return route.fulfill({response});
    };
    await runtimeA.route('**/api/settings',heldRuntimeSave);
    await runtimeA.fill('#retry_max',String(lateBase+1));
    await runtimeA.selectOption('#express_location','global');
    const lateSave=saveRuntime(runtimeA);
    try{
      assert.equal(await receiptCommitted,200);
      assert.equal(await runtimeA.locator('#retry_max').isDisabled(),true);
      const newer=await runtimeB.request.post(origin+'/api/settings',{data:{retry_max:lateBase+2,express_location:'europe-west12'}});
      assert.equal(newer.status(),200);
      await runtimeA.evaluate(()=>loadParams());
    }finally{
      deliverReceipt();
    }
    assert.equal((await lateSave).status(),200);
    await runtimeA.waitForFunction(()=>!document.querySelector('#retry_max').matches(':disabled'));
    assert.equal(await runtimeA.inputValue('#retry_max'),String(lateBase+2));
    assert.equal(await runtimeA.inputValue('#express_location'),'europe-west12');
    assert.equal(await runtimeA.locator('#express_location option[value="us-west2"]').count(),0);
    assert.equal(await runtimeA.evaluate(()=>consoleForms.dirty()),false);
    await runtimeA.unroute('**/api/settings',heldRuntimeSave);
    check('迟到的运行设置保存回执不会覆盖重新加载已看到的最新设置；处理中仍锁定表单');
    await runtimeA.close();await runtimeB.close();
    check('运行设置双标签页：独立字段合并，同字段冲突返回 409 并保留草稿');
    const modelA=await context.newPage(), modelB=await context.newPage();
    for(const editor of [modelA,modelB]){
      await editor.goto(origin+'/#params');
      await editor.waitForFunction(()=>settingsLoaded && capabilitiesLoaded);
      await editor.selectOption('#model-sel','gemini-4-argon');
    }
    const oldTimeout=Number(await modelA.inputValue('#first_reply_timeout_seconds'));
    for(const [editor,value,status] of [[modelA,oldTimeout+1,200],[modelB,oldTimeout+2,409]]){
      await editor.fill('#first_reply_timeout_seconds',String(value));
      const saved=editor.waitForResponse(r=>new URL(r.url()).pathname==='/api/model-overrides/gemini-4-argon' && r.request().method()==='POST');
      await editor.click('#btn-scope-save');
      assert.equal((await saved).status(),status);
    }
    await modelB.waitForFunction(()=>document.querySelector('#toast').textContent.includes('另一页面'));
    assert.equal(await modelB.inputValue('#first_reply_timeout_seconds'),String(oldTimeout+2));
    assert.equal(await modelB.evaluate(()=>consoleForms.dirty()),true);
    const baseline=await modelB.evaluate(()=>SAVED_MODEL_OVERRIDES['gemini-4-argon']||{});
    async function resetModel(editor){
      const reset=editor.waitForResponse(r=>new URL(r.url()).pathname==='/api/model-overrides/gemini-4-argon' && r.request().method()==='DELETE');
      await editor.click('#btn-scope-clear');
      return await reset;
    }
    const staleReset=await resetModel(modelB);
    assert.equal(staleReset.status(),409);
    assert.deepEqual(staleReset.request().postDataJSON(),{expected_override:baseline});
    assert.equal(await modelB.inputValue('#first_reply_timeout_seconds'),String(oldTimeout+2));
    assert.equal(await modelB.evaluate(()=>consoleForms.dirty()),true);
    const persisted=(await (await page.request.get(origin+'/api/model-overrides')).json())['gemini-4-argon'];
    assert.equal(persisted.first_reply_timeout_seconds,oldTimeout+1);
    async function saveModelScope(editor,path){
      const pending=editor.waitForResponse(r=>new URL(r.url()).pathname===path && r.request().method()==='POST');
      await editor.click('#btn-scope-save');
      const result=await pending;
      await editor.waitForFunction(()=>!document.querySelector('#model-sel').matches(':disabled'));
      return result;
    }
    await modelB.selectOption('#model-sel','__global__');await modelB.evaluate(()=>loadParams());
    await modelB.selectOption('#model-sel','gemini-4-argon');await modelB.evaluate(()=>loadParams());
    const conflictModel=await saveModelScope(modelB,'/api/model-overrides/gemini-4-argon');
    assert.equal(conflictModel.status(),409);
    assert.deepEqual(conflictModel.request().postDataJSON()._expected.first_reply_timeout_seconds,
      Object.hasOwn(baseline,'first_reply_timeout_seconds')?{present:true,value:baseline.first_reply_timeout_seconds}:{present:false});
    assert.equal(await modelB.inputValue('#first_reply_timeout_seconds'),String(oldTimeout+2));
    await modelB.locator('button[onclick="discardModelDraft()"]').click();
    assert.equal(await modelB.inputValue('#first_reply_timeout_seconds'),String(oldTimeout+1));
    assert.equal((await resetModel(modelA)).status(),200);
    for(const editor of [modelA,modelB])await editor.selectOption('#model-sel','__global__');
    const originalGlobal=Number(await modelB.inputValue('#first_reply_timeout_seconds'));
    await modelB.fill('#first_reply_timeout_seconds',String(originalGlobal+5));
    await modelA.fill('#first_reply_timeout_seconds',String(originalGlobal+3));
    assert.equal((await saveModelScope(modelA,'/api/settings')).status(),200);
    await modelB.evaluate(async()=>{await loadParams();await loadParams();});
    const conflictGlobal=await saveModelScope(modelB,'/api/settings');
    assert.equal(conflictGlobal.status(),409);
    assert.deepEqual(conflictGlobal.request().postDataJSON(),{first_reply_timeout_seconds:originalGlobal+5,
      _expected:{first_reply_timeout_seconds:{present:true,value:originalGlobal}}});
    assert.equal(await modelB.inputValue('#first_reply_timeout_seconds'),String(originalGlobal+5));
    await modelB.locator('button[onclick="discardModelDraft()"]').click();
    assert.equal(await modelB.inputValue('#first_reply_timeout_seconds'),String(originalGlobal+3));
    await modelB.fill('#first_reply_timeout_seconds',String(originalGlobal));
    assert.equal((await saveModelScope(modelB,'/api/settings')).status(),200);
    check('模型专属与全局默认的同字段草稿经重复加载与切换页仍保留原始比较，撤销后可重新编辑');
    await modelA.close();await modelB.close();
    check('模型参数双标签页：过期保存与清除都返回 409，保留草稿并允许基于最新值清除');

    const draftPage=await context.newPage();
    await draftPage.setViewportSize({width:390,height:844});
    await draftPage.goto(origin+'/#runtime');
    await draftPage.waitForFunction(()=>settingsLoaded && capabilitiesLoaded);
    const configWrites=[];
    draftPage.on('request',request=>{
      const pathname=new URL(request.url()).pathname;
      if((pathname==='/api/settings'||pathname.startsWith('/api/model-overrides/'))&&request.method()!=='GET')
        configWrites.push(request.postDataJSON());
    });
    const unloadBlocked=()=>draftPage.evaluate(()=>{
      const event=new Event('beforeunload',{cancelable:true});
      window.dispatchEvent(event);return event.defaultPrevented;
    });
    assert.equal((await draftPage.request.post(origin+'/api/settings',{data:{retry_max:10,retry_backoff_seconds:5}})).status(),200);
    await draftPage.evaluate(()=>loadParams());
    await draftPage.fill('#retry_backoff_seconds','5.00');await draftPage.fill('#retry_max','');
    assert.equal(await draftPage.locator('#runtime-save-bar [role=status]').textContent(),'修改已保存');
    assert.equal(await unloadBlocked(),false);
    await draftPage.locator('button[onclick*="saveSettings"]').click();
    assert.match(await draftPage.textContent('#toast'),/没有需要保存/);assert.equal(configWrites.length,0);
    const retryInput=draftPage.locator('#retry_max');
    await retryInput.fill('1');await retryInput.press('End');await retryInput.press('e');
    assert.equal(await retryInput.evaluate(input=>input.validity.badInput),true);
    assert.equal(await unloadBlocked(),true);
    await draftPage.locator('button[onclick*="saveSettings"]').click();
    assert.equal(await retryInput.getAttribute('aria-invalid'),'true');assert.equal(configWrites.length,0);
    await retryInput.fill('');assert.equal(await unloadBlocked(),false);
    assert.equal((await draftPage.request.post(origin+'/api/settings',{data:{retry_max:12}})).status(),200);
    await draftPage.evaluate(()=>loadParams());
    await retryInput.fill('');
    const resetNumeric=await saveRuntime(draftPage);
    assert.equal(resetNumeric.status(),200);
    assert.deepEqual(resetNumeric.request().postDataJSON(),{retry_max:10,_expected:{retry_max:{present:true,value:12}}});
    await draftPage.waitForFunction(()=>!consoleForms.dirty());
    check('数值等价格式和默认空值不会误报草稿；未完成输入仍受校验，明确恢复默认值只写一个字段');

    const orphanModels=new Set();
    await draftPage.route('**/api/capabilities',async route=>{
      const original=await route.fetch(), payload=await original.json();
      await route.fulfill({response:original,json:{...payload,models:payload.models.filter(model=>!orphanModels.has(model))}});
    });
    await draftPage.locator('.mobile-bottom-nav [data-tab=params]').click();
    for(const [model,value] of [['gemini-4-argon','restore this draft'],['gemini-4-carbon','discard this draft']]){
      await draftPage.selectOption('#model-sel',model);
      await draftPage.fill('#inject_prefill',value);
      orphanModels.add(model);
    }
    await draftPage.evaluate(()=>loadParams());
    assert.equal(await draftPage.inputValue('#model-sel'),'__global__');
    assert.equal(await draftPage.locator('#model-sel option[value="gemini-4-argon"]').count(),0);
    const orphanNotice=draftPage.locator('#orphaned-model-drafts');
    assert.equal(await orphanNotice.isVisible(),true);
    assert.match(await orphanNotice.getByRole('status').textContent(),/2 个/);
    assert.equal(await draftPage.evaluate(()=>document.documentElement.scrollWidth<=innerWidth),true);
    assert.equal(await unloadBlocked(),true);
    const beforeOrphans=configWrites.length;
    await draftPage.click('#btn-scope-save');
    assert.match(await draftPage.textContent('#toast'),/没有需要保存/);
    await orphanNotice.getByRole('button',{name:'撤销 gemini-4-carbon 的草稿'}).click();
    assert.match(await orphanNotice.getByRole('status').textContent(),/1 个/);
    assert.equal(await unloadBlocked(),true);assert.equal(configWrites.length,beforeOrphans);
    orphanModels.clear();
    await orphanNotice.getByRole('button',{name:'重新加载模型列表'}).click();
    await orphanNotice.waitFor({state:'hidden'});
    await draftPage.waitForFunction(()=>!document.querySelector('#model-sel').matches(':disabled'));
    assert.equal(await draftPage.evaluate(()=>document.activeElement.id),'model-sel');
    assert.match(await draftPage.locator('#model-sel option[value="gemini-4-argon"]').textContent(),/草稿/);
    assert.doesNotMatch(await draftPage.locator('#model-sel option[value="gemini-4-carbon"]').textContent(),/草稿/);
    await draftPage.selectOption('#model-sel','gemini-4-argon');
    assert.equal(await draftPage.inputValue('#inject_prefill'),'restore this draft');
    const recovered=await saveModelScope(draftPage,'/api/model-overrides/gemini-4-argon');
    assert.equal(recovered.status(),200);
    assert.deepEqual(recovered.request().postDataJSON(),{inject_prefill:'restore this draft',_expected:{inject_prefill:{present:false}}});
    await draftPage.waitForFunction(()=>!consoleForms.dirty());
    check('手机上可查看并逐个撤销已下架模型的草稿；模型恢复后继续编辑且只写入原作用域');
    await checkOrphanDiscardFocus(draftPage, origin, orphanModels, configWrites);
    await draftPage.close();
    check('下架草稿的键盘焦点在无变更和过期刷新后仍指向原模型，真实保存回执到达后不会撤销新编辑');

    // Exercise the real startup/recovery buttons while the initial settings
    // and capability snapshots are delayed. No direct page-state mutation.
    const readRacePage=await context.newPage();
    const raceModel='/api/model-overrides/gemini-4-argon';
    let holdInitial=true,failInitialMode=true,announceRead,releaseRead;
    const initialSettings=new Promise(resolve=>{announceRead=resolve;});
    const allowRead=new Promise(resolve=>{releaseRead=resolve;});
    const originalCaps=readRacePage.waitForResponse(r=>new URL(r.url()).pathname==='/api/capabilities');
    await readRacePage.route('**/api/settings/runtime',route=>{
      if(!failInitialMode)return route.continue();
      failInitialMode=false;
      return route.fulfill({status:503,json:{error:'initial channel read failed'}});
    });
    await readRacePage.route('**/api/settings',async route=>{
      if(!holdInitial||route.request().method()!=='GET')return route.continue();
      holdInitial=false;
      const response=await route.fetch();
      announceRead(await response.json());
      await allowRead;
      return route.fulfill({response});
    });
    try {
      await readRacePage.goto(origin+'/#channel');
      const before=await initialSettings;
      assert.equal((await originalCaps).status(),200);
      await readRacePage.locator('#channel-load-error').getByRole('button',{name:'重新加载配置'}).click();
      await readRacePage.waitForFunction(()=>!document.querySelector('#channel-load-error button').disabled);
      await readRacePage.evaluate(() => switchTab('runtime'));
      const retryValue=before.retry_max+1;
      await readRacePage.fill('#retry_max',String(retryValue));
      assert.equal((await saveRuntime(readRacePage)).status(),200);
      await readRacePage.evaluate(() => switchTab('params'));
      await readRacePage.selectOption('#model-sel','gemini-4-argon');
      const timeoutValue=Number(await readRacePage.inputValue('#first_reply_timeout_seconds'))+5;
      await readRacePage.fill('#first_reply_timeout_seconds',String(timeoutValue));
      assert.equal((await saveModelScope(readRacePage,raceModel)).status(),200);
      const lateRead=readRacePage.waitForResponse(r=>new URL(r.url()).pathname==='/api/settings'&&r.request().method()==='GET');
      releaseRead();
      assert.equal((await lateRead).status(),200);
      await (await lateRead).finished();
      // The next real click also checks the submitted CAS, rather than only
      // comparing control text with a possibly not-yet-handled response.
      assert.equal(await readRacePage.inputValue('#first_reply_timeout_seconds'),String(timeoutValue));
      await readRacePage.fill('#first_reply_timeout_seconds',String(timeoutValue+1));
      const nextModel=await saveModelScope(readRacePage,raceModel);
      assert.equal(nextModel.status(),200);
      assert.deepEqual(nextModel.request().postDataJSON()._expected.first_reply_timeout_seconds,
        {present:true,value:timeoutValue});
      await readRacePage.evaluate(() => switchTab('runtime'));
      assert.equal(await readRacePage.inputValue('#retry_max'),String(retryValue));
      await readRacePage.fill('#retry_max',String(retryValue+1));
      const nextRuntime=await saveRuntime(readRacePage);
      assert.equal(nextRuntime.status(),200);
      assert.deepEqual(nextRuntime.request().postDataJSON()._expected.retry_max,{present:true,value:retryValue});
      await readRacePage.waitForFunction(()=>!consoleForms.dirty());
    } finally {
      releaseRead();
      await readRacePage.close();
    }
    check('初次配置读取迟到时，真实重载与保存按钮不会回滚已经确认的全局和模型设置');

    const numberPage=await context.newPage();
    const modelNumberWrites=[];
    numberPage.on('request',request=>{
      if(new URL(request.url()).pathname===raceModel&&request.method()==='POST')
        modelNumberWrites.push(request.postDataJSON());
    });
    try {
      const initial=await page.request.post(origin+raceModel,{data:{first_reply_timeout_seconds:40,default_max_tokens:512}});
      assert.equal(initial.status(),200);
      await numberPage.setViewportSize({width:390,height:844});
      await numberPage.goto(origin+'/#params');
      await numberPage.selectOption('#model-sel','gemini-4-argon');
      const leaveAndReturn=async()=>{
        await numberPage.selectOption('#model-sel','gemini-4-carbon');
        await numberPage.selectOption('#model-sel','gemini-4-argon');
      };
      const timeout=numberPage.locator('#first_reply_timeout_seconds');
      assert.equal(await timeout.inputValue(),'40');
      await timeout.press('End');await timeout.press('e');
      assert.equal(await timeout.evaluate(input=>input.validity.badInput),true);
      await leaveAndReturn();
      assert.equal(await timeout.evaluate(input=>input.validity.badInput),false);
      assert.equal(await timeout.getAttribute('aria-invalid'),'true');
      assert.match(await numberPage.textContent('#first_reply_timeout_seconds-error'),/尚未输入完成/);
      // The mobile footer is another entry point to the same save.
      await numberPage.locator('button[onclick="runAction(this,saveModelOverride)"]').click();
      await numberPage.waitForFunction(()=>document.querySelector('#toast').textContent.includes('请修正'));
      assert.deepEqual(modelNumberWrites,[]);
      assert.equal(await numberPage.evaluate(()=>consoleForms.dirty()),true);
      assert.equal((await (await page.request.get(origin+'/api/model-overrides')).json())['gemini-4-argon'].first_reply_timeout_seconds,40);
      await timeout.fill('41');await timeout.fill('');
      await leaveAndReturn();
      const cleared=await saveModelScope(numberPage,raceModel);
      assert.equal(cleared.status(),200);
      assert.deepEqual(cleared.request().postDataJSON(),{first_reply_timeout_seconds:0,
        _expected:{first_reply_timeout_seconds:{present:true,value:40}}});

      const tokens=numberPage.locator('#default_max_tokens');
      await tokens.press('End');await tokens.press('e');
      assert.equal(await tokens.evaluate(input=>input.validity.badInput),true);
      await leaveAndReturn();
      assert.equal(await tokens.getAttribute('aria-invalid'),'true');
      await numberPage.locator('button[onclick="discardModelDraft()"]').click();
      assert.equal(await tokens.inputValue(),'512');
      assert.equal(await tokens.getAttribute('aria-invalid'),null);
      assert.deepEqual(modelNumberWrites,[cleared.request().postDataJSON()]);
      await tokens.fill('');
      const nullable=await saveModelScope(numberPage,raceModel);
      assert.equal(nullable.status(),200);
      assert.deepEqual(nullable.request().postDataJSON(),{default_max_tokens:null,
        _expected:{default_max_tokens:{present:true,value:512}}});
      assert.equal(await numberPage.evaluate(()=>consoleForms.dirty()),false);
    } finally {
      await numberPage.close();
    }
    check('模型切换保留未完成的数字及校验；撤销或明确清空才会恢复超时和采样默认值');

    await openTab('runtime');
    const rawBodyToggle = page.getByRole('checkbox', {name: '暂存失败请求的原始请求体', exact: true});
    assert.equal(await rawBodyToggle.isChecked(), false);
    assert.match(await page.locator('#failed-request-body-warning').innerText(), /未经脱敏[^]*ADMIN_PASSWORD[^]*4 MiB[^]*15 分钟/);
    await rawBodyToggle.check();
    const enabledRawBody = await saveRuntime(page);
    assert.equal(enabledRawBody.status(), 200, await enabledRawBody.text());
    assert.deepEqual(enabledRawBody.request().postDataJSON(), {
      debug_failed_request_body: true, _expected: {debug_failed_request_body: {present: true, value: false}},
    });
    assert.equal((await enabledRawBody.json()).debug_failed_request_body, true);
    await page.waitForFunction(() => !consoleForms.dirty());

    // Rejected by the real generation route's input validation, before any upstream call.
    const marker = 'offline raw-body fixture';
    const rawBody = Buffer.from(`{\n  "model": null,\n  "messages":[{"role":"user","content":"${marker}"}]\n}\n`);
    const failed = await page.request.post(origin + '/v1/chat/completions', {
      data: rawBody, headers: {Authorization: 'Bearer ' + fixtureAPIKey, 'Content-Type': 'application/json'},
    });
    assert.equal(failed.status(), 422, await failed.text());
    const traceId = failed.headers()['x-trace-id'];
    assert.match(traceId, /^trace-[0-9a-f]{16}$/);
    const tracePath = '/api/requests/' + traceId;
    const traceMetadata = await page.request.get(origin + tracePath);
    assert.equal((await traceMetadata.json()).raw_body_available, true);
    assert.ok(!(await traceMetadata.text()).includes(marker), 'regular request detail must not return the raw body');

    const rawFileRequests = [];
    const logRawFileRequest = request => {
      if (new URL(request.url()).pathname === tracePath + '/raw-body') rawFileRequests.push(request);
    };
    page.on('request', logRawFileRequest);
    await openTab('requests');
    await page.fill('#request-search', traceId);
    const failedRow = page.locator(`#request-rows tr[data-request="${traceId}"]`);
    await failedRow.click();
    const downloadLink = page.getByRole('link', {name: '下载原始请求体', exact: true});
    await downloadLink.waitFor();
    assert.equal(await downloadLink.getAttribute('href'), tracePath + '/raw-body');
    assert.equal(await downloadLink.getAttribute('referrerpolicy'), 'no-referrer');
    assert.deepEqual(rawFileRequests, [], 'opening request details must not prefetch the raw body');
    assert.ok(!(await page.locator('#request-dialog').innerText()).includes(marker));
    const initialURL = page.url();
    const [download] = await Promise.all([page.waitForEvent('download'), downloadLink.click()]);
    assert.equal(download.suggestedFilename(), traceId + '-request-body.bin');
    assert.deepEqual(await readFile(await download.path()), rawBody);
    assert.equal(page.url(), initialURL);
    await page.keyboard.press('Escape');

    await openTab('runtime');
    await rawBodyToggle.uncheck();
    const disabledRawBody = await saveRuntime(page);
    assert.equal(disabledRawBody.status(), 200, await disabledRawBody.text());
    assert.deepEqual(disabledRawBody.request().postDataJSON(), {
      debug_failed_request_body: false, _expected: {debug_failed_request_body: {present: true, value: true}},
    });
    assert.equal((await disabledRawBody.json()).debug_failed_request_body, false);
    await page.waitForFunction(() => !consoleForms.dirty());
    assert.equal((await page.request.get(origin + tracePath + '/raw-body')).status(), 404);
    await openTab('requests');
    await failedRow.click();
    await page.waitForSelector('#request-advanced');
    assert.equal(await page.locator('#request-raw-body-actions').isHidden(), true);
    assert.equal(await page.getAttribute('#request-raw-body-download', 'href'), null);
    await page.keyboard.press('Escape');
    page.off('request', logRawFileRequest);
    check('失败请求暂存默认关闭并按草稿保存；详情不预读原文，管理员手动下载字节一致，停用后入口及文件同时失效');

    await page.setViewportSize({width:390,height:900});
    await page.click('#mobThemeBtn');
    const logoutButton=page.locator('#mobileThemeSheet button[onclick="logout()"]');
    const beforeLogout=page.url();
    await page.route('**/api/logout',route=>route.fulfill({status:503,json:{error:'测试退出失败'}}));
    await Promise.all([responseFor('/api/logout'), logoutButton.click()]);
    await page.waitForFunction(()=>document.querySelector('#toast').textContent.includes('测试退出失败'));
    assert.equal(page.url(),beforeLogout);
    assert.equal((await page.request.get(origin+'/api/stats')).status(),200);
    await page.unroute('**/api/logout');
    await logoutButton.click();
    await page.waitForSelector('#loginPwd');
    check('退出失败保留当前页面并提示原因，成功退出返回登录页');
    assert.deepEqual(errors, [], 'Browser JavaScript errors');
    assert.deepEqual(external, [], 'Console must work without external requests');
    console.log(`\n${passed} 组浏览器检查通过；无 JavaScript 异常或第三方资源请求。`);
  } finally {
    if (browser) await browser.close();
    server.kill('SIGTERM');
    await new Promise(resolve => {if (server.exitCode !== null) resolve();else server.once('exit', resolve);});
    await rm(state, {recursive: true, force: true});
  }
}
main().catch(error => {console.error(error);process.exitCode = 1;});
