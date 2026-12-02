/* Fresh page for each race. Queue responses before the real dashboard scripts
 * start; the user-visible retry exists only after an independent load fails. */
const assert = require('node:assert/strict');
const runtime = '/api/settings/runtime', mode = '/api/settings/mode';
const keys = '/api/express-keys', cookies = '/api/cookie-accounts';
const json = (body, status = 200) => new Response(JSON.stringify(body), { status });
const unavailable = () => json({}, 503);
const key = (note, project = '') => ({ key: 'offline-A', note, project_id: project,
  project_source: project ? 'auto' : '', detected_at: project ? 123 : 0,
  enabled: true, proxies: [], proxy_fallback: true });
const keyList = (note, revision) => json({ keys: [key(note)], revision });
const cookieList = () => json({ accounts: [], revision: 'separate-cookie-list' });
function hold() {
  let release;
  const pending = new Promise(resolve => { release = resolve; });
  return { pending, release };
}

async function page(boot, setup) {
  await boot(({ w, d, el, edit, requests, tick, intercept }) => {
    const queues = new Map();
    const plan = (verb, path, ...answers) => {
      const id = verb + ' ' + path;
      queues.set(id, [...(queues.get(id) || []), ...answers]);
    };
    intercept((url, options) => {
      const replies = queues.get((options.method || 'GET') + ' ' + url.pathname);
      if (!replies?.length) return;
      const next = replies.shift();
      return typeof next === 'function' ? next(JSON.parse(options.body)) : next;
    });
    const retry = () => {
      const notice = el('channel-load-error');
      assert(!notice.classList.contains('hidden'), 'retry must be visible');
      const button = notice.querySelector('button');
      assert(!button.matches(':disabled'));
      button.click();
    };
    const select = value => {
      const radio = d.querySelector(`[name=mode][value=${value}]`);
      assert(!radio.matches(':disabled'));
      radio.click();
    };
    const shows = value => {
      assert.equal(d.querySelector('[name=mode]:checked')?.value, value);
      assert.equal(el('mode-pill').textContent, { api_key: '通道 Express API',
        mixed: '通道 Key + Cookie 混合', web_proxy: '通道 Cookie 直连' }[value]);
      assert.equal(el('keys-box').classList.contains('hidden'), value === 'web_proxy');
      assert.equal(el('cookie-box').classList.contains('hidden'), value === 'api_key');
    };
    const note = message => {
      const details = el('keys-list').querySelector('details');
      if (!details.open) details.querySelector('summary').click();
      edit('key-note-0', message);
    };
    const keyButton = action => {
      const button = el('keys-box').querySelector(`button[onclick*="${action}"]`);
      assert(!button.matches(':disabled'));
      button.click();
    };
    const test = setup({ w, el, d, requests, tick, plan, retry, select, shows, note, keyButton });
    return async () => {
      d.querySelector('.tab[data-tab=channel]').click();
      await test();
      for (const [id, remaining] of queues) assert.equal(remaining.length, 0, id + ' not requested');
    };
  });
}

module.exports = async function channelReads(boot) {
  for (const status of [0, 200, 409]) {
    await page(boot, ({ plan, retry, select, shows, tick }) => {
      const stale = hold();
      plan('GET', runtime, stale.pending, json({ mode: 'api_key' }), json({ mode: 'mixed' }));
      plan('GET', keys, unavailable(), keyList('retry', 'r1'));
      plan('GET', cookies, cookieList(), unavailable(), cookieList());
      const expected = status === 200 ? 'web_proxy' : 'api_key';
      if (status) plan('POST', mode, json({ mode: expected }, status));
      return async () => {
        retry(); await tick(); shows('api_key');
        if (status) { select('web_proxy'); await tick(); shows(expected); }
        stale.release(json({ mode: 'mixed' })); await tick(); shows(expected);
        // Cookie loading failed independently. Its retry remains usable and
        // a read started after the receipt can adopt a real external change.
        retry(); await tick(); shows('mixed');
      };
    });
  }
  for (const scenario of ['200', '409', '503', 'malformed', 'precommit-third', 'external-third', 'failed-409-third']) {
    await page(boot, ({ plan, retry, select, shows, tick, requests, el }) => {
      const pendingPost = hold(), pendingGet = hold(), recheck = hold();
      const third = scenario.endsWith('third');
      plan('GET', runtime, json({ mode: 'api_key' }), pendingGet.pending, ...(third ? [recheck.pending] : []));
      plan('GET', keys, unavailable(), keyList('retry', 'r1'));
      plan('POST', mode, pendingPost.pending);
      return async () => {
        shows('api_key'); select('web_proxy'); retry(); await tick();
        const read = () => pendingGet.release(json({ mode: 'mixed' }));
        if (third) { read(); await tick(); shows('mixed'); }
        const status = scenario.includes('409') ? 409 : scenario === '503' ? 503 : 200;
        const value = status === 409 ? 'api_key' : 'web_proxy';
        pendingPost.release(json(scenario === 'malformed' ? {} : { mode: value }, status));
        await tick();
        if (third) {
          shows(value); // immediate fallback while the only post-ack sample is pending
          const final = scenario === 'external-third' ? 'mixed' : value;
          recheck.release(scenario === 'failed-409-third' ? unavailable() : json({ mode: final }));
          await tick(); shows(final);
          if (scenario === 'failed-409-third') assert.match(el('channel-load-error').textContent, /503/);
        } else {
          read(); await tick(); shows(scenario === '200' || scenario === '409' ? value : 'mixed');
        }
        assert.equal(requests.filter(r => r.path === runtime).length, third ? 3 : 2);
      };
    });
  }
  for (const [bad, legacy] of [[{}, false], [{ mode: 'bogus', use_web_proxy: false }, true],
    [{ use_web_proxy: 'false' }, false], [null, true]]) {
    await page(boot, ({ w, d, plan, retry, shows, tick, el }) => {
      const onlyGood = hold();
      plan('GET', runtime, onlyGood.pending, bad === null ? unavailable() : json(bad));
      plan('GET', keys, unavailable(), keyList('retry', 'r1'));
      return async () => {
        retry(); await tick();
        assert.equal(w.runtimeLoaded, false);
        assert.equal(d.querySelector('[name=mode]:checked'), null);
        onlyGood.release(json({ use_web_proxy: legacy })); await tick();
        shows(legacy ? 'web_proxy' : 'api_key');
        assert(!el('channel-load-error').classList.contains('hidden'), 'retain newest load error');
      };
    });
  }
  console.log('✓ Channel mode startup/retry order, 200/409 receipts, invalid replies, legacy fallback and later external reads');

  for (const scenario of ['reads', 'save', 'probe', 'conflicting-probe']) {
    await page(boot, ({ w, plan, retry, note, keyButton, tick, requests, el }) => {
      const stale = hold();
      plan('GET', keys, stale.pending, keyList('retry snapshot', 'r1'), keyList('external', 'r4'));
      plan('GET', runtime, unavailable(), json({ mode: 'mixed' }));
      plan('GET', cookies, cookieList(), unavailable(), cookieList());
      if (scenario === 'save')
        plan('POST', keys, body => json({ keys: body.keys, revision: 'r2' }));
      if (scenario.includes('probe')) plan('POST', keys + '/probe', json({
        results: [{ key: 'offline-A', ok: true, project_id: 'offline-project' }],
        keys: [key(scenario === 'probe' ? 'retry snapshot' : 'other editor', 'offline-project')],
        revision: 'r2'
      }));
      plan('POST', keys, body => json({ keys: body.keys, revision: 'r3' }));
      return async () => {
        retry(); await tick(); assert.equal(el('key-note-0').value, 'retry snapshot');
        if (scenario === 'save') {
          note('submitted'); keyButton('saveExpressKeys'); await tick();
          assert.equal(w.consoleForms.dirty(), false);
        }
        note('later unsaved edit');
        if (scenario.includes('probe')) { keyButton('probeAllKeys'); await tick(); }
        stale.release(keyList('stale startup', 'r0')); await tick();
        assert.equal(el('key-note-0').value, 'later unsaved edit'); assert(w.consoleForms.dirty());
        keyButton('saveExpressKeys'); await tick();
        const posts = requests.filter(r => r.path === keys && r.method === 'POST').map(r => r.body);
        assert.deepEqual(posts.map(b => [b.revision, b.keys[0].note]),
          scenario === 'save' ? [['r1', 'submitted'], ['r2', 'later unsaved edit']] :
            [[scenario === 'probe' ? 'r2' : 'r1', 'later unsaved edit']]);
        note('draft before explicit retry'); w.confirm = () => false;
        retry(); await tick(); assert.equal(el('key-note-0').value, 'draft before explicit retry');
        w.confirm = () => true; retry(); await tick();
        assert.equal(el('key-note-0').value, 'external'); assert.equal(w.consoleForms.dirty(), false);
      };
    });
  }
  for (const failed of [unavailable(), json({ keys: [], revision: 42 })]) {
    await page(boot, ({ plan, retry, note, keyButton, tick, el, requests }) => {
      const earlier = hold();
      plan('GET', keys, earlier.pending, failed);
      plan('GET', runtime, unavailable(), json({ mode: 'mixed' }));
      plan('GET', cookies, cookieList(), cookieList());
      plan('POST', keys, body => json({ keys: body.keys, revision: 'saved' }));
      return async () => {
        retry(); await tick(); assert.equal(el('key-note-0'), null);
        earlier.release(keyList('only usable list', 'valid-older')); await tick();
        assert.equal(el('key-note-0').value, 'only usable list');
        note('edit usable list'); keyButton('saveExpressKeys'); await tick();
        assert.equal(requests.find(r => r.path === keys && r.method === 'POST').body.revision, 'valid-older');
      };
    });
  }
  // Isolate the write fence from GET/GET ordering: a fresh individual list
  // read is outstanding, but no newer GET exists to protect the confirmed POST.
  for (const kind of ['save', 'probe', 'conflict', 'malformed']) {
    await page(boot, ({ w, plan, note, keyButton, tick, el, requests }) => {
      const read = hold(), valid = kind === 'save' || kind === 'probe';
      plan('GET', keys, keyList('initial', 'r1'), read.pending);
      if (kind === 'probe') plan('POST', keys + '/probe', json({
        results: [{ key: 'offline-A', ok: true, project_id: 'offline-project' }],
        keys: [key('initial', 'offline-project')], revision: 'r2'
      }));
      else plan('POST', keys, kind === 'save' ? keyList('submitted', 'r2') :
        kind === 'conflict' ? json({ keys: [], revision: 'not-a-receipt' }, 409) :
          json({ keys: [], revision: 42 }));
      plan('POST', keys, body => json({ keys: body.keys, revision: 'after-test' }));
      return async () => {
        const pending = w.loadExpressKeys();
        note('submitted'); keyButton(kind === 'probe' ? 'probeAllKeys' : 'saveExpressKeys');
        await tick(); assert.equal(el('key-note-0').value, 'submitted');
        if (!valid) {
          assert(w.consoleForms.dirty(), 'unconfirmed POST must keep submitted draft');
          w.consoleForms.discard('keys');
        } else note('new edit');
        read.release(keyList('separate read', 'read-revision')); await pending;
        assert.equal(el('key-note-0').value, valid ? 'new edit' : 'separate read');
        assert.equal(w.consoleForms.dirty(), valid);
        note('wire check'); keyButton('saveExpressKeys'); await tick();
        assert.equal(requests.filter(r => r.path === keys && r.method === 'POST').at(-1).body.revision,
          valid ? 'r2' : 'read-revision');
      };
    });
  }
  await page(boot, ({ w, plan, note, keyButton, tick, el, requests }) => {
    const save = hold();
    plan('GET', keys, keyList('initial', 'r1'), keyList('visible third revision', 'r3'));
    plan('POST', keys, save.pending, body => json({ keys: body.keys, revision: 'r4' }));
    return async () => {
      note('submitted'); keyButton('saveExpressKeys'); await w.loadExpressKeys();
      save.release(keyList('submitted', 'r2')); await tick();
      assert.equal(el('key-note-0').value, 'visible third revision');
      note('after reload'); keyButton('saveExpressKeys'); await tick();
      assert.equal(requests.filter(r => r.path === keys && r.method === 'POST').at(-1).body.revision, 'r3');
    };
  });
  console.log('✓ Credential startup/retry receipts preserve drafts and wire CAS; conflicts, confirmed reloads and independent lists stay intact');
};

if (require.main === module) module.exports(require('./verify_console_forms.cjs'))
  .catch(error => { console.error(error); process.exitCode = 1; });
