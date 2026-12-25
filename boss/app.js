// تطبيق المدير. على الواي فاي (/watch) بيحكي مع اللابتوب مباشرة، ومن برّا عن طريق وسيط رسائل، وكل شي مشفّر.
(function () {
  'use strict';
  const $ = id => document.getElementById(id);
  const esc = s => String(s == null ? '' : s).replace(/[&<>"']/g, c => ({'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;'}[c]));
  const LAN = location.pathname === '/watch';
  const HOSTS = ['wss://broker.emqx.io:8084/mqtt', 'wss://broker.hivemq.com:8884/mqtt'];
  const store = {get: k => { try { return localStorage.getItem(k) || ''; } catch (e) { return ''; } }, set: (k, v) => { try { v ? localStorage.setItem(k, v) : localStorage.removeItem(k); } catch (e) {} }};
  const te = new TextEncoder(), td = new TextDecoder(), hex = b => [...b].map(x => x.toString(16).padStart(2, '0')).join('');
  const sleep = ms => new Promise(r => setTimeout(r, ms));
  class Fail extends Error {}

  // ---------------------------------------------------------------- الوصلة المشفّرة
  const cid = hex(crypto.getRandomValues(new Uint8Array(8)));
  let keys = null, ws = null, opening = null, host = 0, buf = new Uint8Array(0), lastIn = 0, sn = '', cnt = 0, seq = 0, chain = Promise.resolve(), pinger = 0;
  const waiting = new Map();

  function readKey() {
    const m = /[#&]k=([A-Za-z0-9_-]{43})/.exec(location.hash);
    if (m) store.set('boss_k', m[1]);
    return m ? m[1] : store.get('boss_k');
  }
  async function makeKeys(k) {
    const raw = Uint8Array.from(atob(k.replace(/-/g, '+').replace(/_/g, '/') + '='), c => c.charCodeAt(0));
    const h = await crypto.subtle.importKey('raw', raw, {name: 'HMAC', hash: 'SHA-256'}, false, ['sign']);
    const d = async x => new Uint8Array(await crypto.subtle.sign('HMAC', h, te.encode(x)));
    const aes = async (x, u) => crypto.subtle.importKey('raw', await d(x), 'AES-GCM', false, [u]);
    return {topic: 'aplus/' + hex(await d('topic')).slice(0, 32), ask: await aes('ask', 'encrypt'), ans: await aes('answer', 'decrypt')};
  }
  const cat = (...a) => { const o = new Uint8Array(a.reduce((n, x) => n + x.length, 0)); let p = 0; for (const x of a) { o.set(x, p); p += x.length; } return o; };
  const str = s => { const b = te.encode(s); return cat(new Uint8Array([b.length >> 8, b.length & 255]), b); };
  function pack(head, body) {
    const l = []; let n = body.length;
    do { let d = n & 127; n >>= 7; if (n) d |= 128; l.push(d); } while (n);
    return cat(new Uint8Array([head]), new Uint8Array(l), body);
  }
  function drop(sock) {
    if (sock && sock !== ws) { try { sock.close(); } catch (e) {} return; }
    clearInterval(pinger); const w = ws; ws = null; sn = ''; buf = new Uint8Array(0);
    if (w) { w.onmessage = w.onclose = w.onerror = null; try { w.close(); } catch (e) {} }
    for (const [, f] of waiting) f.no(new Fail('net')); waiting.clear();
  }
  function dial(url) {
    return new Promise((yes, no) => {
      const w = new WebSocket(url, 'mqtt'); w.binaryType = 'arraybuffer'; ws = w; buf = new Uint8Array(0);
      const bad = () => { clearTimeout(t); if (ws === w) drop(); no(new Fail('net')); }, t = setTimeout(bad, 9000);
      w.onerror = w.onclose = bad;
      w.onopen = () => w.send(pack(0x10, cat(str('MQTT'), new Uint8Array([4, 2, 0, 60]), str('ab' + hex(crypto.getRandomValues(new Uint8Array(9)))))));
      w.onmessage = e => {
        lastIn = Date.now(); buf = cat(buf, new Uint8Array(e.data));
        for (;;) {
          let n = 0, sh = 0, p = 1, done = false;
          while (p < buf.length && p < 5) { const d = buf[p++]; n += (d & 127) * 2 ** sh; sh += 7; if (!(d & 128)) { done = true; break; } }
          if (!done || buf.length < p + n) return;
          const type = buf[0] >> 4, b = buf.slice(p, p + n); buf = buf.slice(p + n);
          if (type === 2) { if (b[1]) return bad(); w.send(pack(0x82, cat(new Uint8Array([0, 1]), str(keys.topic + '/r/' + cid), new Uint8Array([0])))); }
          else if (type === 9) { if (b[2] > 2) return bad(); clearTimeout(t); pinger = setInterval(() => { if (w.readyState === 1) w.send(new Uint8Array([0xc0, 0])); }, 25000); yes(); }
          else if (type === 3) got(b.slice(2 + b[0] * 256 + b[1]));
        }
      };
    });
  }
  async function got(m) {
    for (const [i, f] of [...waiting]) {        // الجواب مربوط برقم سؤاله، فما بيزبط ينحط محل جواب تاني
      let p; try { p = new Uint8Array(await crypto.subtle.decrypt({name: 'AES-GCM', iv: m.slice(0, 12), additionalData: te.encode(cid + ':' + i)}, keys.ans, m.slice(12))); } catch (e) { continue; }
      let d = p.slice(1);
      try { if (p[0] === 122) d = new Uint8Array(await new Response(new Blob([d]).stream().pipeThrough(new DecompressionStream('deflate'))).arrayBuffer()); f.yes(JSON.parse(td.decode(d))); } catch (e) { f.no(new Fail('net')); }
      waiting.delete(i); return;
    }
  }
  function open() {
    if (ws && ws.readyState === 1 && Date.now() - lastIn < 60000 && !opening) return Promise.resolve();
    if (!opening) opening = (async () => {
      drop();
      for (let k = 0; k < HOSTS.length; k++) { try { await dial(HOSTS[host]); return; } catch (e) { host = (host + 1) % HOSTS.length; } }
      throw new Fail('net');
    })().finally(() => { opening = null; });
    return opening;
  }
  function ask(a, b, ms) {
    const i = ++seq, res = new Promise((yes, no) => {
      const t = setTimeout(() => { waiting.delete(i); no(new Fail('late')); }, ms);
      waiting.set(i, {yes: v => { clearTimeout(t); yes(v); }, no: e => { clearTimeout(t); no(e); }});
    });
    const go = async () => {                    // بالدور، لحتى يوصلوا بنفس ترتيب أرقامهم
      const iv = crypto.getRandomValues(new Uint8Array(12)), q = {c: cid, i: i, a: a, b: b, s: sn, n: ++cnt, t: a === 'hi' || a === 'login' ? '' : store.get('boss_t'), z: typeof DecompressionStream === 'function' ? 1 : 0};
      const c = new Uint8Array(await crypto.subtle.encrypt({name: 'AES-GCM', iv: iv, additionalData: te.encode('ask')}, keys.ask, te.encode(JSON.stringify(q))));
      if (!ws || ws.readyState !== 1) throw new Fail('net');
      ws.send(pack(0x30, cat(str(keys.topic + '/q'), iv, c)));
    };
    chain = chain.then(go).catch(e => { const f = waiting.get(i); if (f) { waiting.delete(i); f.no(e); } });
    return res;
  }
  let greeting = null;
  async function hello() {
    if (sn) return;
    if (!greeting) greeting = (async () => {
      for (let k = 0; k < HOSTS.length; k++) {
        await open();
        try { const r = await ask('hi', {}, 8000); cnt = 0; sn = r.s; return; } catch (e) { drop(); host = (host + 1) % HOSTS.length; }
      }
      throw new Fail('shop');
    })().finally(() => { greeting = null; });
    return greeting;
  }
  async function call(a, b) {
    let r;
    if (LAN) {
      try { const x = await fetch('/watch/api/' + a, {method: 'POST', cache: 'no-store', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(b || {})}); if (!x.ok) throw 0; r = await x.json(); } catch (e) { throw new Fail('shop'); }
    } else if (a === 'out') { r = {ok: true}; }
    else for (let k = 0; k < 2; k++) {
      await open(); await hello();
      r = await ask(a, b || {}, a === 'ac' || a === 'acset' || a === 'charge' || a === 'find' ? 25000 : 15000).catch(e => { if (e.message === 'late') drop(); throw e; });
      if (!r.again) break;
      sn = '';
    }
    if (r.login) { showLogin(r.msg || ''); throw new Fail('login'); }
    return r;
  }

  // ---------------------------------------------------------------- الشاشة
  const line = (a, b, c) => '<div class="ln"><span>' + esc(a) + '</span><b' + (c ? ' class="' + c + '"' : '') + '>' + esc(b) + '</b></div>';
  const num = (l, v) => '<div class="num"><small>' + esc(l) + '</small><b>' + esc(v) + '</b></div>';
  const none = t => '<p class="none">' + esc(t) + '</p>';
  let tab = 'now', timer = 0, toastT = 0;
  function toast(t, bad) { if (!t) return; $('toast').textContent = t; $('toast').className = bad ? 'on bad' : 'on'; clearTimeout(toastT); toastT = setTimeout(() => { $('toast').className = ''; }, 3500); }
  function state(ok, t) { $('dot').className = ok ? 'ok' : 'bad'; $('at').textContent = t; }
  const why = e => e.message === 'shop' ? 'لابتوب المحل ما عم يرد: يا طافي يا مقطوع عنه النت' : e.message === 'late' ? 'ما وصل جواب من المحل' : 'ما في نت عندك، عم جرّب من جديد';

  const V = {
    async now() {
      const d = await call('now'), was = new Set([...document.querySelectorAll('#open details[open]')].map(x => x.dataset.id));
      state(true, 'آخر تحديث ' + d.at);
      $('n1').innerHTML = num('قاعدين هلّق', d.people + ' شخص') + num('حسابهم لهلّق', d.open_sum) + num('مبيعات اليوم', d.sales);
      d.open.sort((a, b) => (b.bill ? 1 : 0) - (a.bill ? 1 : 0));
      $('open').innerHTML = d.open.map(s => '<details class="card" data-id="' + esc(s.id) + '"' + (was.has(String(s.id)) ? ' open' : '') + '><summary><span class="nm"><b>' + esc(s.name) + '</b><small>' + esc(s.dur) + ' (من ' + esc(s.from) + ')' + (s.sec ? '، ' + esc(s.sec) : '') + (s.people > 1 ? '، ' + esc(s.people) + ' أشخاص' : '') + '</small></span>'
        + (s.bill ? '<span class="tag gold">بده يحاسب</span>' : s.paused ? '<span class="tag">واقف</span>' : '') + '<span class="tt">' + esc(s.total) + '</span></summary>'
        + line('الوقت', s.sub && s.time.startsWith('0 ') ? 'من الاشتراك' : s.time) + s.guests.map(g => line('معه: ' + (g.name || 'شخص'), g.dur + (g.paused ? ' (واقف)' : ''))).join('')
        + s.items.map(i => line(i.n + (i.q > 1 ? ' ×' + i.q : ''), i.t)).join('') + (s.debt ? line('دين من قبل (مو محسوب فوق)', s.debt, 'bad') : '') + '</details>').join('') || none('ما في حدا قاعد هلّق.');
    },
    async bills() {
      const d = await call('bills'), n = await call('now');
      state(true, 'آخر تحديث ' + n.at);
      $('n2').innerHTML = num('المبيعات (' + n.bills + ' فاتورة)', n.sales) + num('الكاش الداخل', n.cash) + num('المصاريف', n.exp) + num('الصافي', n.net);
      const top = Math.max(1, ...d.week.map(w => w.v));
      $('week').innerHTML = d.week.map(w => '<div class="bar"><span>' + esc(w.d) + '</span><i><u style="width:' + Math.max(0, Math.round(w.v / top * 100)) + '%"></u></i><b>' + esc(w.t) + '</b></div>').join('');
      $('ds').textContent = d.debts.length ? d.debt_sum : '';
      $('debts').innerHTML = d.debts.map(x => line(x.name, x.due)).join('') || none('ما في ديون.');
      $('bills').innerHTML = d.bills.map(b => '<div class="ln"><span><b>' + esc(b.name) + '</b><small>' + esc(b.at) + (b.dur ? '، ' + esc(b.dur) : '') + '</small><small>' + esc(b.items) + '</small></span><span class="end"><b>' + esc(b.total) + '</b><small>' + esc(b.pay) + '</small>' + (b.due ? '<small class="bad">عليه ' + esc(b.due) + '</small>' : '') + '</span></div>').join('') || none('لسا ما في فواتير اليوم.');
      if ($('logBox').open) await V.log();
    },
    async log() {
      const d = await call('log');
      $('shifts').innerHTML = d.shifts.map(s => line('مستلم: ' + s.name + ' (من ' + s.from + (s.day ? ' ' + s.day : '') + ')', 'بالصندوق ' + s.box)).join('') || none('ما في حدا مستلم شيفت.');
      $('low').innerHTML = d.low.length ? '<b>ناقص بالمستودع:</b> ' + d.low.map(esc).join('، ') : 'المستودع ما فيه شي ناقص.';
      $('log').innerHTML = d.log.map(e => '<div class="ln"><span><b>' + esc(e.k) + '</b> ' + esc(e.t) + '<small>' + esc(e.at) + (e.by ? '، ' + esc(e.by) : '') + '</small></span><b>' + esc(e.m) + '</b></div>').join('') || none('ما صار شي بآخر 24 ساعة.');
    },
    async power() {
      const d = await call('power'), amp = w => (w / 220).toFixed(1) + ' أمبير';
      state(true, 'واصل بالمحل');
      if (!d.on) $('bat').innerHTML = none('الانفرتر مو مربوط بالبرنامج.');
      else if (d.soc === undefined) $('bat').innerHTML = none(d.err ? 'الانفرتر: ' + d.err : 'عم نقرا البطارية…');
      else $('bat').innerHTML = '<div class="soc ' + (d.soc <= d.low ? 'low' : d.soc <= d.low + 20 ? 'mid' : '') + '"><u style="width:' + Math.max(3, Math.min(100, +d.soc || 0)) + '%"></u><b>' + esc(d.soc) + '%</b></div><h3>' + esc(d.text) + '</h3><p class="mut">' + esc(d.stale ? 'القراءة من الساعة ' + d.at + '، الانفرتر ما عم يبعت هلّق' : d.eta) + '</p>'
        + line('الكهربا', d.grid ? 'موجودة' : 'مقطوعة', d.grid ? 'good' : 'bad') + line('الحمل', amp(d.load)) + (d.pv_w > 30 ? line('الألواح', amp(d.pv_w)) : '');
      if (Date.now() - V.chg < 120000) return; V.chg = Date.now();
      const c = await call('charge'); $('chg').hidden = !c.on;
      if (c.on) $('chg').innerHTML = c.err ? line('الشحن من الكهربا', c.err) : line('الشحن من الكهربا', c.grid ? 'شغّال' : 'طافي', c.grid ? 'good' : '') + line('مصدر الشحن', c.src_t) + (c.grid ? line('قوة الشحن', c.amp + ' أمبير') : '');
    },
    async ac() { const d = await call('ac'); state(true, 'واصل بالمحل'); if (!document.querySelector('.ac.busy')) $('acs').innerHTML = d.on ? d.acs.map(acCard).join('') : none('ما في مكيفات مربوطة.'); },
    async music() { if (!volHeld) paint(await call('music')); }
  };
  V.chg = 0;

  // ---- المكيفات
  const MODES = [[1, 'بارد'], [4, 'سخن'], [3, 'مروحة'], [2, 'تجفيف'], [0, 'أوتو']], FANS = [[0, 'أوتو'], [1, '1'], [2, '2'], [3, '3'], [4, '4'], [5, '5']];
  const ab = (i, o, on, l, c) => '<button type="button" class="' + (c || 'chip') + (on ? ' on' : '') + '" data-o="' + esc(JSON.stringify(Object.assign({i: i}, o))) + '">' + l + '</button>';
  function acCard(a) {
    const h = '<div class="card ac" data-ac="' + esc(a.i) + '"><div class="ach"><b>' + esc(a.name) + '</b>';
    if (!a.ok) return h + '<span class="tag bad">ما رد</span></div><p class="mut">' + esc(a.err) + '</p></div>';
    const set = (k, l, cur) => l.map(m => ab(a.i, {act: 'set', k: k, v: m[0]}, cur === m[0], m[1])).join('');
    return h + '<span class="tag ' + (a.on ? 'good' : '') + '">' + (a.on ? 'شغّال' : 'طافي') + '</span></div>'
      + '<div class="temp">' + ab(a.i, {act: 'down'}, 0, '−', 'rnd') + '<span><b>' + esc(a.set) + '°</b>' + (a.room != null ? '<small>الغرفة ' + esc(a.room) + '°</small>' : '') + '</span>' + ab(a.i, {act: 'up'}, 0, '+', 'rnd') + ab(a.i, {act: a.on ? 'off' : 'on'}, 0, a.on ? 'طفّي' : 'شغّل', a.on ? 'btn off' : 'btn') + '</div>'
      + '<small class="lb">الوضع</small><div class="chips">' + set('Mod', MODES, a.mode) + '</div><small class="lb">المروحة</small><div class="chips">' + set('WdSpd', FANS, a.fan) + '</div></div>';
  }
  $('acs').addEventListener('click', async e => {
    const b = e.target.closest('button'); if (!b) return; const c = b.closest('.ac'); if (c.classList.contains('busy')) return; c.classList.add('busy');
    try { const r = await call('acset', JSON.parse(b.dataset.o)); if (r.name === undefined) throw new Fail('late'); c.outerHTML = acCard(r); if (!r.ok) toast(r.err, true); }
    catch (x) { c.classList.remove('busy'); if (x.message !== 'login') toast(why(x), true); }
  });

  // ---- الأغاني
  let volHeld = false, paused = false;
  function paint(d) {
    state(true, 'واصل بالمحل'); paused = d.paused;
    $('song').textContent = d.cast ? 'بث صوت اللابتوب' : d.cur ? d.cur.t : 'ما في شي شغّال';
    $('songBy').textContent = d.err || (!d.ph ? d.off || 'موبايل الأمبليفاير مو موصول' : d.cur && d.cur.by ? 'طلب ' + d.cur.by : '');
    $('pp').innerHTML = '<svg><use href="#i-' + (d.paused || !d.cur ? 'play' : 'pause') + '"/></svg>'; $('pp').setAttribute('aria-label', d.paused || !d.cur ? 'شغّل' : 'وقّف');
    $('pp').dataset.a = d.paused || !d.cur ? 'play' : 'pause';
    $('vol').value = d.vol; $('volN').textContent = d.vol + '%';
    $('reqs').innerHTML = d.reqs.length ? '<h2>طلبات الزباين</h2>' + d.reqs.map(r => '<div class="card"><b>' + esc(r.text || 'رابط يوتيوب') + '</b><small>' + esc(r.name) + '</small><div class="chips">'
      + (r.yt ? mb({a: 'ok', rid: r.id, k: 'yt', id: r.yt}, 'موافق', 'chip on') : r.m.map(m => mb({a: 'ok', rid: r.id, k: 'file', id: m.id}, 'موافق: ' + m.t, 'chip on')).join('')) + mb({a: 'no', rid: r.id}, 'ارفض', 'chip') + '</div></div>').join('') : '';
    $('queue').innerHTML = d.queue.map((t, i) => '<div class="ln"><span>' + esc(t.t) + (t.by ? '<small>' + esc(t.by) + '</small>' : '') + '</span>' + mb({a: 'drop', i: i, id: t.id}, 'شيلها', 'chip') + '</div>').join('') + (d.more ? none('وكمان ' + d.more) : '') || none('الدور فاضي.');
  }
  const mb = (o, l, c) => '<button type="button" class="' + c + '" data-m="' + esc(JSON.stringify(o)) + '">' + esc(l) + '</button>';
  async function cmd(o) {
    try { const r = await call('cmd', o); toast(r.msg, !r.ok); await V.music(); } catch (e) { if (e.message !== 'login') toast(why(e), true); }
  }
  $('t-music').addEventListener('click', async e => {
    const b = e.target.closest('button'); if (!b || b.disabled) return;
    const o = b.dataset.m ? JSON.parse(b.dataset.m) : b.dataset.a ? {a: b.dataset.a} : null; if (!o) return;
    b.disabled = true; await cmd(o); b.disabled = false;
  });
  $('vol').addEventListener('input', () => { volHeld = true; $('volN').textContent = $('vol').value + '%'; });
  $('vol').addEventListener('change', async () => { const v = +$('vol').value; volHeld = false; await cmd({a: 'vol', v: v}); });
  $('find').addEventListener('submit', async e => {
    e.preventDefault(); const q = $('q').value.trim(); if (!q) return; $('q').blur(); $('found').innerHTML = none('عم دوّر…');
    const row = (k, x) => '<div class="ln"><span>' + esc(x.t) + (x.ch ? '<small>' + esc(x.ch) + '</small>' : '') + '</span><span class="two">' + mb({a: 'now', k: k, id: x.id}, 'شغّل', 'chip on') + mb({a: 'add', k: k, id: x.id}, 'عالدور', 'chip') + '</span></div>';
    try {
      const yt = /youtu\.?be/.test(q);
      if (yt) { $('found').innerHTML = row('yt', {id: q, t: 'رابط يوتيوب'}); return; }
      const d = await call('find', {q: q}); $('found').innerHTML = d.files.map(x => row('file', x)).join('') + d.yt.map(x => row('yt', x)).join('') || none(d.msg || 'ما لقيت شي.' + (d.nokey ? ' فيك تلزق رابط يوتيوب.' : ''));
    } catch (x) { $('found').innerHTML = ''; if (x.message !== 'login') toast(why(x), true); }
  });

  // ---------------------------------------------------------------- الدخول والتنقّل
  function screen(n) { for (const x of ['boot', 'link', 'login', 'main']) $(x).hidden = x !== n; $('nav').hidden = $('out').hidden = n !== 'main'; }
  function showLogin(m) { clearTimeout(timer); store.set('boss_t', ''); screen('login'); $('lerr').textContent = m; state(true, ''); }
  let round = 0;
  async function load() {
    const my = ++round; clearTimeout(timer); if (document.hidden || $('main').hidden) return;
    let ok = false;
    try { await V[tab](); ok = true; } catch (e) { if (e.message === 'login') return; if (my === round) { state(false, 'مو واصل'); toast(e instanceof Fail ? why(e) : 'صار غلط بالعرض', true); } }
    if (my === round) timer = setTimeout(load, ok ? {music: 6000, now: 15000}[tab] || 30000 : 8000);
  }
  $('nav').addEventListener('click', e => {
    const b = e.target.closest('button'); if (!b) return; tab = b.dataset.t;
    for (const x of $('nav').children) x.setAttribute('aria-current', x === b ? 'page' : 'false');
    for (const t of ['now', 'bills', 'power', 'ac', 'music']) $('t-' + t).hidden = t !== tab;
    scrollTo(0, 0); load();
  });
  $('logBox').addEventListener('toggle', () => { if ($('logBox').open) V.log().catch(() => {}); });
  $('lform').addEventListener('submit', async e => {
    e.preventDefault(); const b = $('lgo'); b.disabled = true; $('lerr').textContent = '';
    try {
      const r = await call('login', {pw: $('pw').value});
      if (!r.ok) $('lerr').textContent = r.msg; else { if (r.t) store.set('boss_t', r.t); $('pw').value = ''; screen('main'); load(); }
    } catch (x) { if (x.message !== 'login') $('lerr').textContent = why(x); }
    b.disabled = false;
  });
  $('out').addEventListener('click', async () => { try { await call('out'); } catch (e) {} showLogin(''); });
  document.addEventListener('visibilitychange', () => { if (!document.hidden) load(); });
  addEventListener('hashchange', () => location.reload());

  (async () => {
    if (!LAN) {
      const k = readKey();
      if (!k || !crypto.subtle) return screen('link');
      keys = await makeKeys(k);
      if (!store.get('boss_t')) return showLogin('');
    }
    screen('main'); load();
  })();
})();
