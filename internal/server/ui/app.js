/* raftlab dashboard: hash-routed pages over a live SSE frame stream. */
(() => {
  'use strict';

  const $ = (sel, root = document) => root.querySelector(sel);
  const $$ = (sel, root = document) => Array.from(root.querySelectorAll(sel));
  const ESC = { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' };
  const esc = (s) => String(s == null ? '' : s).replace(/[&<>"']/g, (c) => ESC[c]);
  const reduced = window.matchMedia('(prefers-reduced-motion: reduce)').matches;
  const SVGNS = 'http://www.w3.org/2000/svg';
  const name = (id) => (id == null || id < 0 ? '-' : 'S' + (id + 1));
  const secs = (ms) => (ms / 1000).toFixed(3) + ' s';
  const SPEEDS = [0.02, 0.05, 0.1, 0.25, 0.5, 1];
  const TERM_COLORS = ['#ff3fae', '#a274ff', '#ff86d4', '#7d6bff', '#e04dff', '#ff9a6b', '#c86bff', '#ff5c8a'];
  const termColor = (t) => TERM_COLORS[(Number(t) - 1 + TERM_COLORS.length * 4) % TERM_COLORS.length];
  const SIDE_COLORS = ['', '#ff5a74', '#ffb37a', '#4fe3b4'];

  /* ---------- token and theme ---------- */
  const qs = new URLSearchParams(location.search);
  let token = qs.get('token') || sessionStorage.getItem('raftlab.token') || '';
  if (qs.get('token')) sessionStorage.setItem('raftlab.token', token);

  const root = document.documentElement;
  root.dataset.theme = localStorage.getItem('raftlab.theme') ||
    (window.matchMedia('(prefers-color-scheme: light)').matches ? 'light' : 'dark');
  $('#themeBtn').addEventListener('click', () => {
    root.dataset.theme = root.dataset.theme === 'dark' ? 'light' : 'dark';
    localStorage.setItem('raftlab.theme', root.dataset.theme);
  });

  async function api(path, body) {
    const opts = { headers: { 'X-Raftlab-Token': token } };
    if (body !== undefined) {
      opts.method = 'POST';
      opts.headers['Content-Type'] = 'application/json';
      opts.body = JSON.stringify(body);
    }
    const res = await fetch(path, opts);
    if (res.status === 401) {
      showGate();
      throw new Error('unauthorized');
    }
    const data = await res.json();
    if (!res.ok) throw new Error(data.error || res.statusText);
    return data;
  }

  let toastTimer = 0;
  function toast(msg, err) {
    const t = $('#toast');
    t.textContent = msg;
    t.classList.toggle('err', !!err);
    t.classList.add('show');
    clearTimeout(toastTimer);
    toastTimer = setTimeout(() => t.classList.remove('show'), 2600);
  }

  async function control(body, okMsg) {
    try {
      await api('/api/control', body);
      if (okMsg) toast(okMsg);
    } catch (e) {
      if (e.message !== 'unauthorized') toast(e.message, true);
    }
  }

  /* ---------- state ---------- */
  let S = null; // full state from /api/state
  let F = null; // latest frame
  let recvAt = 0;

  /* ---------- routing ---------- */
  const PAGES = {
    overview: ['Overview', 'Live state of the simulated cluster'],
    cluster: ['Cluster', 'Servers in a ring; crash, restart and partition them'],
    log: ['Log table', 'Every server\'s log, entry by entry, coloured by term'],
    scenarios: ['Scenarios', 'Built-in stories: elections, crashes, partitions'],
    history: ['Event history', 'Every event of the run; replay any step'],
    about: ['About', 'Raft in plain words, and how raftlab simulates it'],
  };
  let page = 'overview';
  function route() {
    const p = (location.hash.replace(/^#\/?/, '') || 'overview').split('?')[0];
    page = PAGES[p] ? p : 'overview';
    $$('.page').forEach((el) => el.classList.toggle('active', el.dataset.page === page));
    $$('.nav a').forEach((el) => el.classList.toggle('active', el.dataset.page === page));
    $('#pageTitle').textContent = PAGES[page][0];
    $('#pageSub').textContent = PAGES[page][1];
    renderPage(true);
  }
  window.addEventListener('hashchange', route);

  /* ---------- the ring (signature visual) ---------- */
  const RINGS = {
    ovRing: { cx: 260, cy: 222, R: 158, r: 30 },
    clRing: { cx: 320, cy: 282, R: 206, r: 37, interactive: true },
    rpRing: { cx: 260, cy: 222, R: 158, r: 30 },
  };

  function el(tag, attrs, parent) {
    const e = document.createElementNS(SVGNS, tag);
    for (const k in attrs) e.setAttribute(k, attrs[k]);
    if (parent) parent.appendChild(e);
    return e;
  }

  function pos(geo, n, i) {
    const a = -Math.PI / 2 + (i * 2 * Math.PI) / n;
    return [geo.cx + geo.R * Math.cos(a), geo.cy + geo.R * Math.sin(a)];
  }

  function buildRing(svg, n) {
    const geo = RINGS[svg.id];
    svg.innerHTML = '';
    svg.classList.toggle('interactive', !!geo.interactive);
    const defs = el('defs', {}, svg);
    const nf = el('radialGradient', { id: svg.id + 'nf', cx: '35%', cy: '30%', r: '75%' }, defs);
    el('stop', { offset: '0', style: 'stop-color:var(--node-2)' }, nf);
    el('stop', { offset: '1', style: 'stop-color:var(--node)' }, nf);
    const gg = el('radialGradient', { id: svg.id + 'gg' }, defs);
    el('stop', { offset: '0', 'stop-color': 'rgba(255,201,74,.38)' }, gg);
    el('stop', { offset: '1', 'stop-color': 'rgba(255,201,74,0)' }, gg);

    const orbitG = el('g', { class: 'orbit-spin' }, svg);
    el('circle', { class: 'orbit', cx: geo.cx, cy: geo.cy, r: geo.R + geo.r + 18 }, orbitG);
    el('circle', { class: 'orbit', cx: geo.cx, cy: geo.cy, r: geo.R, opacity: '.6' }, svg);

    const links = el('g', {}, svg);
    const refs = { n, links: [], nodes: [], geo };
    for (let i = 0; i < n; i++) {
      for (let j = i + 1; j < n; j++) {
        const [x1, y1] = pos(geo, n, i);
        const [x2, y2] = pos(geo, n, j);
        const line = el('line', { class: 'link', x1, y1, x2, y2 }, links);
        const mx = (x1 + x2) / 2, my = (y1 + y2) / 2;
        const x = el('path', { class: 'cut-x', d: `M${mx - 5} ${my - 5}L${mx + 5} ${my + 5}M${mx + 5} ${my - 5}L${mx - 5} ${my + 5}`, display: 'none' }, links);
        refs.links.push({ i, j, line, x });
      }
    }

    el('circle', { class: 'center-disc', cx: geo.cx, cy: geo.cy, r: geo.R * 0.5 }, svg);
    const c = el('g', {}, svg);
    refs.lbl = el('text', { class: 'center-lbl', x: geo.cx, y: geo.cy - 38 }, c);
    refs.lbl.textContent = 'term';
    refs.term = el('text', { class: 'center-term', x: geo.cx, y: geo.cy + 12 }, c);
    refs.lead = el('text', { class: 'center-lead', x: geo.cx, y: geo.cy + 36 }, c);
    refs.sub = el('text', { class: 'center-sub', x: geo.cx, y: geo.cy + 56 }, c);

    refs.flights = el('g', {}, svg);

    for (let i = 0; i < n; i++) {
      const [x, y] = pos(geo, n, i);
      const g = el('g', { class: 'node', transform: `translate(${x.toFixed(1)} ${y.toFixed(1)})`, 'data-id': i }, svg);
      el('circle', { class: 'glow', r: geo.r * 2.2, fill: `url(#${svg.id}gg)` }, g);
      const side = el('circle', { class: 'side-ring', r: geo.r + 8, display: 'none' }, g);
      el('circle', { class: 'halo', r: geo.r }, g);
      el('circle', { class: 'node-body', r: geo.r, fill: `url(#${svg.id}nf)` }, g);
      const nm = el('text', { class: 'node-name', y: -1 }, g);
      nm.textContent = name(i);
      const tm = el('text', { class: 'node-term', y: 15 }, g);
      const role = el('text', { class: 'node-role', y: geo.r + 17 }, g);
      const meta = el('text', { class: 'node-meta', y: geo.r + 31 }, g);
      const xm = el('path', { class: 'xmark', d: `M${geo.r * .45} ${-geo.r * 1.05}l12 12m0 -12l-12 12`, display: 'none' }, g);
      const vg = el('g', { display: 'none', transform: `translate(${geo.r * .78} ${-geo.r * .78})` }, g);
      el('circle', { class: 'votes-bg', r: 11 }, vg);
      const vt = el('text', { class: 'votes', y: 3.5 }, vg);
      const burst = el('circle', { class: 'spark-burst', r: geo.r + 4 }, g);
      const crown = el('g', { class: 'crown', display: 'none' }, g);
      const cw = geo.r * 1.05;
      el('use', { href: '#i-crown', x: -cw / 2, y: -geo.r - cw * .78, width: cw, height: cw * .66 }, crown);
      refs.nodes.push({ g, side, tm, role, meta, xm, vg, vt, crown, burst });
      if (geo.interactive) {
        g.addEventListener('click', () => {
          if (!F) return;
          const nd = F.snapshot.nodes[i];
          control({ action: nd.alive ? 'kill' : 'revive', node: i + 1 }, `${name(i)} ${nd.alive ? 'crashed' : 'restarted'}`);
        });
      }
    }
    svg._ring = refs;
    svg._leader = undefined;
    return refs;
  }

  function updateRing(svg, snap) {
    if (!snap || !snap.nodes) return;
    const n = snap.nodes.length;
    const refs = svg._ring && svg._ring.n === n ? svg._ring : buildRing(svg, n);
    for (const l of refs.links) {
      const cut = snap.partitioned && snap.nodes[l.i].side !== snap.nodes[l.j].side;
      l.line.setAttribute('class', cut ? 'link cut' : 'link');
      l.x.setAttribute('display', cut ? '' : 'none');
    }
    refs.term.textContent = snap.term;
    const ld = snap.leader;
    refs.lead.textContent = ld >= 0 ? `${name(ld)} leads` : 'no leader';
    refs.lead.setAttribute('class', ld >= 0 ? 'center-lead' : 'center-lead none');
    refs.sub.textContent = `commit ${snap.commit} · ${snap.flights.length} in flight`;
    const changed = svg._leader !== undefined && svg._leader !== ld;
    snap.nodes.forEach((nd, i) => {
      const r = refs.nodes[i];
      const role = nd.alive ? nd.role : 'down';
      r.g.setAttribute('class', 'node ' + role);
      r.tm.textContent = 't' + nd.term;
      r.role.textContent = role;
      r.meta.textContent = `log ${nd.last_index} · c ${nd.commit}`;
      r.xm.setAttribute('display', nd.alive ? 'none' : '');
      const cand = nd.alive && role === 'candidate';
      r.vg.setAttribute('display', cand ? '' : 'none');
      if (cand) r.vt.textContent = nd.votes;
      if (snap.partitioned) {
        r.side.setAttribute('display', '');
        r.side.setAttribute('stroke', SIDE_COLORS[(nd.side % 3) + 1] || '#ff5a74');
      } else {
        r.side.setAttribute('display', 'none');
      }
      const isLead = i === ld;
      r.crown.setAttribute('display', isLead ? '' : 'none');
      if (isLead && changed && !reduced) {
        r.crown.classList.remove('drop');
        r.burst.classList.remove('go');
        void r.crown.getBoundingClientRect();
        r.crown.classList.add('drop');
        r.burst.classList.add('go');
      }
    });
    svg._leader = ld;
  }

  function msgClass(m) {
    if (m === 'heartbeat' || m === 'append' || m === 'vote-req') return m;
    return 'reply';
  }

  function bez(p0, c, p1, t) {
    const u = 1 - t;
    return [u * u * p0[0] + 2 * u * t * c[0] + t * t * p1[0], u * u * p0[1] + 2 * u * t * c[1] + t * t * p1[1]];
  }

  function drawFlights(svg, snap, t) {
    const refs = svg._ring;
    if (!refs || !snap) return;
    const geo = refs.geo;
    const n = snap.nodes.length;
    let html = '';
    for (const f of snap.flights) {
      const span = Math.max(1, f.due - f.sent);
      const p = (t - f.sent) / span;
      if (p < 0 || p > 1) continue;
      const a = pos(geo, n, f.from), b = pos(geo, n, f.to);
      const dx = b[0] - a[0], dy = b[1] - a[1];
      const len = Math.hypot(dx, dy) || 1;
      const ux = dx / len, uy = dy / len;
      const p0 = [a[0] + ux * geo.r, a[1] + uy * geo.r];
      const p1 = [b[0] - ux * geo.r, b[1] - uy * geo.r];
      const bend = 16;
      const ctl = [(p0[0] + p1[0]) / 2 - uy * bend, (p0[1] + p1[1]) / 2 + ux * bend];
      const cls = msgClass(f.msg);
      let d = '';
      for (let k = 0; k <= 6; k++) {
        const q = Math.max(0, p - 0.22 + (0.22 * k) / 6);
        const [x, y] = bez(p0, ctl, p1, q);
        d += (k ? 'L' : 'M') + x.toFixed(1) + ' ' + y.toFixed(1);
      }
      const [x, y] = bez(p0, ctl, p1, p);
      const rad = cls === 'append' ? (f.entries > 1 ? 6.5 : 5.5) : cls === 'heartbeat' ? 4 : cls === 'vote-req' ? 5 : 3;
      html += `<path class="trail ${cls}" d="${d}"/><circle class="msg ${cls}" cx="${x.toFixed(1)}" cy="${y.toFixed(1)}" r="${rad}"/>`;
    }
    refs.flights.innerHTML = html;
  }

  function simNow() {
    if (!F) return 0;
    if (F.paused || F.limited || reduced) return F.clock;
    return F.clock + Math.min(performance.now() - recvAt, 360) * F.speed;
  }

  function animate() {
    if (F) {
      const t = simNow();
      if (page === 'overview') drawFlights($('#ovRing'), F.snapshot, t);
      if (page === 'cluster') drawFlights($('#clRing'), F.snapshot, t);
    }
    if (!reduced) requestAnimationFrame(animate);
  }

  /* ---------- small charts ---------- */
  function spark(svg, values, color) {
    if (!values.length) { svg.innerHTML = ''; return; }
    const w = 120, h = 32, max = Math.max(1, ...values), min = Math.min(0, ...values);
    const step = values.length > 1 ? w / (values.length - 1) : w;
    const pts = values.map((v, i) => [i * step, h - 3 - ((v - min) / (max - min || 1)) * (h - 6)]);
    const line = pts.map((p, i) => (i ? 'L' : 'M') + p[0].toFixed(1) + ' ' + p[1].toFixed(1)).join('');
    const gid = svg.id + 'g';
    svg.innerHTML = `<defs><linearGradient id="${gid}" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="${color}" stop-opacity=".45"/><stop offset="1" stop-color="${color}" stop-opacity="0"/></linearGradient></defs>` +
      `<path d="${line}L${w} ${h}L0 ${h}Z" fill="url(#${gid})"/><path d="${line}" fill="none" stroke="${color}" stroke-width="1.8" stroke-linejoin="round"/>` +
      `<circle cx="${pts[pts.length - 1][0]}" cy="${pts[pts.length - 1][1]}" r="2.6" fill="${color}"/>`;
  }

  function donut(svg, a, b) {
    const tot = a + b || 1, r = 15, c = 2 * Math.PI * r, fa = (a / tot) * c;
    svg.innerHTML = `<circle cx="18" cy="18" r="${r}" fill="none" stroke="var(--line-2)" stroke-width="5"/>` +
      `<circle cx="18" cy="18" r="${r}" fill="none" stroke="var(--magenta)" stroke-width="5" stroke-dasharray="${fa} ${c - fa}" transform="rotate(-90 18 18)" stroke-linecap="round"/>`;
  }

  const css = (v) => getComputedStyle(root).getPropertyValue(v).trim() || '#ff2fa8';

  function emptyArt(title, text) {
    return `<div class="empty"><svg viewBox="0 0 120 90" aria-hidden="true"><circle cx="60" cy="45" r="30" fill="none" stroke="var(--line-2)" stroke-width="2" stroke-dasharray="4 6"/>` +
      `<circle cx="60" cy="15" r="7" fill="none" stroke="var(--pink)" stroke-width="2"/><circle cx="86" cy="60" r="7" fill="none" stroke="var(--violet)" stroke-width="2"/>` +
      `<circle cx="34" cy="60" r="7" fill="none" stroke="var(--lilac)" stroke-width="2"/><path d="M52 45h16" stroke="var(--muted)" stroke-width="2" stroke-linecap="round"/></svg>` +
      `<b>${esc(title)}</b><span>${esc(text)}</span></div>`;
  }

  /* ---------- chrome shared by all pages ---------- */
  function renderChrome() {
    if (!F) return;
    const s = F.snapshot;
    $('#chipTerm').textContent = s.term;
    $('#chipLeader').textContent = s.leader >= 0 ? name(s.leader) : 'none';
    $('#chipCommit').textContent = s.commit;
    const cs = $('#chipSafe');
    cs.classList.toggle('safe', F.safe);
    cs.classList.toggle('unsafe', !F.safe);
    cs.querySelector('b').textContent = F.safe ? 'safe' : 'violation';
    $('#simClock').textContent = secs(F.clock);
    const dot = $('#liveDot');
    dot.className = 'dot-live ' + (F.paused || F.limited ? 'paused' : 'on');
    $('#liveLabel').textContent = F.limited ? 'limit reached' : F.paused ? 'paused' : 'live';
    $('#pauseBtn use').setAttribute('href', F.paused ? '#i-play' : '#i-pause');
    const si = SPEEDS.indexOf(F.speed);
    if (si >= 0 && document.activeElement !== $('#speed')) $('#speed').value = si;
    $('#speedOut').textContent = F.speed + 'x';
    if (S) {
      $('#scenLabel').textContent = S.scenario;
      $('#seedLabel').textContent = S.spec.seed;
    }
  }

  /* ---------- overview ---------- */
  function renderOverview() {
    const s = F.snapshot;
    updateRing($('#ovRing'), s);
    drawFlights($('#ovRing'), s, simNow());
    const b = F.buckets || [];
    const tail = b.slice(-40);
    $('#kTerm').textContent = s.term;
    $('#kTermSub').textContent = `${F.stats.elections} election timeouts so far`;
    spark($('#spTerm'), tail.map((x) => x.elections), css('--violet'));
    const lastWon = [...(F.terms || [])].reverse().find((t) => t.leader >= 0 && t.term === s.term);
    $('#kLeader').textContent = s.leader >= 0 ? name(s.leader) : 'none';
    $('#kLeaderSub').textContent = s.leader >= 0 ? (lastWon ? `elected at ${secs(lastWon.won)}, term ${lastWon.term}` : `term ${s.term}`) : 'election in progress';
    $('#kCommit').textContent = s.commit;
    $('#kCommitSub').textContent = `${F.stats.proposed} proposals accepted`;
    spark($('#spCommit'), tail.map((x) => x.commit), css('--ok'));
    const recent = b.slice(-5, -1);
    const rate = recent.length ? Math.round(recent.reduce((a, x) => a + x.delivered, 0) / (recent.length * 0.25)) : 0;
    $('#kMsg').textContent = rate;
    $('#kMsgSub').textContent = `${F.stats.delivered} delivered, ${F.stats.dropped} dropped`;
    spark($('#spMsg'), tail.map((x) => x.delivered), css('--pink'));
    const up = s.nodes.filter((x) => x.alive).length;
    $('#kUp').textContent = `${up} / ${s.nodes.length}`;
    $('#kUpSub').textContent = s.partitioned ? `network split into ${s.groups.length} sides` : `majority needs ${Math.floor(s.nodes.length / 2) + 1}`;
    $('#kPips').innerHTML = s.nodes.map((x, i) => `<i class="${!x.alive ? 'off' : i === s.leader ? 'lead' : ''}" title="${name(i)}"></i>`).join('');
    $('#kProp').textContent = F.stats.proposed;
    $('#kPropSub').textContent = `${F.stats.rejected} refused without a leader`;
    donut($('#kDonut'), F.stats.proposed, F.stats.rejected);
    renderTimeline();
    renderSafety();
    const feed = [...(F.recent || [])].reverse().slice(0, 9);
    $('#feed').innerHTML = feed.length ? feed.map((r) => `<li><span class="t">${(r.at / 1000).toFixed(3)}s</span><span class="badge k-${r.kind}">${r.kind}</span><span>${esc(who(r))} ${esc(r.detail)}</span></li>`).join('') : emptyArt('Quiet so far', 'Events appear here as the cluster runs.');
  }

  function who(r) {
    if (r.kind === 'deliver' || r.kind === 'drop') return `${name(r.peer)}→${name(r.node)}`;
    return r.node >= 0 ? name(r.node) : '';
  }

  function renderTimeline() {
    const terms = F.terms || [];
    const box = $('#timeline');
    const end = Math.max(F.clock, 1);
    if (!terms.length) { box.innerHTML = `<div class="tl-empty">No election yet: servers are waiting for their first timeout.</div>`; return; }
    const span = Math.min(end, 30000);
    const start = end - span;
    const x = (t) => ((Math.max(t, start) - start) / span) * 100;
    let segs = '';
    terms.forEach((t, i) => {
      if (t.leader < 0) return;
      const next = terms[i + 1];
      const until = next ? next.at : end;
      if (until < start) return;
      const l = x(t.won), w = Math.max(x(until) - l, 0.3);
      segs += `<div class="tl-seg${t.term % 2 ? '' : ' alt'}" style="left:${l}%;width:${w}%" title="term ${t.term}: ${name(t.leader)}">${w > 5 ? `${name(t.leader)} · t${t.term}` : ''}</div>`;
    });
    let axis = '';
    for (let k = 0; k <= 6; k++) {
      const t = start + (span * k) / 6;
      axis += `<span style="left:${(k / 6) * 100}%">${(t / 1000).toFixed(1)}s</span>`;
    }
    box.innerHTML = `<div class="tl-track">${segs}</div><div class="tl-axis">${axis}</div>`;
    $('#tlNote').textContent = `${terms.length} terms · gold = a leader was in charge, hatched = no leader`;
  }

  function renderSafety() {
    if (!S) return;
    $('#safety').innerHTML = S.safety.map((r) => `<li class="${r.ok ? '' : 'bad'}"><svg><use href="#i-shield"/></svg><div><b>${esc(r.property)}</b><small>${esc(r.ok ? r.description : r.first)}</small></div><span class="cnt">${r.ok ? 'holds' : r.violations + ' breaches'}<br>${r.checks.toLocaleString()} checks</span></li>`).join('');
  }

  /* ---------- cluster ---------- */
  function renderCluster() {
    const s = F.snapshot;
    updateRing($('#clRing'), s);
    drawFlights($('#clRing'), s, simNow());
    $('#splitNote').textContent = s.partitioned ? 'network split: ' + s.groups.map((g) => '{' + g.map(name).join(' ') + '}').join('  |  ') : '';
    $('#srvList').innerHTML = s.nodes.map((nd, i) => {
      const role = nd.alive ? nd.role : 'down';
      return `<div class="srv ${role}"><span class="av">${name(i)}</span><div class="info"><b>${role}${i === s.leader ? ' · in charge' : role === 'leader' ? ' · stale term' : ''}</b><small>term ${nd.term} · log ${nd.last_index} · commit ${nd.commit}${s.partitioned ? ' · side ' + (nd.side + 1) : ''}</small></div>` +
        `<div class="acts">${nd.alive ? `<button class="btn small danger" data-kill="${i + 1}">Crash</button>` : `<button class="btn small ok" data-revive="${i + 1}">Restart</button>`}<button class="btn small ghost" data-isolate="${i + 1}" title="Cut ${name(i)} off the network">Isolate</button></div></div>`;
    }).join('');
    const dr = Math.round((s.drop_rate || 0) * 100);
    if (document.activeElement !== $('#dropRate')) $('#dropRate').value = dr;
    $('#dropOut').textContent = dr + '%';
  }

  $('#srvList').addEventListener('click', (e) => {
    const b = e.target.closest('button');
    if (!b) return;
    if (b.dataset.kill) control({ action: 'kill', node: +b.dataset.kill }, `S${b.dataset.kill} crashed`);
    if (b.dataset.revive) control({ action: 'revive', node: +b.dataset.revive }, `S${b.dataset.revive} restarted`);
    if (b.dataset.isolate) control({ action: 'isolate', node: +b.dataset.isolate }, `S${b.dataset.isolate} isolated`);
  });
  $$('.btn-grid .btn').forEach((b) => b.addEventListener('click', () => {
    const a = b.dataset.act;
    const msgs = { 'kill-leader': 'leader crashed', 'isolate-leader': 'leader isolated', split: 'network split', heal: 'network healed', 'revive-all': 'all servers restarted', reset: 'run reset' };
    control(a === 'revive-all' ? { action: 'revive' } : { action: a }, msgs[a]);
  }));
  $('#dropRate').addEventListener('change', (e) => control({ action: 'droprate', rate: e.target.value / 100 }, `message loss ${e.target.value}%`));
  $('#proposeForm').addEventListener('submit', (e) => {
    e.preventDefault();
    const cmd = $('#proposeCmd').value.trim() || 'set x=' + Math.floor(Math.random() * 100);
    control({ action: 'propose', cmd }, `proposed "${cmd}"`);
    $('#proposeCmd').value = '';
  });

  /* ---------- log table ---------- */
  function renderLog() {
    const s = F.snapshot;
    const maxLast = Math.max(0, ...s.nodes.map((n) => n.last_index));
    const cols = 26;
    const start = Math.max(1, maxLast - cols + 1);
    $('#logNote').textContent = maxLast ? `indexes ${start}-${maxLast} of ${maxLast}` : 'empty';
    if (!maxLast) {
      $('#logTable').innerHTML = emptyArt('No entries yet', 'A new leader writes a noop entry first; client commands follow.');
    } else {
      let head = '<tr><th class="srvh">server</th>';
      for (let i = start; i <= maxLast; i++) head += `<th>${i}</th>`;
      head += '</tr>';
      const rows = s.nodes.map((nd, id) => {
        const by = {};
        nd.log.forEach((e) => { by[e.index] = e; });
        let tds = '';
        for (let i = start; i <= maxLast; i++) {
          const e = by[i];
          if (!e) { tds += `<td><div class="cell blank"></div></td>`; continue; }
          const cls = (i <= nd.commit ? 'solid' : 'hollow') + (i === nd.commit ? ' commit' : '');
          tds += `<td><div class="cell ${cls}" style="--c:${termColor(e.term)}" title="${name(id)} #${i} term ${e.term}: ${esc(e.cmd)}">${e.term}</div></td>`;
        }
        const role = nd.alive ? nd.role : 'down';
        return `<tr class="${role}"><td class="srvn"><b>${name(id)}</b><small>${role} · c ${nd.commit}</small></td>${tds}</tr>`;
      }).join('');
      $('#logTable').innerHTML = `<table class="lt">${head}${rows}</table>`;
    }
    const kv = F.kv || [];
    $('#kv').innerHTML = kv.length ? kv.map((x) => `<div><span>${esc(x.key)} =</span><b>${esc(x.value)}</b><small>index ${x.index}</small></div>`).join('') : emptyArt('Nothing applied', 'Committed "set k=v" commands show up here.');
    const ld = s.leader >= 0 ? s.nodes[s.leader] : null;
    if (!ld || !ld.match) {
      $('#matchBars').innerHTML = emptyArt('No leader', 'Replication progress is tracked by the leader.');
    } else {
      const top = Math.max(1, ld.last_index);
      $('#matchBars').innerHTML = ld.match.map((m, i) => `<div class="bar-row ${i === s.leader ? 'leader' : ''}"><span>${name(i)}</span><div class="track"><div class="fill" style="width:${(m / top) * 100}%"></div></div><span class="v">${m}/${top}</span></div>`).join('');
    }
  }

  /* ---------- scenarios ---------- */
  function scenArt(nm) {
    const n = 5, cx = 100, cy = 48, R = 32;
    const p = (i) => [cx + R * Math.cos(-Math.PI / 2 + (i * 2 * Math.PI) / n), cy + R * Math.sin(-Math.PI / 2 + (i * 2 * Math.PI) / n)];
    let dots = '';
    for (let i = 0; i < n; i++) {
      const [x, y] = p(i);
      let fill = 'var(--violet)';
      if (i === 0) fill = 'var(--gold)';
      if ((nm === 'leader-crash' || nm === 'rolling-restart') && i === 0) fill = 'var(--down)';
      if (nm === 'quorum-loss' && i >= 2) fill = 'var(--down)';
      if (nm === 'isolated-follower' && i === 2) fill = 'var(--bad)';
      dots += `<circle cx="${x.toFixed(1)}" cy="${y.toFixed(1)}" r="8" fill="${fill}"/>`;
    }
    let extra = '';
    if (nm === 'partition') extra = `<path d="M58 62 L142 30" stroke="var(--bad)" stroke-width="2.5" stroke-dasharray="6 5"/>`;
    if (nm === 'flaky-network') extra = `<circle cx="84" cy="40" r="3" fill="var(--bad)"/><circle cx="116" cy="58" r="3" fill="var(--bad)"/><circle cx="102" cy="30" r="3" fill="var(--pink)"/>`;
    if (nm === 'replication') extra = `<rect x="150" y="22" width="10" height="10" rx="2" fill="var(--magenta)"/><rect x="164" y="22" width="10" height="10" rx="2" fill="var(--magenta)"/><rect x="178" y="22" width="10" height="10" rx="2" fill="none" stroke="var(--magenta)" stroke-dasharray="2 2"/>`;
    if (nm === 'election') extra = `<path d="M100 16 L128 38 M100 16 L72 38" stroke="var(--violet)" stroke-width="2" stroke-dasharray="3 4"/>`;
    if (nm === 'leader-crash' || nm === 'rolling-restart') extra = `<path d="M94 10l12 12m0-12l-12 12" stroke="var(--bad)" stroke-width="3" stroke-linecap="round"/>`;
    const lines = Array.from({ length: n }, (_, i) => { const [x1, y1] = p(i); const [x2, y2] = p((i + 1) % n); return `<line x1="${x1}" y1="${y1}" x2="${x2}" y2="${y2}" stroke="var(--line-2)"/>`; }).join('');
    return `<svg class="art" viewBox="0 0 200 96" preserveAspectRatio="xMidYMid meet" aria-hidden="true">${lines}${extra}${dots}</svg>`;
  }

  function renderScenarios(force) {
    if (!S) return;
    const grid = $('#scenGrid');
    if (!force && grid.dataset.v === String(S.version) + S.scenario) return;
    grid.dataset.v = String(S.version) + S.scenario;
    grid.innerHTML = S.scenarios.map((sc) => `<article class="card glass scen ${sc.name === S.scenario ? 'current' : ''}">` +
      (sc.name === S.scenario ? '<span class="badge k-leader tag">running</span>' : '') +
      `${scenArt(sc.name)}<h3>${esc(sc.title)}</h3><p>${esc(sc.summary)}</p><div class="watch">Watch for ${esc(sc.watch)}.</div>` +
      `<div class="foot"><code>raftlab scenario ${esc(sc.name)}</code><button class="btn primary" data-run="${esc(sc.name)}">Run live</button></div></article>`).join('');
  }
  $('#scenGrid').addEventListener('click', async (e) => {
    const b = e.target.closest('[data-run]');
    if (!b) return;
    const body = { action: 'scenario', scenario: b.dataset.run, nodes: +$('#scNodes').value, seed: Math.max(0, parseInt($('#scSeed').value, 10) || 0) };
    await control(body, `${b.dataset.run} started`);
    await loadState();
    location.hash = '#/cluster';
  });

  /* ---------- history and replay ---------- */
  const ALL_KINDS = ['leader', 'election', 'timeout', 'vote', 'follower', 'propose', 'reject', 'accept', 'commit', 'truncate', 'crash', 'restart', 'partition', 'heal', 'network', 'deliver', 'drop'];
  const kindsOn = new Set(ALL_KINDS.filter((k) => k !== 'deliver' && k !== 'timeout' && k !== 'drop'));
  let hOffset = 0, hRecs = [], hTotal = 0, rpSeq = -1, rpTimer = 0, histTimer = 0, rpPending = 0, rpBusy = false;

  $('#kindChips').innerHTML = ALL_KINDS.map((k) => `<button class="badge k-${k} ${kindsOn.has(k) ? 'on' : ''}" data-k="${k}">${k}</button>`).join('');
  $('#kindChips').addEventListener('click', (e) => {
    const b = e.target.closest('button');
    if (!b) return;
    const k = b.dataset.k;
    if (kindsOn.has(k)) kindsOn.delete(k); else kindsOn.add(k);
    b.classList.toggle('on', kindsOn.has(k));
    loadRecords(true);
  });
  $('#hNode').addEventListener('change', () => loadRecords(true));
  $('#hBeats').addEventListener('change', () => loadRecords(true));
  $('#hMore').addEventListener('click', () => { hOffset += 150; loadRecords(false); });

  async function loadRecords(reset) {
    if (reset) { hOffset = 0; hRecs = []; }
    const q = new URLSearchParams({ kinds: [...kindsOn].join(','), node: $('#hNode').value, heartbeats: $('#hBeats').checked ? '1' : '0', offset: hOffset, limit: 150 });
    if (!kindsOn.size) { hRecs = []; hTotal = 0; renderEvents(); return; }
    try {
      const d = await api('/api/records?' + q);
      hRecs = reset ? d.records : hRecs.concat(d.records);
      hTotal = d.total;
      renderEvents();
      if (rpSeq < 0 && hRecs.length) selectSeq(hRecs[0].seq);
    } catch (e) { /* the gate or toast already reported it */ }
  }

  function renderEvents() {
    $('#events').innerHTML = hRecs.length ? hRecs.map((r) => `<li data-seq="${r.seq}" class="${r.seq === rpSeq ? 'sel' : ''}"><span class="seq">#${r.seq}</span><span class="t">${(r.at / 1000).toFixed(3)}s</span><span><span class="badge k-${r.kind}">${r.kind}</span></span><span class="who">${esc(who(r))}${r.term ? ' · t' + r.term : ''}</span><span>${esc(r.detail)}</span></li>`).join('')
      : emptyArt('No matching events', 'Turn on more kinds above, or let the cluster run a little longer.');
    $('#hCount').textContent = `${hRecs.length} of ${hTotal.toLocaleString()} matching events`;
    $('#hMore').disabled = hRecs.length >= hTotal;
  }
  $('#events').addEventListener('click', (e) => {
    const li = e.target.closest('li[data-seq]');
    if (li) selectSeq(+li.dataset.seq);
  });

  function selectSeq(seq) {
    const max = F ? F.snapshot.records - 1 : 0;
    rpSeq = Math.max(0, Math.min(max, seq));
    $('#rpSlider').max = Math.max(0, max);
    $('#rpSlider').value = rpSeq;
    $$('#events li').forEach((li) => li.classList.toggle('sel', +li.dataset.seq === rpSeq));
    rpPending = rpSeq;
    fetchFrame();
  }

  async function fetchFrame() {
    if (rpBusy) return;
    rpBusy = true;
    const seq = rpPending;
    try {
      const d = await api('/api/frame?seq=' + seq);
      renderReplay(d.record, d.snapshot);
    } catch (e) {
      if (e.message !== 'unauthorized') $('#rpEvent').innerHTML = `<p>${esc(e.message)}</p>`;
    }
    rpBusy = false;
    if (rpPending !== seq) fetchFrame();
  }

  function renderReplay(rec, snap) {
    updateRing($('#rpRing'), snap);
    drawFlights($('#rpRing'), snap, snap.at);
    $('#rpEvent').innerHTML = `<span class="t">event #${rec.seq} · step ${rec.step} · ${secs(rec.at)}</span><p><span class="badge k-${rec.kind}">${rec.kind}</span> <b>${esc(who(rec))}</b> ${esc(rec.detail)}</p>`;
    $('#rpNote').textContent = `state right after event #${rec.seq}, rebuilt by re-running the seeded simulation`;
    $('#rpTable').innerHTML = '<tr><th>server</th><th>role</th><th>term</th><th>voted</th><th>log</th><th>commit</th></tr>' +
      snap.nodes.map((n, i) => `<tr class="${i === snap.leader ? 'leader' : ''} ${n.alive ? '' : 'down'}"><td>${name(i)}</td><td>${n.alive ? n.role : 'down'}</td><td>${n.term}</td><td>${name(n.voted_for)}</td><td>${n.last_index}</td><td>${n.commit}</td></tr>`).join('');
  }

  $('#rpSlider').addEventListener('input', (e) => selectSeq(+e.target.value));
  $$('.rp-ctrl [data-step]').forEach((b) => b.addEventListener('click', () => selectSeq(rpSeq + +b.dataset.step)));
  function togglePlay() {
    if (rpTimer) {
      clearInterval(rpTimer);
      rpTimer = 0;
    } else {
      rpTimer = setInterval(() => {
        if (!F || rpSeq >= F.snapshot.records - 1) { togglePlay(); return; }
        selectSeq(rpSeq + 1);
      }, 260);
    }
    $('#rpPlay use').setAttribute('href', rpTimer ? '#i-pause' : '#i-play');
  }
  $('#rpPlay').addEventListener('click', togglePlay);

  function renderHistory(entering) {
    $('#exportBtn').href = '/api/export?token=' + encodeURIComponent(token);
    const sel = $('#hNode');
    if (sel.options.length !== F.snapshot.nodes.length + 1) {
      sel.innerHTML = '<option value="0">all servers</option>' + F.snapshot.nodes.map((_, i) => `<option value="${i + 1}">${name(i)}</option>`).join('');
    }
    $('#rpSlider').max = Math.max(0, F.snapshot.records - 1);
    if (entering) loadRecords(true);
  }

  /* ---------- about ---------- */
  function renderAbout() {
    if (!S) return;
    $('#propList').innerHTML = S.safety.map((r) => `<li><svg><use href="#i-shield"/></svg><span><b>${esc(r.property)}</b>: ${esc(r.description)}</span></li>`).join('');
  }

  /* ---------- page dispatch ---------- */
  function renderPage(entering) {
    if (!F) return;
    renderChrome();
    if (page === 'overview') renderOverview();
    else if (page === 'cluster') renderCluster();
    else if (page === 'log') renderLog();
    else if (page === 'scenarios') renderScenarios(entering);
    else if (page === 'history') renderHistory(entering);
    else if (page === 'about') renderAbout();
  }

  /* ---------- data flow ---------- */
  async function loadState() {
    try {
      S = await api('/api/state');
      if (!F || S.version !== F.version || S.clock >= F.clock) { F = S; recvAt = performance.now(); }
      if (page === 'history') { rpSeq = -1; }
      renderPage(true);
    } catch (e) { /* reported */ }
  }

  let es = null;
  function connect() {
    if (es) es.close();
    es = new EventSource('/api/events?token=' + encodeURIComponent(token));
    es.addEventListener('frame', (ev) => {
      const fr = JSON.parse(ev.data);
      const versionChanged = !F || fr.version !== F.version;
      F = fr;
      recvAt = performance.now();
      if (versionChanged || !S || S.version !== fr.version) { loadState(); return; }
      renderPage(false);
    });
    es.onerror = () => {
      $('#liveLabel').textContent = 'reconnecting';
      $('#liveDot').className = 'dot-live';
    };
  }

  function showGate() {
    $('#tokenGate').hidden = false;
    $('#tokenInput').focus();
  }
  $('#tokenForm').addEventListener('submit', (e) => {
    e.preventDefault();
    token = $('#tokenInput').value.trim();
    sessionStorage.setItem('raftlab.token', token);
    $('#tokenGate').hidden = true;
    start();
  });

  $('#pauseBtn').addEventListener('click', () => F && control({ action: F.paused ? 'resume' : 'pause' }));
  $('#speed').addEventListener('change', (e) => control({ action: 'speed', speed: SPEEDS[+e.target.value] }, `speed ${SPEEDS[+e.target.value]}x`));

  document.addEventListener('keydown', (e) => {
    if (e.target.closest('input, select, textarea')) return;
    const keys = ['overview', 'cluster', 'log', 'scenarios', 'history', 'about'];
    if (e.key >= '1' && e.key <= '6') location.hash = '#/' + keys[+e.key - 1];
    else if (e.key === ' ') { e.preventDefault(); if (F) control({ action: F.paused ? 'resume' : 'pause' }); }
    else if (e.key === '[' && page === 'history') selectSeq(rpSeq - 1);
    else if (e.key === ']' && page === 'history') selectSeq(rpSeq + 1);
  });

  // Safety counters and the event list refresh on a slower cadence.
  setInterval(() => { if (token && !document.hidden && (page === 'overview' || page === 'about')) loadState(); }, 4000);
  clearInterval(histTimer);
  histTimer = setInterval(() => { if (token && !document.hidden && page === 'history' && hOffset === 0 && !rpTimer) loadRecords(true); }, 2500);

  function start() {
    if (!token) { showGate(); return; }
    loadState().then(connect);
  }

  route();
  start();
  if (!reduced) requestAnimationFrame(animate);
})();
