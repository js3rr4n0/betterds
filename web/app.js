'use strict';
// betterds web client. No framework, no build step.

// ---------------------------------------------------------------- msgpack
// Minimal MessagePack codec covering what the protocol uses.
const TD = new TextDecoder(), TE = new TextEncoder();

function mpDecode(buf) {
  const u8 = new Uint8Array(buf), dv = new DataView(u8.buffer, u8.byteOffset, u8.byteLength);
  let p = 0;
  const str = n => { const s = TD.decode(u8.subarray(p, p + n)); p += n; return s; };
  const bin = n => { const b = u8.slice(p, p + n); p += n; return b; };
  const arr = n => { const a = new Array(n); for (let i = 0; i < n; i++) a[i] = rd(); return a; };
  const map = n => { const m = {}; for (let i = 0; i < n; i++) { const k = rd(); m[k] = rd(); } return m; };
  function rd() {
    const t = u8[p++];
    if (t < 0x80) return t;
    if (t < 0x90) return map(t & 0x0f);
    if (t < 0xa0) return arr(t & 0x0f);
    if (t < 0xc0) return str(t & 0x1f);
    if (t >= 0xe0) return t - 0x100;
    let v;
    switch (t) {
      case 0xc0: return null;
      case 0xc2: return false;
      case 0xc3: return true;
      case 0xc4: v = u8[p]; p += 1; return bin(v);
      case 0xc5: v = dv.getUint16(p); p += 2; return bin(v);
      case 0xc6: v = dv.getUint32(p); p += 4; return bin(v);
      case 0xca: v = dv.getFloat32(p); p += 4; return v;
      case 0xcb: v = dv.getFloat64(p); p += 8; return v;
      case 0xcc: return u8[p++];
      case 0xcd: v = dv.getUint16(p); p += 2; return v;
      case 0xce: v = dv.getUint32(p); p += 4; return v;
      case 0xcf: v = dv.getUint32(p) * 4294967296 + dv.getUint32(p + 4); p += 8; return v;
      case 0xd0: return dv.getInt8(p++);
      case 0xd1: v = dv.getInt16(p); p += 2; return v;
      case 0xd2: v = dv.getInt32(p); p += 4; return v;
      case 0xd3: v = dv.getInt32(p) * 4294967296 + dv.getUint32(p + 4); p += 8; return v;
      case 0xd9: v = u8[p++]; return str(v);
      case 0xda: v = dv.getUint16(p); p += 2; return str(v);
      case 0xdb: v = dv.getUint32(p); p += 4; return str(v);
      case 0xdc: v = dv.getUint16(p); p += 2; return arr(v);
      case 0xdd: v = dv.getUint32(p); p += 4; return arr(v);
      case 0xde: v = dv.getUint16(p); p += 2; return map(v);
      case 0xdf: v = dv.getUint32(p); p += 4; return map(v);
    }
    throw new Error('msgpack: unsupported type 0x' + t.toString(16));
  }
  return rd();
}

function mpEncode(v) {
  const out = [];
  const u16 = n => out.push(n >> 8, n & 255);
  const u32 = n => out.push(n >>> 24, (n >>> 16) & 255, (n >>> 8) & 255, n & 255);
  function wr(v) {
    if (v === null || v === undefined) out.push(0xc0);
    else if (v === false) out.push(0xc2);
    else if (v === true) out.push(0xc3);
    else if (typeof v === 'number') {
      if (!Number.isInteger(v) || v < 0) throw new Error('msgpack: only uints supported');
      if (v < 0x80) out.push(v);
      else if (v < 0x100) out.push(0xcc, v);
      else if (v < 0x10000) { out.push(0xcd); u16(v); }
      else if (v < 0x100000000) { out.push(0xce); u32(v); }
      else { out.push(0xcf); u32(Math.floor(v / 4294967296)); u32(v >>> 0); }
    } else if (typeof v === 'string') {
      const b = TE.encode(v), n = b.length;
      if (n < 32) out.push(0xa0 | n);
      else if (n < 0x100) out.push(0xd9, n);
      else if (n < 0x10000) { out.push(0xda); u16(n); }
      else { out.push(0xdb); u32(n); }
      for (const x of b) out.push(x);
    } else if (Array.isArray(v)) {
      const n = v.length;
      if (n < 16) out.push(0x90 | n); else { out.push(0xdc); u16(n); }
      v.forEach(wr);
    } else throw new Error('msgpack: unsupported value');
  }
  wr(v);
  return new Uint8Array(out);
}

// ---------------------------------------------------------------- state
const OP = { READY: 0, MSG: 1, TYPING: 2, PRESENCE: 3, GUILD: 4, CHANNEL: 5, HISTORY: 6, MEMBER_JOIN: 7, ERROR: 8, MSG_DELETE: 9, USERS: 10 };
const COP = { IDENTIFY: 0, SEND: 1, TYPING: 2, HISTORY: 3, CREATE_GUILD: 4, JOIN_GUILD: 5, CREATE_CHANNEL: 6, DELETE: 7, USERS: 8 };
const EPOCH_MS = 1767225600000;
const MAX_DOM_MESSAGES = 300;

const $ = id => document.getElementById(id);
const S = {
  token: localStorage.getItem('token'),
  me: null,
  guilds: new Map(),      // id -> {id,name,owner,invite,channels:[{id,name}],members:Map(uid->{name,online})}
  users: new Map(),       // uid -> name
  chanGuild: new Map(),   // channel id -> guild id
  msgs: new Map(),        // channel id -> {list: [msg], complete: bool, loading: bool}
  unread: new Set(),
  guild: null, channel: null,
  ws: null, nonce: 1,
  pendingSends: new Map(),// nonce -> DOM node
  attachments: [],        // [{hash, url}]
  typing: new Map(),      // uid -> timeout
  lastTypingSent: 0,
};

const msgView = m => ({ id: m[0], channel: m[1], author: m[2], content: m[3], atts: m[4] });
const attView = a => ({ hash: a[0], w: a[1], h: a[2], size: a[3], animated: a[4], pw: a[5], ph: a[6], preview: a[7] });

// ---------------------------------------------------------------- auth
async function auth(mode, name, password) {
  const r = await fetch('/api/' + mode, {
    method: 'POST', headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ name, password }),
  });
  if (!r.ok) throw new Error(await r.text() || r.statusText);
  return (await r.json()).token;
}

$('login-form').addEventListener('submit', async e => {
  e.preventDefault();
  const mode = e.submitter?.dataset.mode || 'login';
  $('l-err').textContent = '';
  try {
    S.token = await auth(mode, $('l-name').value, $('l-pass').value);
    localStorage.setItem('token', S.token);
    connect();
  } catch (err) { $('l-err').textContent = err.message; }
});

function logout() {
  localStorage.removeItem('token');
  S.token = null;
  S.ws?.close();
  location.reload();
}

// ---------------------------------------------------------------- gateway
let backoff = 500;
function connect() {
  const ws = new WebSocket((location.protocol === 'https:' ? 'wss://' : 'ws://') + location.host + '/gateway');
  ws.binaryType = 'arraybuffer';
  S.ws = ws;
  ws.onopen = () => ws.send(mpEncode([COP.IDENTIFY, [S.token]]));
  ws.onmessage = ev => {
    const [op, d] = mpDecode(ev.data);
    handlers[op]?.(d);
  };
  ws.onclose = () => {
    if (!S.token) return;
    if (!S.me) { showLogin(); return; }
    setTimeout(connect, backoff);
    backoff = Math.min(backoff * 2, 15000);
  };
}

function send(op, payload) {
  if (S.ws?.readyState === 1) S.ws.send(mpEncode([op, payload]));
}

const handlers = {
  [OP.READY]([user, guilds]) {
    backoff = 500;
    S.me = { id: user[0], name: user[1] };
    S.guilds.clear();
    S.msgs.clear(); // resync after reconnect
    for (const g of guilds) addGuild(g);
    $('login').classList.add('hidden');
    $('app').classList.remove('hidden');
    $('me').innerHTML = '';
    $('me').append(el('span', null, S.me.name), Object.assign(el('a', null, 'log out'), { onclick: logout }));
    const first = S.guild && S.guilds.has(S.guild) ? S.guild : S.guilds.keys().next().value;
    renderGuilds();
    if (first) selectGuild(first); else renderEmpty();
  },
  [OP.MSG]([m, nonce]) {
    const msg = msgView(m);
    const c = chan(msg.channel);
    c.list.push(msg);
    if (c.list.length > MAX_DOM_MESSAGES * 2) { c.list.splice(0, c.list.length - MAX_DOM_MESSAGES); c.complete = false; }
    clearTyping(msg.author);
    if (msg.channel === S.channel) {
      const pend = msg.author === S.me.id && S.pendingSends.get(nonce);
      if (pend) { S.pendingSends.delete(nonce); pend.remove(); }
      appendMessage(msg, true);
    } else {
      S.unread.add(msg.channel);
      renderChannels();
    }
  },
  [OP.TYPING]([cid, uid]) {
    if (cid !== S.channel) return;
    clearTimeout(S.typing.get(uid));
    S.typing.set(uid, setTimeout(() => clearTyping(uid), 6000));
    renderTyping();
  },
  [OP.PRESENCE]([uid, online]) {
    for (const g of S.guilds.values()) {
      const m = g.members.get(uid);
      if (m) m.online = online;
      else if (online && S.users.has(uid)) g.members.set(uid, { name: S.users.get(uid), online });
    }
    renderMembers();
  },
  [OP.GUILD](g) { addGuild(g); renderGuilds(); selectGuild(g[0]); },
  [OP.CHANNEL]([id, gid, name]) {
    const g = S.guilds.get(gid); if (!g) return;
    g.channels.push({ id, name }); S.chanGuild.set(id, gid);
    if (gid === S.guild) renderChannels();
  },
  [OP.HISTORY]([cid, msgs, complete]) {
    const c = chan(cid);
    c.loading = false;
    const older = msgs.map(msgView);
    const known = new Set(c.list.map(m => m.id));
    c.list = older.filter(m => !known.has(m.id)).concat(c.list);
    c.complete = complete;
    if (cid === S.channel) renderMessages(older.length && c.list.length > older.length ? 'keep' : 'bottom');
  },
  [OP.MEMBER_JOIN]([gid, [uid, name, online]]) {
    const g = S.guilds.get(gid); if (!g) return;
    g.members.set(uid, { name, online }); S.users.set(uid, name); g.count++;
    if (gid === S.guild) renderMembers();
  },
  [OP.ERROR]([code, message]) {
    if (code === 401) { logout(); return; }
    toast(message);
  },
  [OP.USERS](users) {
    for (const [id, name] of users) S.users.set(id, name);
    if (S.channel) renderMessages('keep');
  },
  [OP.MSG_DELETE]([cid, id]) {
    const c = S.msgs.get(cid);
    if (c) c.list = c.list.filter(m => m.id !== id);
    document.querySelector(`.msg[data-id="${id}"]`)?.remove();
  },
};

function addGuild([id, name, owner, invite, channels, members, memberCount]) {
  const g = { id, name, owner, invite, channels: [], members: new Map(), count: memberCount };
  for (const [cid, , cname] of channels) { g.channels.push({ id: cid, name: cname }); S.chanGuild.set(cid, id); }
  for (const [uid, uname, online] of members) { g.members.set(uid, { name: uname, online }); S.users.set(uid, uname); }
  if (S.me && g.members.has(S.me.id)) g.members.get(S.me.id).online = true;
  S.guilds.set(id, g);
}

function chan(cid) {
  let c = S.msgs.get(cid);
  if (!c) S.msgs.set(cid, c = { list: [], complete: false, loading: false });
  return c;
}

// ---------------------------------------------------------------- rendering
function el(tag, cls, text) {
  const e = document.createElement(tag);
  if (cls) e.className = cls;
  if (text != null) e.textContent = text;
  return e;
}

function color(id) { return `hsl(${(id * 47) % 360} 45% 45%)`; }
function initials(s) { return s.split(/\s+/).map(w => w[0]).join('').slice(0, 2).toUpperCase(); }
function fmtSize(n) { return n < 1024 ? n + ' B' : n < 1048576 ? (n / 1024).toFixed(0) + ' KB' : (n / 1048576).toFixed(1) + ' MB'; }
function fmtTime(id) {
  const d = new Date(Math.floor(id / 4096) + EPOCH_MS), now = new Date();
  const t = d.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' });
  return d.toDateString() === now.toDateString() ? 'Today at ' + t : d.toLocaleDateString() + ' ' + t;
}

function renderGuilds() {
  const nav = $('guilds');
  nav.innerHTML = '';
  for (const g of S.guilds.values()) {
    const b = el('div', 'guild' + (g.id === S.guild ? ' active' : ''), initials(g.name));
    b.title = g.name;
    b.onclick = () => selectGuild(g.id);
    nav.append(b);
  }
  const add = el('div', 'guild add', '+');
  add.title = 'Create or join a server';
  add.onclick = () => {
    const v = prompt('Server name to create, or an invite code to join:');
    if (!v) return;
    if (/^[0-9a-f]{10}$/.test(v.trim())) send(COP.JOIN_GUILD, [v.trim()]);
    else send(COP.CREATE_GUILD, [v]);
  };
  nav.append(add);
}

function renderEmpty() {
  $('guild-name').textContent = 'No servers yet';
  $('channels').innerHTML = '';
  $('messages').innerHTML = '';
  $('messages').append(el('div', 'history-end', 'Press + on the left to create a server or join one with an invite code.'));
}

function selectGuild(gid) {
  S.guild = gid;
  const g = S.guilds.get(gid);
  $('guild-name').textContent = g.name;
  $('invite').innerHTML = 'Invite code: ';
  $('invite').append(el('code', null, g.invite));
  renderGuilds();
  renderMembers();
  selectChannel(g.channels[0]?.id);
}

function renderChannels() {
  const g = S.guilds.get(S.guild), box = $('channels');
  box.innerHTML = '';
  for (const c of g.channels) {
    const d = el('div', 'channel' + (c.id === S.channel ? ' active' : '') + (S.unread.has(c.id) ? ' unread' : ''), '# ' + c.name);
    d.onclick = () => selectChannel(c.id);
    box.append(d);
  }
  if (g.owner === S.me.id) {
    const add = el('div', 'channel add', '+ create channel');
    add.onclick = () => { const n = prompt('Channel name'); if (n) send(COP.CREATE_CHANNEL, [g.id, n]); };
    box.append(add);
  }
}

function renderMembers() {
  const g = S.guilds.get(S.guild), box = $('members');
  if (!g) return;
  box.innerHTML = '';
  const all = [...g.members.entries()].sort((a, b) => (b[1].online - a[1].online) || a[1].name.localeCompare(b[1].name));
  const on = all.filter(m => m[1].online).length;
  box.append(el('h4', null, `Online — ${on}` + (g.count > all.length ? ` (${g.count} members)` : '')));
  all.forEach(([uid, m], i) => {
    if (i === on) box.append(el('h4', null, `Offline — ${all.length - on}`));
    const d = el('div', 'member' + (m.online ? ' online' : ''));
    d.append(el('span', 'dot'), el('span', null, m.name));
    box.append(d);
  });
}

function selectChannel(cid) {
  S.channel = cid;
  S.unread.delete(cid);
  S.typing.forEach(clearTimeout); S.typing.clear(); renderTyping();
  renderChannels();
  const c = S.guilds.get(S.guild).channels.find(c => c.id === cid);
  $('chan-name').textContent = c ? '# ' + c.name : '';
  $('input').placeholder = c ? 'Message #' + c.name : '';
  const st = chan(cid);
  if (!st.list.length && !st.complete) loadOlder(cid);
  renderMessages('bottom');
}

function loadOlder(cid) {
  const c = chan(cid);
  if (c.loading || c.complete) return;
  c.loading = true;
  send(COP.HISTORY, [cid, c.list[0]?.id || 0, 50]);
}

function renderMessages(scroll) {
  const box = $('messages');
  const prevH = box.scrollHeight, prevTop = box.scrollTop;
  box.innerHTML = '';
  const c = chan(S.channel);
  if (c.complete) box.append(el('div', 'history-end', 'This is the beginning of the channel.'));
  const list = c.list.slice(-MAX_DOM_MESSAGES);
  let prev = null;
  const frag = document.createDocumentFragment();
  for (const m of list) { frag.append(messageNode(m, prev)); prev = m; }
  box.append(frag);
  for (const n of S.pendingSends.values()) box.append(n);
  if (scroll === 'bottom') box.scrollTop = box.scrollHeight;
  else box.scrollTop = prevTop + (box.scrollHeight - prevH);
}

function appendMessage(m, live) {
  const box = $('messages');
  const atBottom = box.scrollHeight - box.scrollTop - box.clientHeight < 80;
  const prevNode = [...box.querySelectorAll('.msg:not(.pending)')].pop();
  const prev = prevNode ? { author: +prevNode.dataset.author, id: +prevNode.dataset.id } : null;
  const node = messageNode(m, prev);
  const firstPending = box.querySelector('.msg.pending');
  box.insertBefore(node, firstPending);
  while (box.querySelectorAll('.msg').length > MAX_DOM_MESSAGES) box.querySelector('.msg').remove();
  if (atBottom || (live && m.author === S.me.id)) box.scrollTop = box.scrollHeight;
}

function messageNode(m, prev) {
  const grouped = prev && prev.author === m.author && (m.id - prev.id) / 4096 < 5 * 60 * 1000;
  const d = el('div', 'msg' + (grouped ? '' : ' head'));
  d.dataset.id = m.id; d.dataset.author = m.author;
  if (!grouped) {
    const name = S.users.get(m.author) ?? lookupUser(m.author);
    const av = el('div', 'avatar', initials(name));
    av.style.background = color(m.author);
    const meta = el('div', 'meta');
    meta.append(el('span', 'name', name), el('span', 'time', fmtTime(m.id)));
    d.append(av, meta);
  }
  if (m.content) d.append(el('div', 'text', m.content));
  for (const a of m.atts) d.append(attachmentNode(attView(a)));
  const g = S.guilds.get(S.guild);
  if (m.author === S.me.id || g?.owner === S.me.id) {
    const del = el('span', 'del', 'delete');
    del.onclick = () => send(COP.DELETE, [m.channel, m.id]);
    d.append(del);
  }
  return d;
}

// Image: reserve exact space (no layout shift), paint the 8px preview blurred,
// lazy-load the 400px thumbnail, and only fetch the full image on click.
function attachmentNode(a) {
  const box = el('a', 'att');
  const scale = Math.min(1, 400 / a.w, 300 / a.h);
  box.style.width = Math.round(a.w * scale) + 'px';
  box.style.aspectRatio = a.w + ' / ' + a.h;
  box.href = `/media/${a.hash}/full`;
  if (a.preview?.length && a.pw && a.ph) {
    const cv = document.createElement('canvas');
    cv.width = a.pw; cv.height = a.ph;
    const ctx = cv.getContext('2d'), id = ctx.createImageData(a.pw, a.ph);
    for (let i = 0, j = 0; i < a.preview.length; i += 3, j += 4) {
      id.data[j] = a.preview[i]; id.data[j + 1] = a.preview[i + 1]; id.data[j + 2] = a.preview[i + 2]; id.data[j + 3] = 255;
    }
    ctx.putImageData(id, 0, 0);
    box.append(cv);
  }
  const img = new Image();
  img.loading = 'lazy'; img.decoding = 'async'; img.alt = '';
  img.onload = () => img.classList.add('loaded');
  img.src = `/media/${a.hash}/${a.animated ? 'full' : 'thumb'}`;
  box.append(img, el('span', 'size', `${a.w}×${a.h} · ${fmtSize(a.size)}`));
  box.onclick = e => {
    e.preventDefault();
    const lb = $('lightbox');
    lb.querySelector('img').src = box.href;
    lb.classList.remove('hidden');
  };
  return box;
}
$('lightbox').onclick = () => { $('lightbox').classList.add('hidden'); $('lightbox').querySelector('img').removeAttribute('src'); };

// Large guilds don't ship their full member list; resolve unknown authors in
// one batched request.
const wantUsers = new Set();
let wantTimer = null;
function lookupUser(id) {
  wantUsers.add(id);
  wantTimer ??= setTimeout(() => {
    send(COP.USERS, [[...wantUsers].slice(0, 100)]);
    wantUsers.clear(); wantTimer = null;
  }, 30);
  return '…';
}

function clearTyping(uid) { clearTimeout(S.typing.get(uid)); if (S.typing.delete(uid)) renderTyping(); }
function renderTyping() {
  const names = [...S.typing.keys()].map(u => S.users.get(u) || 'someone');
  $('typing').textContent = !names.length ? '' : names.length > 3 ? 'Several people are typing…'
    : names.join(', ') + (names.length === 1 ? ' is typing…' : ' are typing…');
}

let toastT;
function toast(msg) {
  const t = $('toast'); t.textContent = msg; t.classList.remove('hidden');
  clearTimeout(toastT); toastT = setTimeout(() => t.classList.add('hidden'), 3500);
}

// ---------------------------------------------------------------- composer
const input = $('input');
input.addEventListener('input', () => {
  input.style.height = 'auto'; input.style.height = input.scrollHeight + 'px';
  const now = Date.now();
  if (S.channel && input.value && now - S.lastTypingSent > 4000) { S.lastTypingSent = now; send(COP.TYPING, [S.channel]); }
});
input.addEventListener('keydown', e => {
  if (e.key === 'Enter' && !e.shiftKey) { e.preventDefault(); submit(); }
});
$('composer').addEventListener('submit', e => { e.preventDefault(); submit(); });

function submit() {
  const content = input.value.trim();
  if (!S.channel || (!content && !S.attachments.length)) return;
  if (S.attachments.some(a => !a.hash)) { toast('Still uploading…'); return; }
  const nonce = S.nonce++ >>> 0;
  send(COP.SEND, [S.channel, content, S.attachments.map(a => a.hash), nonce]);
  // Optimistic echo, replaced when the server confirms.
  const p = el('div', 'msg pending');
  p.append(el('div', 'text', content || '(image)'));
  S.pendingSends.set(nonce, p);
  $('messages').append(p);
  $('messages').scrollTop = $('messages').scrollHeight;
  setTimeout(() => { if (S.pendingSends.delete(nonce)) p.remove(); }, 10000);
  input.value = ''; input.style.height = 'auto';
  S.attachments.forEach(a => URL.revokeObjectURL(a.url));
  S.attachments = []; renderPending();
  S.lastTypingSent = 0;
}

$('messages').addEventListener('scroll', () => {
  if ($('messages').scrollTop < 200 && S.channel) loadOlder(S.channel);
});

// ---------------------------------------------------------------- images
// Shrink in the browser before upload: most phone photos are 3-12 MB JPEGs;
// re-encoded as WebP at <=2048px they're typically 150-500 KB. The upload is
// raw bytes (no base64 / multipart overhead).
const MAX_CLIENT_SIDE = 2048;
async function prepareImage(file) {
  if (file.type === 'image/gif') return file; // keep animation
  try {
    const bmp = await createImageBitmap(file, { imageOrientation: 'from-image' });
    const scale = Math.min(1, MAX_CLIENT_SIDE / Math.max(bmp.width, bmp.height));
    if (scale === 1 && file.size < 300 * 1024) { bmp.close(); return file; }
    const w = Math.round(bmp.width * scale), h = Math.round(bmp.height * scale);
    const cv = new OffscreenCanvas(w, h);
    cv.getContext('2d').drawImage(bmp, 0, 0, w, h);
    bmp.close();
    const quality = file.type === 'image/png' ? 0.92 : 0.85;
    const blob = await cv.convertToBlob({ type: 'image/webp', quality });
    return blob.type === 'image/webp' && blob.size < file.size ? blob : file;
  } catch { return file; }
}

async function addFiles(files) {
  for (const f of files) {
    if (!f.type.startsWith('image/')) continue;
    if (S.attachments.length >= 10) { toast('Max 10 images'); break; }
    const entry = { hash: null, url: URL.createObjectURL(f), name: f.name || 'image', status: 'compressing' };
    S.attachments.push(entry); renderPending();
    (async () => {
      const blob = await prepareImage(f);
      entry.status = `uploading ${fmtSize(blob.size)}`; renderPending();
      const r = await fetch('/api/upload', { method: 'POST', headers: { authorization: 'Bearer ' + S.token }, body: blob });
      if (!r.ok) { toast('Upload failed: ' + await r.text()); S.attachments = S.attachments.filter(a => a !== entry); renderPending(); return; }
      const a = await r.json();
      entry.hash = a.hash; entry.status = `${fmtSize(f.size)} → ${fmtSize(a.size)}`;
      renderPending();
    })().catch(e => { toast('Upload failed'); S.attachments = S.attachments.filter(a => a !== entry); renderPending(); });
  }
}

function renderPending() {
  const box = $('pending');
  box.innerHTML = '';
  for (const a of S.attachments) {
    const chip = el('div', 'chip');
    const img = new Image(); img.src = a.url;
    const x = el('a', null, '✕');
    x.onclick = () => { URL.revokeObjectURL(a.url); S.attachments = S.attachments.filter(b => b !== a); renderPending(); };
    chip.append(img, el('span', null, a.status), x);
    box.append(chip);
  }
}

$('file').addEventListener('change', e => { addFiles([...e.target.files]); e.target.value = ''; });
input.addEventListener('paste', e => {
  const files = [...e.clipboardData.files];
  if (files.length) { e.preventDefault(); addFiles(files); }
});
document.addEventListener('dragover', e => e.preventDefault());
document.addEventListener('drop', e => { e.preventDefault(); addFiles([...e.dataTransfer.files]); });

// ---------------------------------------------------------------- boot
function showLogin() { $('app').classList.add('hidden'); $('login').classList.remove('hidden'); }
if (S.token) connect(); else showLogin();
