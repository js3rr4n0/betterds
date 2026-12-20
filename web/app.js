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
const OP = { READY: 0, MSG: 1, TYPING: 2, PRESENCE: 3, GUILD: 4, CHANNEL: 5, HISTORY: 6, MEMBER_JOIN: 7, ERROR: 8,
  MSG_DELETE: 9, USERS: 10, DM_CREATE: 11, ROLE_UPDATE: 12, ROLE_DELETE: 13, MEMBER_UPDATE: 14, MEMBER_REMOVE: 15, GUILD_DELETE: 16 };
const COP = { IDENTIFY: 0, SEND: 1, TYPING: 2, HISTORY: 3, CREATE_GUILD: 4, JOIN_GUILD: 5, CREATE_CHANNEL: 6, DELETE: 7,
  USERS: 8, OPEN_DM: 9, CREATE_ROLE: 10, UPDATE_ROLE: 11, DELETE_ROLE: 12, SET_MEMBER_ROLES: 13, KICK: 14 };
// Permission bits (must match proto::perm).
const P = { SEND: 1, ATTACH: 2, MANAGE_MESSAGES: 4, MANAGE_CHANNELS: 8, MANAGE_ROLES: 16, KICK: 32, ADMIN: 64, ALL: 127 };
const PERM_LABELS = [
  [P.SEND, 'Send messages'], [P.ATTACH, 'Attach images'], [P.MANAGE_MESSAGES, 'Delete others\' messages'],
  [P.MANAGE_CHANNELS, 'Create channels'], [P.MANAGE_ROLES, 'Manage roles'], [P.KICK, 'Kick members'],
  [P.ADMIN, 'Administrator (everything)'],
];
const EPOCH_MS = 1767225600000;
const MAX_DOM_MESSAGES = 300;
const HOME = 'home';

const $ = id => document.getElementById(id);
const S = {
  token: localStorage.getItem('token'),
  me: null,
  guilds: new Map(),      // id -> {id,name,owner,invite,channels:[{id,name}],members:Map(uid->{name,online,roles}),roles:Map,count}
  dms: new Map(),         // channel id -> {id, user:{id,name}, last}
  users: new Map(),       // uid -> name
  online: new Set(),      // uids known to be online
  chanGuild: new Map(),   // guild channel id -> guild id
  msgs: new Map(),        // channel id -> {list: [msg], complete: bool, loading: bool}
  unread: new Set(),
  view: null,             // guild id or HOME
  channel: null,
  ws: null, nonce: 1,
  pendingSends: new Map(),// nonce -> DOM node
  attachments: [],        // [{hash, url}]
  typing: new Map(),      // uid -> timeout
  lastTypingSent: 0,
  wantDm: null,           // user id we asked to DM; jump there when it opens
};

const msgView = m => ({ id: m[0], channel: m[1], author: m[2], content: m[3], atts: m[4] });
const attView = a => ({ hash: a[0], w: a[1], h: a[2], size: a[3], animated: a[4], pw: a[5], ph: a[6], preview: a[7] });
const roleView = r => ({ id: r[0], name: r[1], color: r[2], perms: r[3], position: r[4] });

// ---------------------------------------------------------------- permissions
// Mirrors the server (state.rs). The server is the authority; this only
// decides what the UI offers.
function perms(g, uid = S.me.id) {
  if (!g) return P.SEND | P.ATTACH; // DMs
  if (uid === g.owner) return P.ALL;
  const m = g.members.get(uid);
  if (!m) return 0;
  let p = g.roles.get(g.id)?.perms || 0;
  for (const r of m.roles) p |= g.roles.get(r)?.perms || 0;
  return p & P.ADMIN ? P.ALL : p;
}
function rank(g, uid = S.me.id) {
  if (uid === g.owner) return Infinity;
  const m = g.members.get(uid);
  return Math.max(0, ...(m?.roles || []).map(r => g.roles.get(r)?.position ?? 0));
}
const can = (bit, g = curGuild()) => (perms(g) & bit) !== 0;
const curGuild = () => S.view === HOME ? null : S.guilds.get(S.view) || null;
const sortedRoles = g => [...g.roles.values()].sort((a, b) => b.position - a.position);
function nameColor(g, uid) {
  if (!g) return '';
  const m = g.members.get(uid);
  if (!m) return '';
  const best = m.roles.map(r => g.roles.get(r)).filter(r => r && r.color).sort((a, b) => b.position - a.position)[0];
  return best ? '#' + best.color.toString(16).padStart(6, '0') : '';
}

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
    try { handlers[op]?.(...d); } catch (e) { console.error('handler', op, e); }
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
  else toast('Reconnecting…');
}

const handlers = {
  [OP.READY](user, guilds, dms) {
    backoff = 500;
    S.me = { id: user[0], name: user[1] };
    S.users.set(S.me.id, S.me.name);
    S.online.add(S.me.id);
    S.guilds.clear(); S.dms.clear(); S.chanGuild.clear();
    S.msgs.clear(); // resync after reconnect
    for (const g of guilds) addGuild(g);
    for (const d of dms) addDm(d);
    $('login').classList.add('hidden');
    $('app').classList.remove('hidden');
    $('me').innerHTML = '';
    $('me').append(el('span', null, S.me.name), Object.assign(el('a', null, 'log out'), { onclick: logout }));
    const keepChannel = S.channel;
    const view = S.view === HOME || S.guilds.has(S.view) ? S.view : S.guilds.keys().next().value ?? HOME;
    selectView(view, keepChannel);
  },
  [OP.MSG](m, nonce) {
    const msg = msgView(m);
    const c = chan(msg.channel);
    c.list.push(msg);
    if (c.list.length > MAX_DOM_MESSAGES * 2) { c.list.splice(0, c.list.length - MAX_DOM_MESSAGES); c.complete = false; }
    clearTyping(msg.author);
    const dm = S.dms.get(msg.channel);
    if (dm) dm.last = msg.id;
    if (msg.channel === S.channel) {
      const pend = msg.author === S.me.id && S.pendingSends.get(nonce);
      if (pend) { S.pendingSends.delete(nonce); pend.remove(); }
      appendMessage(msg, true);
      if (dm) renderSidebar();
    } else {
      S.unread.add(msg.channel);
      renderSidebar(); renderRail();
    }
  },
  [OP.TYPING](cid, uid) {
    if (cid !== S.channel) return;
    clearTimeout(S.typing.get(uid));
    S.typing.set(uid, setTimeout(() => clearTyping(uid), 6000));
    renderTyping();
  },
  [OP.PRESENCE](uid, online) {
    if (online) S.online.add(uid); else S.online.delete(uid);
    for (const g of S.guilds.values()) {
      const m = g.members.get(uid);
      if (m) m.online = online;
    }
    renderMembers();
    if (S.view === HOME) renderSidebar();
  },
  [OP.GUILD](g) {
    addGuild(g);
    selectView(g[0]);
  },
  [OP.CHANNEL]([id, gid, name]) {
    const g = S.guilds.get(gid); if (!g) return;
    g.channels.push({ id, name }); S.chanGuild.set(id, gid);
    if (gid === S.view) renderSidebar();
  },
  [OP.HISTORY](cid, msgs, complete) {
    const c = chan(cid);
    c.loading = false;
    const older = msgs.map(msgView);
    const known = new Set(c.list.map(m => m.id));
    c.list = older.filter(m => !known.has(m.id)).concat(c.list);
    c.complete = complete;
    if (cid === S.channel) renderMessages(older.length && c.list.length > older.length ? 'keep' : 'bottom');
  },
  [OP.MEMBER_JOIN](gid, [uid, name, online, roles]) {
    const g = S.guilds.get(gid); if (!g) return;
    if (!g.members.has(uid)) g.count++;
    g.members.set(uid, { name, online, roles }); S.users.set(uid, name);
    if (online) S.online.add(uid);
    if (gid === S.view) renderMembers();
  },
  [OP.ERROR](code, message) {
    if (code === 401) { logout(); return; }
    toast(message);
  },
  [OP.MSG_DELETE](cid, id) {
    const c = S.msgs.get(cid);
    if (c) c.list = c.list.filter(m => m.id !== id);
    if (cid === S.channel) renderMessages('keep');
  },
  [OP.USERS](users) {
    for (const [id, name] of users) S.users.set(id, name);
    if (S.channel) renderMessages('keep');
  },
  [OP.DM_CREATE](d) {
    addDm(d);
    if (S.wantDm === d[1][0]) { S.wantDm = null; selectView(HOME, d[0]); }
    else if (S.view === HOME) renderSidebar();
    else renderRail();
  },
  [OP.ROLE_UPDATE](gid, r) {
    const g = S.guilds.get(gid); if (!g) return;
    const role = roleView(r);
    g.roles.set(role.id, role);
    if (gid === S.view) refreshGuildUi();
  },
  [OP.ROLE_DELETE](gid, rid) {
    const g = S.guilds.get(gid); if (!g) return;
    g.roles.delete(rid);
    for (const m of g.members.values()) m.roles = m.roles.filter(r => r !== rid);
    if (gid === S.view) refreshGuildUi();
  },
  [OP.MEMBER_UPDATE](gid, uid, roles) {
    const g = S.guilds.get(gid); if (!g) return;
    const m = g.members.get(uid);
    if (m) m.roles = roles;
    if (gid === S.view) refreshGuildUi();
  },
  [OP.MEMBER_REMOVE](gid, uid) {
    const g = S.guilds.get(gid); if (!g) return;
    if (g.members.delete(uid)) g.count--;
    if (gid === S.view) { renderMembers(); renderMessages('keep'); }
  },
  [OP.GUILD_DELETE](gid) {
    const g = S.guilds.get(gid); if (!g) return;
    S.guilds.delete(gid);
    for (const c of g.channels) { S.chanGuild.delete(c.id); S.msgs.delete(c.id); S.unread.delete(c.id); }
    if (S.leaving === gid) S.leaving = null; else toast(`You were removed from ${g.name}`);
    closeModal(); closePopup();
    if (S.view === gid) selectView(S.guilds.keys().next().value ?? HOME); else renderRail();
  },
};

function addGuild([id, name, owner, invite, channels, members, count, roles]) {
  const g = { id, name, owner, invite, channels: [], members: new Map(), roles: new Map(), count };
  for (const [cid, , cname] of channels) { g.channels.push({ id: cid, name: cname }); S.chanGuild.set(cid, id); }
  for (const [uid, uname, online, mroles] of members) {
    g.members.set(uid, { name: uname, online: online || uid === S.me.id, roles: mroles });
    S.users.set(uid, uname);
    if (online) S.online.add(uid);
  }
  for (const r of roles) { const role = roleView(r); g.roles.set(role.id, role); }
  S.guilds.set(id, g);
}

function addDm([cid, [uid, name], last]) {
  S.users.set(uid, name);
  const prev = S.dms.get(cid);
  S.dms.set(cid, { id: cid, user: { id: uid, name }, last: Math.max(last, prev?.last || 0) });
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
function hexColor(n) { return '#' + (n || 0).toString(16).padStart(6, '0'); }

function renderRail() {
  const nav = $('guilds');
  nav.innerHTML = '';
  const home = el('div', 'guild home' + (S.view === HOME ? ' active' : ''), 'DM');
  home.title = 'Direct messages';
  if ([...S.dms.keys()].some(c => S.unread.has(c))) home.append(el('span', 'badge'));
  home.onclick = () => selectView(HOME);
  nav.append(home, el('div', 'rail-sep'));
  for (const g of S.guilds.values()) {
    const b = el('div', 'guild' + (g.id === S.view ? ' active' : ''), initials(g.name));
    b.title = g.name;
    if (g.id !== S.view && g.channels.some(c => S.unread.has(c.id))) b.append(el('span', 'badge'));
    b.onclick = () => selectView(g.id);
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

function selectView(view, channel) {
  S.view = view;
  closePopup();
  $('app').classList.toggle('home-view', view === HOME);
  renderRail();
  if (view === HOME) {
    $('guild-name').textContent = 'Direct Messages';
    $('guild-name').classList.remove('clickable');
    $('invite').innerHTML = '';
    const dms = sortedDms();
    selectChannel(channel && S.dms.has(channel) ? channel : dms[0]?.id ?? null);
  } else {
    const g = S.guilds.get(view);
    $('guild-name').textContent = g.name + '  ⚙';
    $('guild-name').classList.add('clickable');
    $('invite').innerHTML = 'Invite code: ';
    $('invite').append(el('code', null, g.invite));
    const keep = channel && g.channels.some(c => c.id === channel);
    selectChannel(keep ? channel : g.channels[0]?.id ?? null);
  }
}
$('guild-name').onclick = () => { if (S.view !== HOME) openSettings(); };

const sortedDms = () => [...S.dms.values()].sort((a, b) => Math.max(b.last, b.id) - Math.max(a.last, a.id));

function renderSidebar() {
  const box = $('channels');
  box.innerHTML = '';
  if (S.view === HOME) {
    const dms = sortedDms();
    if (!dms.length) box.append(el('div', 'hint', 'No conversations yet. Click someone in a server\'s member list to message them.'));
    for (const d of dms) {
      const row = el('div', 'channel dm' + (d.id === S.channel ? ' active' : '') + (S.unread.has(d.id) ? ' unread' : ''));
      const av = el('span', 'mini-avatar' + (S.online.has(d.user.id) ? ' online' : ''), initials(d.user.name));
      av.style.background = color(d.user.id);
      row.append(av, el('span', null, d.user.name));
      row.onclick = () => selectChannel(d.id);
      box.append(row);
    }
    return;
  }
  const g = S.guilds.get(S.view);
  for (const c of g.channels) {
    const d = el('div', 'channel' + (c.id === S.channel ? ' active' : '') + (S.unread.has(c.id) ? ' unread' : ''), '# ' + c.name);
    d.onclick = () => selectChannel(c.id);
    box.append(d);
  }
  if (can(P.MANAGE_CHANNELS, g)) {
    const add = el('div', 'channel add', '+ create channel');
    add.onclick = () => { const n = prompt('Channel name'); if (n) send(COP.CREATE_CHANNEL, [g.id, n]); };
    box.append(add);
  }
}

function renderMembers() {
  const box = $('members');
  box.innerHTML = '';
  const g = curGuild();
  if (!g) {
    const d = S.dms.get(S.channel);
    if (d) {
      box.append(el('h4', null, 'Conversation with'));
      box.append(memberRow(null, d.user.id, d.user.name, S.online.has(d.user.id)));
    }
    return;
  }
  const all = [...g.members.entries()].sort((a, b) => a[1].name.localeCompare(b[1].name));
  // Online members grouped under their highest role (Discord-style), then the rest.
  const groups = new Map();
  for (const r of sortedRoles(g)) if (r.id !== g.id) groups.set(r.id, []);
  const plainOnline = [], offline = [];
  for (const [uid, m] of all) {
    if (!m.online) { offline.push([uid, m]); continue; }
    const best = m.roles.map(r => g.roles.get(r)).filter(Boolean).sort((a, b) => b.position - a.position)[0];
    (best ? groups.get(best.id) : plainOnline).push([uid, m]);
  }
  for (const [rid, list] of groups) {
    if (!list.length) continue;
    box.append(el('h4', null, `${g.roles.get(rid).name} — ${list.length}`));
    for (const [uid, m] of list) box.append(memberRow(g, uid, m.name, true));
  }
  if (plainOnline.length) box.append(el('h4', null, `Online — ${plainOnline.length}`));
  for (const [uid, m] of plainOnline) box.append(memberRow(g, uid, m.name, true));
  if (offline.length) box.append(el('h4', null, `Offline — ${offline.length}`));
  for (const [uid, m] of offline) box.append(memberRow(g, uid, m.name, false));
  if (g.count > g.members.size) box.append(el('div', 'hint', `${g.count} members in total; only online members are listed.`));
}

function memberRow(g, uid, name, online) {
  const d = el('div', 'member' + (online ? ' online' : ''));
  const n = el('span', null, name + (g && uid === g.owner ? ' 👑' : ''));
  const c = nameColor(g, uid);
  if (c) n.style.color = c;
  d.append(el('span', 'dot'), n);
  d.onclick = e => openMemberPopup(g, uid, e);
  return d;
}

function refreshGuildUi() {
  renderSidebar(); renderMembers(); renderComposer(); renderMessages('keep');
  if (!$('modal').classList.contains('hidden')) openSettings();
  if (S.popupFor) openMemberPopup(curGuild(), S.popupFor.uid, null, S.popupFor.pos);
}

function selectChannel(cid) {
  S.channel = cid;
  S.unread.delete(cid);
  S.typing.forEach(clearTimeout); S.typing.clear(); renderTyping();
  renderSidebar(); renderRail(); renderMembers();
  if (!cid) {
    $('chan-name').textContent = '';
    $('messages').innerHTML = '';
    const msg = S.view === HOME ? 'No direct messages yet. Click someone in a server\'s member list to message them.'
      : 'This server has no channels.';
    $('messages').append(el('div', 'history-end', msg));
    renderComposer();
    return;
  }
  const dm = S.dms.get(cid);
  const name = dm ? '@' + dm.user.name : '# ' + (curGuild()?.channels.find(c => c.id === cid)?.name || '');
  $('chan-name').textContent = name;
  renderComposer();
  const st = chan(cid);
  if (!st.list.length && !st.complete) loadOlder(cid);
  renderMessages('bottom');
}

function renderComposer() {
  const g = curGuild();
  const canSend = S.channel != null && can(P.SEND, g);
  input.disabled = !canSend;
  const dm = S.dms.get(S.channel);
  input.placeholder = !S.channel ? '' : !canSend ? 'You do not have permission to send messages here'
    : dm ? 'Message @' + dm.user.name : 'Message #' + (g?.channels.find(c => c.id === S.channel)?.name || '');
  $('attach').classList.toggle('hidden', !canSend || !can(P.ATTACH, g));
}

function loadOlder(cid) {
  const c = chan(cid);
  if (c.loading || c.complete) return;
  c.loading = true;
  send(COP.HISTORY, [cid, c.list[0]?.id || 0, 50]);
}

function renderMessages(scroll) {
  const box = $('messages');
  if (!S.channel) return;
  const prevH = box.scrollHeight, prevTop = box.scrollTop;
  box.innerHTML = '';
  const c = chan(S.channel);
  if (c.complete) {
    const dm = S.dms.get(S.channel);
    box.append(el('div', 'history-end', dm ? `This is the beginning of your conversation with ${dm.user.name}.` : 'This is the beginning of the channel.'));
  }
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
  const g = curGuild();
  const grouped = prev && prev.author === m.author && (m.id - prev.id) / 4096 < 5 * 60 * 1000;
  const d = el('div', 'msg' + (grouped ? '' : ' head'));
  d.dataset.id = m.id; d.dataset.author = m.author;
  if (!grouped) {
    const name = S.users.get(m.author) ?? lookupUser(m.author);
    const av = el('div', 'avatar', initials(name));
    av.style.background = color(m.author);
    const meta = el('div', 'meta');
    const n = el('span', 'name', name);
    const c = nameColor(g, m.author);
    if (c) n.style.color = c;
    n.onclick = av.onclick = e => openMemberPopup(g, m.author, e);
    meta.append(n, el('span', 'time', fmtTime(m.id)));
    d.append(av, meta);
  }
  if (m.content) d.append(el('div', 'text', m.content));
  for (const a of m.atts) d.append(attachmentNode(attView(a)));
  if (m.author === S.me.id || (g && can(P.MANAGE_MESSAGES, g))) {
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

// ---------------------------------------------------------------- member popup
// Click a member (list, name or avatar): message them, edit their roles, kick.
function openMemberPopup(g, uid, ev, pos) {
  const pop = $('popup');
  pop.innerHTML = '';
  const name = S.users.get(uid) || '…';
  const head = el('div', 'pop-head');
  const av = el('span', 'mini-avatar big', initials(name));
  av.style.background = color(uid);
  const n = el('b', null, name);
  const c = nameColor(g, uid);
  if (c) n.style.color = c;
  head.append(av, n);
  if (g && uid === g.owner) head.append(el('span', 'muted', ' owner'));
  pop.append(head);

  if (uid !== S.me.id) {
    const b = el('button', null, 'Send message');
    b.onclick = () => {
      closePopup();
      const existing = [...S.dms.values()].find(d => d.user.id === uid);
      if (existing) selectView(HOME, existing.id);
      else { S.wantDm = uid; send(COP.OPEN_DM, [uid]); }
    };
    pop.append(b);
  }

  const m = g?.members.get(uid);
  if (g && m) {
    const myTop = rank(g);
    const canEditMember = can(P.MANAGE_ROLES, g) && uid !== g.owner && (uid === S.me.id || rank(g, uid) < myTop);
    const roles = sortedRoles(g).filter(r => r.id !== g.id);
    if (roles.length) {
      pop.append(el('h5', null, 'Roles'));
      for (const r of roles) {
        const has = m.roles.includes(r.id);
        const editable = canEditMember && r.position < myTop;
        if (!has && !editable) continue;
        const lab = el('label', 'role-check' + (editable ? '' : ' locked'));
        const cb = Object.assign(el('input'), { type: 'checkbox', checked: has, disabled: !editable });
        cb.onchange = () => {
          const next = cb.checked ? [...m.roles, r.id] : m.roles.filter(x => x !== r.id);
          send(COP.SET_MEMBER_ROLES, [g.id, uid, next]);
        };
        const dot = el('span', 'role-dot'); dot.style.background = r.color ? hexColor(r.color) : 'var(--muted)';
        lab.append(cb, dot, el('span', null, r.name));
        pop.append(lab);
      }
    }
    if (uid !== S.me.id && uid !== g.owner && can(P.KICK, g) && rank(g, uid) < myTop) {
      const k = el('button', 'danger', 'Kick from server');
      k.onclick = () => { if (confirm(`Kick ${name} from ${g.name}?`)) { send(COP.KICK, [g.id, uid]); closePopup(); } };
      pop.append(k);
    }
  }
  const p = pos || { x: ev.clientX, y: ev.clientY };
  S.popupFor = { uid, pos: p };
  pop.classList.remove('hidden');
  const r = pop.getBoundingClientRect();
  // Open beside the click point (left of it near the right edge) so the
  // menu never covers what was clicked.
  const left = p.x + 12 + r.width <= innerWidth - 8 ? p.x + 12 : p.x - r.width - 12;
  pop.style.left = Math.max(8, left) + 'px';
  pop.style.top = Math.max(8, Math.min(p.y - 20, innerHeight - r.height - 8)) + 'px';
  ev?.stopPropagation();
}
function closePopup() { $('popup').classList.add('hidden'); S.popupFor = null; }
document.addEventListener('click', e => { if (!$('popup').contains(e.target)) closePopup(); });
document.addEventListener('keydown', e => { if (e.key === 'Escape') { closePopup(); closeModal(); } });

// ---------------------------------------------------------------- server settings
function openSettings() {
  const g = curGuild(); if (!g) return;
  const body = $('modal').querySelector('.modal-body');
  const scrollTop = body.scrollTop;
  body.innerHTML = '';
  const close = el('a', 'modal-close', '✕'); close.onclick = closeModal;
  body.append(close, el('h2', null, g.name));
  const inv = el('p', 'muted', 'Invite code: '); inv.append(el('code', null, g.invite));
  body.append(inv);

  const myTop = rank(g);
  const manage = can(P.MANAGE_ROLES, g);
  body.append(el('h3', null, 'Roles'));
  if (!manage) body.append(el('p', 'muted', 'You can view roles but not change them.'));
  const roles = sortedRoles(g);
  const maxPos = roles.length - 1;
  for (const r of roles) {
    const isEveryone = r.id === g.id;
    const editable = manage && r.position < myTop;
    const card = el('div', 'role-card' + (editable ? '' : ' locked'));
    card.dataset.role = r.name;
    const row = el('div', 'role-row');
    const name = Object.assign(el('input'), { value: r.name, disabled: !editable || isEveryone, maxLength: 32 });
    const col = Object.assign(el('input'), { type: 'color', value: hexColor(r.color), disabled: !editable || isEveryone });
    row.append(col, name);
    if (!isEveryone && editable) {
      const up = el('button', 'secondary small', '▲'); up.title = 'Move up';
      up.disabled = r.position + 1 >= myTop || r.position >= maxPos;
      up.onclick = () => saveRole(g, r, { position: r.position + 1 });
      const down = el('button', 'secondary small', '▼'); down.title = 'Move down';
      down.disabled = r.position <= 1;
      down.onclick = () => saveRole(g, r, { position: r.position - 1 });
      const del = el('button', 'danger small', 'Delete');
      del.onclick = () => { if (confirm(`Delete role ${r.name}?`)) send(COP.DELETE_ROLE, [g.id, r.id]); };
      row.append(up, down, del);
    }
    card.append(row);
    const grid = el('div', 'perm-grid');
    const boxes = [];
    for (const [bit, label] of PERM_LABELS) {
      const lab = el('label');
      // You can't grant what you don't have (but can remove it).
      const has = (r.perms & bit) !== 0;
      const cb = Object.assign(el('input'), { type: 'checkbox', checked: has, disabled: !editable || (!has && !can(bit, g)) });
      boxes.push([bit, cb]);
      lab.append(cb, el('span', null, label));
      grid.append(lab);
    }
    card.append(grid);
    if (editable) {
      const save = el('button', 'small', 'Save');
      save.onclick = () => {
        let p = 0; for (const [bit, cb] of boxes) if (cb.checked) p |= bit;
        saveRole(g, r, { name: name.value, color: parseInt(col.value.slice(1), 16), perms: p });
      };
      card.append(save);
    }
    body.append(card);
  }
  if (manage) {
    const add = el('button', null, '+ Create role');
    add.onclick = () => {
      const n = prompt('Role name'); if (!n) return;
      send(COP.CREATE_ROLE, [g.id, n, 0x99aab5, (P.SEND | P.ATTACH) & perms(g)]);
    };
    body.append(add);
  }
  if (g.owner !== S.me.id) {
    body.append(el('h3', null, 'Leave'));
    const leave = el('button', 'danger', 'Leave server');
    leave.onclick = () => { if (confirm(`Leave ${g.name}?`)) { S.leaving = g.id; send(COP.KICK, [g.id, S.me.id]); } };
    body.append(leave);
  }
  $('modal').classList.remove('hidden');
  body.scrollTop = scrollTop;
}

function saveRole(g, r, { name = r.name, color: c = r.color, perms: p = r.perms, position = r.position }) {
  send(COP.UPDATE_ROLE, [g.id, r.id, name, c, p, position]);
}
function closeModal() { $('modal').classList.add('hidden'); }
$('modal').addEventListener('click', e => { if (e.target === $('modal')) closeModal(); });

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
  if (!S.channel || input.disabled || (!content && !S.attachments.length)) return;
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
  if (!S.channel || input.disabled || !can(P.ATTACH, curGuild())) { toast('You can\'t attach images here'); return; }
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
window.addEventListener('error', e => console.error('uncaught', e.message));
if (S.token) connect(); else showLogin();
