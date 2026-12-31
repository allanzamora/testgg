
'use strict';
const http = require('http'), crypto = require('crypto'), fs = require('fs'), path = require('path');
const PORT = +process.env.PORT || 8080, MAX_PLAYERS = 40, MAX_TOTAL = 400, GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
const MAX_HIT = 2000000, HITS_PER_SEC = 15, STATE_PER_SEC = 25, IDLE_MS = 45000, ARENA_R = 68, WORLD_LIM = 600, PVP_ROOM = 'pvp';
const clients = new Map(); let nextId = 1;

const server = http.createServer(function (req, res) {
  if (String(req.url || '').indexOf('/unsub') === 0) { try { mailUnsub(req, res); } catch (e) { res.writeHead(500); res.end('error'); } return; }
  if (String(req.url || '').indexOf('/admin') === 0) { try { adHttp(req, res); } catch (e) { res.writeHead(500, { 'Content-Type': 'text/plain' }); res.end('admin error: ' + e.message); } return; }
  res.writeHead(200, { 'Content-Type': 'text/plain', 'Access-Control-Allow-Origin': '*' });
  res.end('RanCraft PvP server OK - players online: ' + clients.size + '\n');
});

/* ---------- minimal RFC 6455 WebSocket ---------- */
function frame(str) {
  const p = Buffer.from(str), n = p.length; let h;
  if (n < 126) h = Buffer.from([0x81, n]); else if (n < 65536) h = Buffer.from([0x81, 126, n >> 8, n & 255]);
  else { h = Buffer.alloc(10); h[0] = 0x81; h[1] = 127; h.writeUInt32BE(0, 2); h.writeUInt32BE(n, 6); }
  return Buffer.concat([h, p]);
}
function send(c, obj) { if (c.sock.destroyed || !c.open) return; try { c.sock.write(frame(JSON.stringify(obj))); } catch (e) {} }
function broadcast(obj, except, room) { if (room !== undefined && String(room).indexOf('x_') === 0) return; const f = frame(JSON.stringify(obj)); clients.forEach(function (c) { if (c !== except && c.joined && c.open && !c.sock.destroyed && (room === undefined || c.room === room)) { try { c.sock.write(f); } catch (e) {} } }); }
function parse(c, chunk) {
  c.buf = Buffer.concat([c.buf, chunk]);
  if (c.buf.length > 200000) { c.sock.destroy(); return; }
  for (;;) {
    const b = c.buf; if (b.length < 2) return;
    const op = b[0] & 15, fin = (b[0] & 128) !== 0, masked = (b[1] & 128) !== 0; let len = b[1] & 127, off = 2;
    if (len === 126) { if (b.length < 4) return; len = b.readUInt16BE(2); off = 4; }
    else if (len === 127) { if (b.length < 10) return; len = b.readUInt32BE(6); off = 10; }
    if (len > 16384) { c.sock.destroy(); return; }
    if (b.length < off + (masked ? 4 : 0) + len) return;
    let payload;
    if (masked) { const m = b.slice(off, off + 4); payload = Buffer.from(b.slice(off + 4, off + 4 + len)); for (let i = 0; i < len; i++) payload[i] ^= m[i & 3]; off += 4; }
    else payload = b.slice(off, off + len);
    c.buf = b.slice(off + len);
    if (op === 8) { c.sock.end(); return; }
    if (op === 9) { try { c.sock.write(Buffer.concat([Buffer.from([0x8a, payload.length]), payload])); } catch (e) {} continue; }
    if (op === 1 || op === 0) {
      c.frag = op === 1 ? [payload] : (c.frag || []).concat([payload]);
      if (fin) { const txt = Buffer.concat(c.frag).toString('utf8'); c.frag = null; onMessage(c, txt); }
    }
  }
}
server.on('upgrade', function (req, sock) {
  const key = req.headers['sec-websocket-key'];
  if (!key || clients.size >= MAX_TOTAL + 20) { sock.destroy(); return; }
  sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + crypto.createHash('sha1').update(key + GUID).digest('base64') + '\r\n\r\n');
  sock.setNoDelay(true);
  const c = { id: nextId++, sock: sock, buf: Buffer.alloc(0), open: true, joined: false, last: Date.now(), kills: 0, deaths: 0, hits: [], states: [], x: 0, z: 0, ry: 0, hp: 1, mh: 1, mv: 0, name: '', lvl: 1, ip: adClientIp(req, sock) };
  clients.set(c.id, c);
  if (adIpBanned(c.ip)) { send(c, { t: 'ban', msg: 'This device / network has been banned. Contact the game admin if you think this is a mistake.' }); setTimeout(function () { try { sock.end(); } catch (e) {} }, 400); }
  sock.on('data', function (d) { parse(c, d); });
  sock.on('close', function () { drop(c); }); sock.on('error', function () { drop(c); });
});
function drop(c) { if (!c.open) return; try { adSeen(c); } catch (e) {} try { if (c.joined && c.room === SV_ROOM) svDropLeave(c); } catch (e) {} c.open = false; clients.delete(c.id); try { socialDrop(c); } catch (e) {} if (c.joined) broadcast({ t: 'l', id: c.id }, c, c.room); }

/* ---------- game messages ---------- */
function num(v, lo, hi, d) { v = +v; return isFinite(v) ? Math.min(hi, Math.max(lo, v)) : d; }
function rate(arr, perSec) { const now = Date.now(); while (arr.length && now - arr[0] > 1000) arr.shift(); if (arr.length >= perSec) return false; arr.push(now); return true; }
function pub(c) { return { id: c.id, name: c.name, lvl: c.lvl, look: c.look, eq: c.eq, cw: c.cw, x: c.x, z: c.z, ry: c.ry, hp: c.hp, mh: c.mh, k: c.kills, d: c.deaths }; }
/* ---- Slayers (server side): one player-like Lv 150 mob per map. The server picks the spot and the 1-hour respawn clock, so every player sees the same one ---- */
const SL_FILE = path.join(process.env.DATA_DIR || __dirname, 'slayer_state' + (process.env.SERVER_ID ? '_' + process.env.SERVER_ID : '') + '.json'), SL_WAIT = 3600000;
let sly = {}; try { sly = JSON.parse(fs.readFileSync(SL_FILE, 'utf8')) || {}; } catch (e) {}
let slyFbT = null;
function slySave() {
  try { fs.writeFileSync(SL_FILE, JSON.stringify(sly)); } catch (e) {}
  if (slyFbT) return; slyFbT = setTimeout(function () { slyFbT = null; fbReq('PUT', sly, function (err) { if (err) console.log('[slayer] Firebase save failed: ' + err.message); }, '/slayer' + (process.env.SERVER_ID ? '_' + String(process.env.SERVER_ID).replace(/[^a-z0-9]/gi, '') : '') + '.json'); }, 1500);
}
setTimeout(function () { fbReq('GET', undefined, function (err, d) { if (err || !d || typeof d !== 'object') return; Object.keys(d).forEach(function (k) { const o = d[k]; if (o && (!sly[k] || (o.n | 0) > (sly[k].n | 0) || ((o.n | 0) === (sly[k].n | 0) && (o.until | 0) > (sly[k].until | 0)))) sly[k] = o; }); try { fs.writeFileSync(SL_FILE, JSON.stringify(sly)); } catch (e) {} }, '/slayer' + (process.env.SERVER_ID ? '_' + String(process.env.SERVER_ID).replace(/[^a-z0-9]/gi, '') : '') + '.json'); }, 1500);
function slyPlace(s) { const a = Math.random() * Math.PI * 2, r = s.r0 + Math.random() * Math.max(1, s.r1 - s.r0); s.x = +(Math.cos(a) * r).toFixed(1); s.z = +(Math.sin(a) * r).toFixed(1); }
function slyGet(map, r0, r1) {
  let s = sly[map], now = Date.now();
  if (!s) { s = sly[map] = { n: 1, x: 0, z: 0, until: 0, r0: Math.max(0, Math.min(2500, +r0 || 20)), r1: Math.max(1, Math.min(2500, +r1 || 100)) }; if (s.r1 < s.r0) s.r1 = s.r0 + 1; slyPlace(s); slySave(); }
  else if (s.until && now >= s.until) { s.n++; s.until = 0; slyPlace(s); slySave(); }
  return s;
}
function slyMsg(map, s) { const o = { t: 'sl', map: map, n: s.n, x: s.x, z: s.z, a: s.until ? 0 : 1, w: s.until ? Math.max(0, s.until - Date.now()) : 0 }; if (!s.until && s.lt && Date.now() - s.lt < 15000) { o.h = s.hp; o.lx = s.lx; o.lz = s.lz; } return o; }     // h/lx/lz: live HP + position while someone is fighting it (late joiners see the real fight)
function slyNote(room, arr) { const s = sly[room]; if (!s || s.until || !Array.isArray(arr)) return; for (let i = 0; i < arr.length; i++) { const r = arr[i]; if (Array.isArray(r) && r[0] === 'sly#' + s.n) { s.hp = Math.max(0, +r[4] || 0); s.lx = +r[1] || 0; s.lz = +r[2] || 0; s.lt = Date.now(); } } }
setInterval(function () { try { const now = Date.now(); Object.keys(sly).forEach(function (map) { const s = sly[map]; if (s.until && now >= s.until && inRoom(map).length) { const s2 = slyGet(map); broadcast(slyMsg(map, s2), null, map); } }); } catch (e) { console.log('slayer error', e); } }, 3000);
const roomDead = new Map();   // room -> Map(mobId -> respawn-at ms): shared mob kills so everyone in a map sees the same mobs
const roomLoot = new Map();   // room -> Map(lid -> {lid,it,x,z,at}) items dropped by dead players (first come, first served)
let lootSeq = 0; const LOOT_MS = 180000;
function lootList(room) { const m = roomLoot.get(room), now = Date.now(), out = []; if (m) m.forEach(function (l, k) { if (now - l.at > LOOT_MS) m.delete(k); else out.push({ lid: l.lid, it: l.it, x: l.x, z: l.z }); }); return out; }
function lootItem(it) { if (!it || typeof it.b !== 'string') return null; const r = (Array.isArray(it.r) ? it.r : []).slice(0, 12).filter(function (q) { return Array.isArray(q) && /^[a-z]{2,8}$/.test(String(q[0])) && isFinite(q[1]); }).map(function (q) { return [String(q[0]), +q[1]]; }); return { b: it.b.replace(/[^A-Za-z0-9_~-]/g, '').slice(0, 40), r: r, u: Math.max(0, Math.min(200, it.u | 0)), s: Math.max(0, Math.min(5, it.s | 0)), m: Math.max(1, Math.min(1024, it.m | 0)), c: lootCu(it.c), q: Math.max(1, Math.min(999, it.q | 0 || 1)) }; }
function lootCu(o) { if (!o || typeof o !== 'object') return null; const r = {}; let n = 0; Object.keys(o).forEach(function (k) { if (n < 8 && /^[a-z]{2,8}$/.test(k) && isFinite(o[k]) && o[k] > 0 && o[k] < 1e7) { r[k] = +o[k]; n++; } }); return n ? r : null; }
setInterval(function () { const now = Date.now(); roomLoot.forEach(function (m, room) { m.forEach(function (l, k) { if (now - l.at > LOOT_MS) { m.delete(k); broadcast({ t: 'lx', lid: k }, undefined, room); } }); }); }, 15000);
function deadList(room) { const d = roomDead.get(room), now = Date.now(), out = []; if (d) d.forEach(function (at, k) { if (at <= now) d.delete(k); else out.push([k, Math.round((at - now) / 1000)]); }); return out; }
function inRoom(room) { return Array.from(clients.values()).filter(function (c) { return c.joined && c.open && c.room === room; }); }
function roomOf(m) { const r = String((m && m.map) || PVP_ROOM).replace(/[^A-Za-z0-9_]/g, '').slice(0, 24); return r || PVP_ROOM; }
function isArena(room) { return /^pvp[2-5]?$/.test(room); }
function lim(c) { return isArena(c.room) ? ARENA_R : WORLD_LIM; }
function top(room) { return inRoom(room || PVP_ROOM).sort(function (a, b) { return b.kills - a.kills || a.deaths - b.deaths; }).slice(0, 5).map(function (c) { return [c.name, c.kills, c.deaths]; }); }
function small(o) { try { const s = JSON.stringify(o); return s.length < 3000 ? o : {}; } catch (e) { return {}; } }

/* ====================== PARTY + GUILD ====================== */
const PARTY_MAX = 5, GUILD_MAX = 50, GUILD_MAX_LV = [30, 35, 40, 45, 50], GUILD_NEED = [110000, 125000, 150000, 175000, 200000], GUILD_QXP = { C: 20, B: 50, A: 70, S: 100 }, GUILD_QDAY = 5, GUILD_WAR_XP = 1000, GH_ROOM = 'guildhall', GFILE = path.join(process.env.DATA_DIR || __dirname, 'guilds.json');
const parties = new Map(); let nextParty = 1;
const guilds = new Map(), userGuild = new Map(); let nextGuild = 1;
try { const j = JSON.parse(fs.readFileSync(GFILE, 'utf8')); (j.guilds || []).forEach(function (g) { g.members = new Map(Object.entries(g.members || {})); guilds.set(g.id, g); g.members.forEach(function (m, u) { userGuild.set(u, g.id); }); nextGuild = Math.max(nextGuild, g.id + 1); }); } catch (e) {}
/* ---- persistence: Firebase Realtime Database (REST) + local file fallback ----
   env FIREBASE_DB_URL (default = the game's database), FIREBASE_SECRET (database secret, needed if your rules are not public for /moviex_guilds) */
const FB_URL = String(process.env.FIREBASE_DB_URL || 'https://html-codes-encrytper.firebaseio.com').replace(/\/+$/, ''), FB_SECRET = process.env.FIREBASE_SECRET || '', FB_PATH = '/moviex_guilds.json';
let fbLoaded = false, saveTimer = null, fbDirty = false;
function fbReq(method, body, cb, pth) {
  let u; try { u = new URL(FB_URL + (pth || FB_PATH) + (FB_SECRET ? ((pth || '').indexOf('?') >= 0 ? '&' : '?') + 'auth=' + encodeURIComponent(FB_SECRET) : '')); } catch (e) { return cb(e); }
  const mod = u.protocol === 'http:' ? http : require('https'), data = body === undefined ? null : JSON.stringify(body);
  const rq = mod.request(u, { method: method, headers: data ? { 'Content-Type': 'application/json', 'Content-Length': Buffer.byteLength(data) } : {}, timeout: 10000 }, function (rs) {
    let buf = ''; rs.on('data', function (d) { buf += d; }); rs.on('end', function () { if (rs.statusCode >= 200 && rs.statusCode < 300) { try { cb(null, buf ? JSON.parse(buf) : null); } catch (e) { cb(e); } } else cb(new Error('HTTP ' + rs.statusCode + ' ' + buf.slice(0, 120))); });
  });
  rq.on('error', cb); rq.on('timeout', function () { rq.destroy(new Error('timeout')); }); if (data) rq.write(data); rq.end();
}
function packGuilds() { const out = {}; guilds.forEach(function (g) { out[g.id] = Object.assign({}, g, { members: Object.fromEntries(g.members) }); }); return out; }
function loadFromObj(obj) { Object.values(obj || {}).forEach(function (g) { if (!g || !g.id || guilds.has(g.id)) return; g.members = new Map(Object.entries(g.members || {})); if (!g.members.size) return; guilds.set(g.id, g); g.members.forEach(function (mm, u) { userGuild.set(u, g.id); }); nextGuild = Math.max(nextGuild, g.id + 1); }); }
function fbLoad() {
  fbReq('GET', undefined, function (err, data) {
    if (err) { console.log('[guilds] Firebase load failed (' + err.message + '), retrying in 30s'); setTimeout(fbLoad, 30000); return; }
    loadFromObj(data); fbLoaded = true; console.log('[guilds] loaded from Firebase: ' + guilds.size + ' guild(s)'); if (fbDirty) saveGuilds();
  });
}
function saveGuilds() {
  clearTimeout(saveTimer);
  saveTimer = setTimeout(function () {
    try { fs.writeFileSync(GFILE, JSON.stringify({ guilds: Array.from(guilds.values()).map(function (g) { return Object.assign({}, g, { members: Object.fromEntries(g.members) }); }) })); } catch (e) {}
    if (!fbLoaded) { fbDirty = true; return; }
    fbReq('PUT', packGuilds(), function (err) { if (err) console.log('[guilds] Firebase save failed: ' + err.message); });
  }, 800);
}
fbLoad();
function say(c, msg) { send(c, { t: 'sm', msg: msg }); }
function clean(sx, n) { return String(sx || '').replace(/[<>&]/g, '').trim().slice(0, n); }
/* ---- party ---- */
function partyMembers(pa) { return pa.members.map(function (id) { return clients.get(id); }).filter(function (x) { return x && x.open; }); }
function partySend(pa, obj) { partyMembers(pa).forEach(function (x) { send(x, obj); }); }
function partyState(pa) {
  partySend(pa, { t: 'ps', lead: pa.leader, m: partyMembers(pa).map(function (x) { return { id: x.id, n: x.name, l: x.lvl, hp: Math.round(x.hp || 0), mh: Math.round(x.mh || 1), map: x.room }; }) });
}
function partyLeave(c, why) {
  const pa = parties.get(c.party); if (!pa) return; c.party = 0;
  pa.members = pa.members.filter(function (id) { return id !== c.id; });
  send(c, { t: 'ps', lead: 0, m: [], why: why || 'left' });
  if (pa.members.length < 2) { pa.members.forEach(function (id) { const x = clients.get(id); if (x) { x.party = 0; send(x, { t: 'ps', lead: 0, m: [], why: 'disbanded' }); } }); parties.delete(pa.id); return; }
  if (pa.leader === c.id) pa.leader = pa.members[0];
  partyState(pa);
}
function partyJoin(c, pa) { pa.members.push(c.id); c.party = pa.id; partyState(pa); }
setInterval(function () { parties.forEach(partyState); }, 2000);
/* ---- guild ---- */
function guildMax(g) { return GUILD_MAX_LV[Math.min(5, g.lv || 1) - 1]; }
/* ---- guild treasury (Treasurer Demon Suan): guild gold goes here; members split it once a month (claim on the 1st, Philippine time) ---- */
const GQ_GOLD = { C: 50000, B: 100000, A: 250000, S: 600000 }, GW_WIN_GOLD = 10000000, GW_LOSE_GOLD = 2000000;
function phNow() { return new Date(Date.now() + 8 * 3600000); }
function monthKey() { const d = phNow(); return d.getUTCFullYear() * 100 + d.getUTCMonth() + 1; }
function isFirstDay() { return phNow().getUTCDate() === 1; }
function treasuryAdd(g, n) { g.tr = Math.max(0, Math.floor(Number(g.tr) || 0) + Math.floor(n)); saveGuilds(); }
const TREAS_KICK = 0.01;                 // Guild Master kickback: 1% of the treasury goes to the guild master FIRST, the rest is split between ALL members (master included)
function treasuryState(g, uid) {          // Treasurer Demon Suan: only the guild LEADER can withdraw; the gold is split equally and lands in every member's Personal Locker
  const tr = Math.floor(Number(g.tr) || 0), n = Math.max(1, g.members.size), kick = Math.floor(tr * TREAS_KICK);
  return { t: 'gtv', tr: tr, n: n, kick: kick, share: Math.floor((tr - kick) / n), lead: g.leader === uid };
}
function treasuryClaim(c, g) {            // leader withdraws everything: each member's share waits in the member record until he opens the game (glc)
  if (g.leader !== c.uid) { send(c, { t: 'gtc', ok: 0, msg: 'Only the guild leader can withdraw the treasury.' }); return; }
  const tr = Math.floor(Number(g.tr) || 0), n = Math.max(1, g.members.size), kick = Math.floor(tr * TREAS_KICK), share = Math.floor((tr - kick) / n);
  if (share <= 0) { send(c, { t: 'gtc', ok: 0, msg: 'The treasury is empty.' }); return; }
  g.members.forEach(function (mm, u) { mm.lg = Math.floor(Number(mm.lg) || 0) + share + (u === g.leader ? kick : 0); }); g.tr = tr - share * n - kick; saveGuilds();
  guildOnline(g).forEach(function (x) { send(x, { t: 'gtl' }); say(x, '💰 ' + c.name + ' withdrew the guild treasury: ' + share.toLocaleString() + ' gold for every member' + (kick ? ' (the Guild Master also got a ' + kick.toLocaleString() + ' gold kickback)' : '') + ', sent to your Personal Locker Keeper.'); });
  send(c, { t: 'gtc', ok: 1, gold: share * n + kick, share: share, kick: kick }); send(c, treasuryState(g, c.uid));
}
function lockerGoldClaim(c) {              // pull the gold shared to this member into his client (zeroed first, so it can not be taken twice)
  const gid = c.uid && userGuild.get(c.uid), g = gid && guilds.get(gid), mm = g && g.members.get(c.uid), n = mm ? Math.floor(Number(mm.lg) || 0) : 0;
  if (n > 0) { mm.lg = 0; saveGuilds(); send(c, { t: 'glc', gold: n }); }
}
function guildAddXp(g, n, why) {         // guild EXP: Lv1 10,000 / Lv2 25,000 / Lv3 50,000 / Lv4 75,000 -> next level (Lv5 is the top: max 50 members)
  g.lv = g.lv || 1; g.xp = (g.xp | 0) + n; let up = 0;
  while (g.lv < 5 && g.xp >= GUILD_NEED[g.lv - 1]) { g.xp -= GUILD_NEED[g.lv - 1]; g.lv++; up++; }
  if (g.lv >= 5) g.xp = Math.min(g.xp, GUILD_NEED[4]);
  saveGuilds(); guildPush(g);
  if (up) guildOnline(g).forEach(function (x) { say(x, '🏰 Your guild reached Level ' + g.lv + '! Max members: ' + guildMax(g) + '.'); });
}
/* GUILD PET (Croczilla look): bought once by the guild master for 20,000,000 gold, grows from Lv 1 to 50 when guild mates feed it equipment.
   EXP to go from level L to L+1 = 10,000 + 5,000 x (L-1)  (Lv1->2 10k, Lv2->3 15k ...). Gear from the NPC merchant feeds 1 EXP, any other gear feeds 3 EXP. The pet fights for every member in Guild Defence and Guild War (the phone does the fighting). */
const GPET_MAX = 50, GPET_PRICE = 20000000;
function gpNeed(L) { return L >= GPET_MAX ? 0 : 10000 + 5000 * (Math.max(1, L) - 1); }
function gpBuy(c, g) {
  if (g.leader !== c.uid) return send(c, { t: 'gpb', ok: 0, msg: 'Only the guild master can buy the Guild Pet.' });
  if (g.pet) return send(c, { t: 'gpb', ok: 0, msg: 'Your guild already has a Guild Pet.' });
  g.pet = { lv: 1, xp: 0, by: c.name, t: Date.now() }; saveGuilds(); guildPush(g);
  console.log('[gpet] ' + g.name + ' bought the guild pet'); send(c, { t: 'gpb', ok: 1, price: GPET_PRICE });
  guildOnline(g).forEach(function (x) { say(x, '🐊 ' + c.name + ' bought the Guild Pet for the guild! Feed it equipment in the Guild Hall.'); });
}
function gpFeed(c, g, m) {
  const no = function (msg) { send(c, { t: 'gpf', ok: 0, msg: msg }); }, now = Date.now(); if (!g.pet) return no('Your guild has no Guild Pet yet.');
  if (now - (c.gpfT || 0) < 700) return no('Please wait a moment.'); c.gpfT = now;
  const a = Math.max(0, Math.min(300, m.a | 0)), b = Math.max(0, Math.min(300, m.b | 0)), gain = a + 3 * b; if (!gain) return no('Nothing to feed.');
  if (g.pet.lv >= GPET_MAX) return no('The Guild Pet is already at the maximum level (' + GPET_MAX + ').');
  g.pet.xp = (g.pet.xp | 0) + gain; let up = 0;
  while (g.pet.lv < GPET_MAX && g.pet.xp >= gpNeed(g.pet.lv)) { g.pet.xp -= gpNeed(g.pet.lv); g.pet.lv++; up++; }
  if (g.pet.lv >= GPET_MAX) g.pet.xp = 0;
  const mm = g.members.get(c.uid); if (mm) mm.pf = (mm.pf | 0) + gain;
  saveGuilds(); guildPush(g); send(c, { t: 'gpf', ok: 1, gain: gain, lv: g.pet.lv, up: up });
  if (up) guildOnline(g).forEach(function (x) { say(x, '🐊 The Guild Pet reached Level ' + g.pet.lv + '! (fed by ' + c.name + ')'); });
}
function guildView(g) {
  return { id: g.id, name: g.name, desc: g.desc, leader: g.leader, lv: g.lv || 1, xp: g.xp | 0, need: GUILD_NEED[(g.lv || 1) - 1], tr: Math.floor(Number(g.tr) || 0), max: guildMax(g), ml: g.ml || 1, mr: g.mr | 0, pet: g.pet ? { lv: g.pet.lv | 0, xp: g.pet.xp | 0, need: gpNeed(g.pet.lv | 0) } : null, members: Array.from(g.members.entries()).map(function (e) { let on = false; clients.forEach(function (c) { if (c.uid === e[0] && c.open && c.joined) on = true; }); return { u: e[0], n: e[1].n, l: e[1].l, on: on, r: e[0] === g.leader ? 'leader' : 'member' }; }) };
}
function guildOnline(g) { const out = []; clients.forEach(function (c) { if (c.uid && g.members.has(c.uid) && c.open && c.joined) out.push(c); }); return out; }
function guildPush(g) { const v = guildView(g); guildOnline(g).forEach(function (c) { send(c, { t: 'gok', g: v }); }); }
function guildLeave(uid, g) {
  g.members.delete(uid); userGuild.delete(uid);
  if (!g.members.size) { guilds.delete(g.id); }
  else if (g.leader === uid) g.leader = g.members.keys().next().value;
  saveGuilds();
}
function socialJoined(c, first) {
  const gid = c.uid && userGuild.get(c.uid), g = gid && guilds.get(gid);
  if (g) { const mm = g.members.get(c.uid); if (mm) { mm.n = c.name; mm.l = c.lvl; if ((mm.lg | 0) > 0) send(c, { t: 'gtl' }); } send(c, { t: 'gok', g: guildView(g) }); if (first) guildOnline(g).forEach(function (x) { if (x !== c) say(x, '🏰 ' + c.name + ' is online.'); }); }
  else send(c, { t: 'gok', g: null });
}
function socialDrop(c) { if (c.party) partyLeave(c, 'offline'); }


/* ====================== GUILD WAR ======================
   Every Saturday, Monday and Tuesday 8:00 PM - 8:30 PM PH time (UTC+8 = 12:00-12:30 UTC). Only guild members can enter room 'guildwar'.
   One flag in the middle: stand near it and press "Capture the Flag" (hold 10 s). Only one capturer at a time; if the capturer
   is killed (or leaves) the capture stops and anyone may start again. The guild that owns the flag when time is up wins:
   every member gets 1 Dragon Key (claimed by the client the next time it is online). Test: env GW_OFFSET_MS shifts the server clock. */
const GW_ROOM = 'guildwar', GW_START_UTC_H = 12, GW_LEN = 30 * 60000, GW_CAP_MS = 10000, GW_CAP_R = 8, GW_OFFSET = +process.env.GW_OFFSET_MS || 0, WEEK = 7 * 86400000;
const gw = { part: new Map(), on: false, endAt: 0, wk: 0, owner: 0, ownerName: '', cap: null, sent: {}, lastSt: '' };
function gwNow() { return Date.now() + GW_OFFSET; }
const GW_DAYS = [6, 1, 2];   // Saturday, Monday, Tuesday (PH date = UTC date at 12:00 UTC, because 8 PM PH = 12:00 UTC)
function gwStarts(now) { const d = new Date(now), out = []; for (let i = -8; i <= 8; i++) { const t = Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate() + i, GW_START_UTC_H, 0, 0); if (GW_DAYS.indexOf(new Date(t).getUTCDay()) >= 0) out.push(t); } return out; }
function gwLastStart(now) { const a = gwStarts(now).filter(function (t) { return t <= now; }); return a[a.length - 1]; }
function gwNextStart(now) { return gwStarts(now).filter(function (t) { return t > now; })[0]; }
function gwGuildOf(c) { const gid = c.uid && userGuild.get(c.uid); return gid ? guilds.get(gid) : null; }
function gwNotify(k, left) { clients.forEach(function (c) { if (c.open && c.joined && gwGuildOf(c)) send(c, { t: 'gwn', k: k, left: left }); }); }
function gwInfoFor(c) { return { t: 'gwi', on: gw.on, left: gw.on ? Math.max(0, gw.endAt - gwNow()) : 0 }; }
function gwState() {
  const cp = gw.cap, cc = cp && clients.get(cp.id), g = cp && guilds.get(cp.gid);
  return { t: 'gws', left: gw.on ? Math.max(0, gw.endAt - gwNow()) : 0, own: gw.ownerName, cap: cp && cc ? { id: cc.id, n: cc.name, g: g ? g.name : '?', p: Math.min(1, (Date.now() - cp.at) / GW_CAP_MS) } : null };
}
function gwBroadcastState(force) { const st = gwState(), k = JSON.stringify([st.own, st.cap && st.cap.id, st.cap && Math.round(st.cap.p * 10), Math.round(st.left / 1000)]); if (!force && k === gw.lastSt) return; gw.lastSt = k; broadcast(st, undefined, GW_ROOM); }
function gwAnnounce(msg) { inRoom(GW_ROOM).forEach(function (c) { say(c, msg); }); }
function gwCapCancel(why) { if (!gw.cap) return; gw.cap = null; if (why) gwAnnounce('🚩 ' + why); gwBroadcastState(true); }
function gwEnd() {
  gw.on = false; gw.endedAt = Date.now(); const g = gw.owner && guilds.get(gw.owner), name = g ? g.name : '';
  gw.cap = null;
  if (g) { try { guildAddXp(g, GUILD_WAR_XP, 'war'); } catch (e) {} }
  if (g) { try {                                  // guild gold: winner 10M, every other guild that entered the arena 2M
    treasuryAdd(g, GW_WIN_GOLD); guildOnline(g).forEach(function (x) { say(x, '💰 Your guild earned ' + GW_WIN_GOLD.toLocaleString() + ' gold for winning the Guild War (Treasurer Demon Suan).'); });
    const seen = new Set(); gw.part.forEach(function (gid) { if (gid === g.id || seen.has(gid)) return; seen.add(gid); const lg = guilds.get(gid); if (lg) { treasuryAdd(lg, GW_LOSE_GOLD); guildOnline(lg).forEach(function (x) { say(x, '💰 Your guild earned ' + GW_LOSE_GOLD.toLocaleString() + ' gold from the Guild War (Treasurer Demon Suan).'); }); } });
  } catch (e) {} }
  if (g) {                                     // only players who ENTERED the arena get rewards: winner guild = 8 White Angel Fragments, every other guild = 3 White Angel Fragments
    gw.part.forEach(function (gid, uid) { const pg = guilds.get(gid), mm = pg && pg.members.get(uid); if (!mm) return; mm.wf = (mm.wf | 0) + (gid === g.id ? 8 : 3); });
    saveGuilds(); clients.forEach(function (x) { if (x.open && x.uid && gw.part.has(x.uid)) gwSendKeys(x); });
  }
  broadcast({ t: 'gwe', win: name }, undefined, GW_ROOM);
  clients.forEach(function (c) { if (c.open && c.joined && c.room !== GW_ROOM) say(c, name ? '🏰 Guild War is over! Winner: ' + name + '.' : '🏰 Guild War is over. Nobody captured the flag.'); });
  console.log('[guildwar] ended, winner: ' + (name || 'none'));
}
function gwStart(last) { gw.on = true; gw.part = new Map(); gw.wk = last; gw.endAt = last + GW_LEN; gw.owner = 0; gw.ownerName = ''; gw.cap = null; gw.lastSt = ''; gwNotify('start', Math.max(0, gw.endAt - gwNow())); console.log('[guildwar] started'); }
function gwSendKeys(c) { const g = gwGuildOf(c), mm = g && g.members.get(c.uid); if (mm && (mm.gk > 0 || mm.gf > 0 || mm.wf > 0)) send(c, { t: 'gwk', n: mm.gk | 0, f: mm.gf | 0, w: mm.wf | 0 }); }
function gwTick() {
  const now = gwNow(), last = gwLastStart(now), next = gwNextStart(now);
  if (!gw.on && now >= last && now < last + GW_LEN && gw.wk !== last) gwStart(last);
  if (gw.on && now >= gw.endAt) gwEnd();
  [['10', 600000], ['5', 300000]].forEach(function (a) { const key = next + ':' + a[0]; if (now >= next - a[1] && now < next - a[1] + 60000 && !gw.sent[key]) { gw.sent[key] = 1; gwNotify(a[0], next - now); } });
  if (gw.on && gw.cap) {
    const cc = clients.get(gw.cap.id);
    if (!cc || !cc.open || cc.room !== GW_ROOM) gwCapCancel('The flag capture was interrupted.');
    else if ((cc.deadAt || 0) >= gw.cap.at || cc.hp <= 0) gwCapCancel(cc.name + ' was defeated! The flag can be captured again.');
    else if (Math.hypot(cc.x, cc.z) > GW_CAP_R + 2) gwCapCancel(cc.name + ' left the flag. The flag can be captured again.');
    else if (Date.now() - gw.cap.at >= GW_CAP_MS) { const g = guilds.get(gw.cap.gid); if (g) { gw.owner = g.id; gw.ownerName = g.name; gwAnnounce('🚩 ' + g.name + ' captured the flag!'); { const wo = { t: 'ch', c: 'sys', n: '', msg: 'Guild War: ' + g.name + ' captured the flag!' }; clients.forEach(function (x) { if (x.joined && x.open) send(x, wo); }); } } gw.cap = null; gwBroadcastState(true); }
  }
  if (gw.on) gwBroadcastState(false);
}
setInterval(function () { try { gwTick(); } catch (e) { console.log('gw error', e); } }, 250);

/* ---------------- SURVIVAL REALM: daily event 8:30-9:00 PM PH (12:30 UTC), free-for-all PK on the Guild War map ----------------
   Kill 20 players to finish: 2 White Angel Fragments. Leave the map / time runs out without 20 kills: 1 White Angel Fragment.
   One reward per account per day; rewards wait in svPend until the client claims them ('svcl'). Max 120 players. */
const SV_ROOM = 'survival', SV_H = 12, SV_M = 30, SV_LEN = 30 * 60000, SV_NEED = 20, SV_CAP = 120;
const sv = { on: false, endAt: 0, day: '', part: new Map(), sent: {} }, svPend = new Map(), SV_FILE = path.join(process.env.DATA_DIR || __dirname, 'sv_rewards.json');
try { const o = JSON.parse(fs.readFileSync(SV_FILE, 'utf8')); Object.keys(o).forEach(function (k) { svPend.set(k, o[k] | 0); }); } catch (e) {}
function svSave() { try { const o = {}; svPend.forEach(function (v, k) { if (v > 0) o[k] = v; }); fs.writeFileSync(SV_FILE, JSON.stringify(o)); } catch (e) {} }
function svKey(c) { return c.uid || ('c' + c.id); }
function svDayStart(now) { const d = new Date(now); return Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate(), SV_H, SV_M, 0); }
function svLeft() { return sv.on ? Math.max(0, sv.endAt - gwNow()) : 0; }
function svPay(key, n) { svPend.set(key, (svPend.get(key) | 0) + n); svSave(); clients.forEach(function (o) { if (o.open && o.joined && svKey(o) === key) send(o, { t: 'svpk' }); }); }
function svStart() { sv.on = true; sv.part = new Map(); const st = svDayStart(gwNow()); sv.day = String(st); sv.endAt = st + SV_LEN; svNotify('on'); }
function svEnd() {
  sv.on = false;
  sv.part.forEach(function (p, key) { if (!p.paid) { p.paid = true; svPay(key, 1); } });
  inRoom(SV_ROOM).forEach(function (c) { const p = sv.part.get(svKey(c)); send(c, { t: 'sve', done: p && p.done ? 1 : 0 }); });
  clients.forEach(function (c) { if (c.open && c.joined) send(c, { t: 'svi', on: 0, left: 0 }); });
}
function svNotify(k) { clients.forEach(function (c) { if (c.open && c.joined) { send(c, { t: 'svn', k: k, left: svLeft() }); send(c, { t: 'svi', on: sv.on ? 1 : 0, left: svLeft() }); } }); }
function svTick() {
  const now = gwNow(), st = svDayStart(now), next = now < st ? st : st + 86400000;
  if (!sv.on && now >= st && now < st + SV_LEN && sv.day !== String(st)) svStart();
  if (sv.on && now >= sv.endAt) svEnd();
  [['10', 600000], ['5', 300000]].forEach(function (a) { const key = next + ':' + a[0]; if (now >= next - a[1] && now < next - a[1] + 60000 && !sv.sent[key]) { sv.sent[key] = 1; clients.forEach(function (c) { if (c.open && c.joined) send(c, { t: 'svn', k: a[0], left: next - now }); }); } });
}
setInterval(function () { try { svTick(); } catch (e) { console.log('sv error', e); } }, 1000);
function svLeave(c) {                       // left the Survival Realm (changed map / disconnected) before finishing
  if (!sv.on) return; const key = svKey(c), p = sv.part.get(key); if (!p || p.paid) return; p.paid = true; svPay(key, 1);
}
function svDropLeave(c) {                   // disconnect: wait 30 s so a player who just lost wifi and comes back is not counted as having left
  const key = svKey(c);
  setTimeout(function () {
    let back = false; clients.forEach(function (o) { if (o !== c && o.open && o.joined && o.room === SV_ROOM && svKey(o) === key) back = true; });
    if (!back) svLeave({ uid: c.uid, id: c.id });
  }, 30000);
}
function svEnter(c) { if (!sv.on) return 'The Survival Realm is not open right now. It opens every day at 8:30 PM (PH time) for 30 minutes.'; const p = sv.part.get(svKey(c)); if (p && p.paid) return 'You already took part in today\'s Survival Realm.'; return ''; }
function svHandle(c, m) {
  if (m.t === 'svcl') { const key = svKey(c), n = svPend.get(key) | 0; if (n > 0) { svPend.delete(key); svSave(); send(c, { t: 'svr', w: n }); } return true; }
  if (m.t === 'svq') { send(c, { t: 'svi', on: sv.on ? 1 : 0, left: svLeft() }); return true; }
  return false;
}
function svKill(c, k) {                     // c died, k killed c
  if (!sv.on || c.room !== SV_ROOM || !k || k === c || k.room !== SV_ROOM) return;
  const p = sv.part.get(svKey(k)); if (!p || p.done || p.paid) return;
  const vk = svKey(c), now = Date.now(); if (p.vic[vk] && now - p.vic[vk] < 30000) return; p.vic[vk] = now;
  p.kills++; send(k, { t: 'svk', n: p.kills, need: SV_NEED });
  if (p.kills >= SV_NEED) { p.done = true; p.paid = true; svPay(svKey(k), 2); send(k, { t: 'svdone', w: 2 }); }
}

/* ====================== 9 PM EVENTS: GUILD DEFENCE + SCHOOL WAR (9:00-9:30 PM PH = 13:00-13:30 UTC) ======================
   Sat / Mon / Wed / Fri = GUILD DEFENCE: inside every guild's own Guild Hall three waves of mobs appear (9:00, 9:10, 9:20 PM). The mobs are the shared-mob system (same spawn layout on every
   device, the player who aggroes a mob simulates it, kills are counted here from the 'mk' reports). Everything cleared = 4 White Angel Fragments + 1000 guild EXP for every player who took part,
   otherwise 2 fragments + 200 guild EXP. Sun / Tue / Thu = SCHOOL WAR on the Guild War layout (room 'schoolwar', 6 flags): kill an enemy school player = 100 points, every flag held at the end = 2000 points.
   Winner school 5 White Angel Fragments, other schools 2 - only players who entered. Rewards wait in evPend until the client claims them ('evcl'). Test: GW_OFFSET_MS shifts the clock. */
const EV_H = 13, EV_LEN = 30 * 60000, GD_DAYS = [6, 1, 3, 5], SW_ROOM = 'schoolwar', SW_MAX = 120;
const GD_AT = [0, 600000, 1200000], GD_TOT = [30, 45, 62], GD_ALL = 137, GD_OK_XP = 1000, GD_FAIL_XP = 200, GD_OK_WF = 4, GD_FAIL_WF = 2;
const SW_FLAGS = [[31, 18], [0, 36], [-31, 18], [-31, -18], [0, -36], [31, -18]], SW_CAP_R = 6, SW_CAP_MS = 8000, SW_KILL = 100, SW_FLAG_PTS = 2000, SW_WIN_WF = 5, SW_LOSE_WF = 2, SCH_IDS = ['og', 'as', 'ef'];
const ev = { on: false, kind: '', st: 0, endAt: 0, day: '', sent: {} }, gd = { wave: 0, rooms: new Map() };
const sw = { score: { og: 0, as: 0, ef: 0 }, fl: [], part: new Map(), vic: {}, lastSt: '' }, evPend = new Map(), EV_FILE = path.join(process.env.DATA_DIR || __dirname, 'ev_rewards.json');
try { const o = JSON.parse(fs.readFileSync(EV_FILE, 'utf8')); Object.keys(o).forEach(function (k) { if (Array.isArray(o[k])) evPend.set(k, o[k]); }); } catch (e) {}
function evSave() { try { const o = {}; evPend.forEach(function (v, k) { if (v.length) o[k] = v; }); fs.writeFileSync(EV_FILE, JSON.stringify(o)); } catch (e) {} }
function evKey(c) { return c.uid || ('c' + c.id); }
function evStartOf(now) { const d = new Date(now); return Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate(), EV_H, 0, 0); }
function evKindAt(st) { return GD_DAYS.indexOf(new Date(st).getUTCDay()) >= 0 ? 'gd' : 'sw'; }
function evLeft() { return ev.on ? Math.max(0, ev.endAt - gwNow()) : 0; }
function evAll(o) { clients.forEach(function (c) { if (c.open && c.joined) send(c, o); }); }
function evHall(c) { return /^gh./.test(String(c.room)); }
function evPay(key, n, k, x) { const l = evPend.get(key) || []; l.push([k, n | 0, x | 0]); evPend.set(key, l); evSave(); clients.forEach(function (o) { if (o.open && o.joined && evKey(o) === key) send(o, { t: 'evpk' }); }); }
function evInfo() { return { t: 'evi', e: ev.kind, on: ev.on ? 1 : 0, left: evLeft() }; }
function gdRoom(room) { let r = gd.rooms.get(room); if (!r) gd.rooms.set(room, r = { dead: new Set(), part: new Map(), cleared: false, w3At: 0 }); return r; }
function gdSpawned() { return GD_TOT.slice(0, gd.wave).reduce(function (a, b) { return a + b; }, 0); }
function gdEnroll(c) {                       // a guild member is inside his hall while Guild Defence runs: he takes part
  if (!ev.on || ev.kind !== 'gd' || !evHall(c) || !c.uid) return; const gid = userGuild.get(c.uid); if (!gid) return;
  const r = gdRoom(c.room); r.part.set(evKey(c), gid);
  send(c, { t: 'evgs', n: gd.wave, left: evLeft(), dead: Array.from(r.dead), cl: r.cleared ? 1 : 0, tot: gdSpawned() });
}
function gdProgress(room) { const r = gd.rooms.get(room); if (!r) return; const tot = gdSpawned(); inRoom(room).forEach(function (x) { send(x, { t: 'evgp', d: r.dead.size, tot: tot, n: gd.wave }); }); }
function gdWave(n) {
  gd.wave = n; console.log('[defence] wave ' + n);
  clients.forEach(function (c) { if (c.open && c.joined && evHall(c)) { gdEnroll(c); send(c, { t: 'evgw', n: n, left: evLeft() }); } });
  gd.rooms.forEach(function (r, room) { if (n === 3) r.w3At = Date.now(); gdProgress(room); });
}
function gdPayRoom(room, r, ok) {
  const gids = new Set(); r.part.forEach(function (gid, key) { gids.add(gid); evPay(key, ok ? GD_OK_WF : GD_FAIL_WF, 'gd', ok ? 1 : 0); });
  gids.forEach(function (gid) { const g = guilds.get(gid); if (g) { try { guildAddXp(g, ok ? GD_OK_XP : GD_FAIL_XP, 'defence'); guildOnline(g).forEach(function (x) { say(x, '🛡 Guild Defence: your guild earned ' + (ok ? GD_OK_XP : GD_FAIL_XP) + ' guild EXP.'); }); } catch (e) {} } });
}
function gdKill(c, id) {
  if (!ev.on || ev.kind !== 'gd' || !evHall(c)) return; const mt = /^gd([123])_(sl_dark|sl_white|sl_dragon|gamemaster)#(\d{1,3})$/.exec(id); if (!mt || (+mt[1]) > gd.wave) return;
  const r = gdRoom(c.room); if (r.cleared || r.dead.has(id)) return;
  { const now = Date.now(); c.gdK = (c.gdK || []).filter(function (t) { return now - t < 5000; }); c.gdK.push(now);       // 137 mobs of 1M+ HP can not be killed this fast: a forged 'mk' flood is ignored and flagged
    if (c.gdK.length > 30) { if (c.uid && !ad.flags[c.uid]) { ad.flags[c.uid] = { t: now, n: String(c.name || '').slice(0, 20), why: ['Guild Defence: ' + c.gdK.length + ' mob-kill reports in 5 seconds (forged kill reports)'], d: 0, g: 0 }; adSave(); console.log('[audit] FLAG gd flood ' + c.uid); } return; } }
  r.dead.add(id); if (c.uid && userGuild.get(c.uid)) r.part.set(evKey(c), userGuild.get(c.uid));
  gdProgress(c.room);
  if (gd.wave === 3 && r.dead.size >= GD_ALL && Date.now() - r.w3At > 15000) {
    r.cleared = true; gdPayRoom(c.room, r, true); console.log('[defence] ' + c.room + ' cleared');
    inRoom(c.room).forEach(function (x) { send(x, { t: 'evge', cl: 1 }); say(x, '🛡 Guild Defence cleared! Every player who took part gets 4 White Angel Fragments + 1000 guild EXP.'); });
  }
}
function swReset() { sw.score = { og: 0, as: 0, ef: 0 }; sw.fl = SW_FLAGS.map(function () { return { own: '', cap: null }; }); sw.part = new Map(); sw.vic = {}; sw.lastSt = ''; }
function swState() {
  const t = Date.now(); return { t: 'evss', left: evLeft(), sc: [sw.score.og, sw.score.as, sw.score.ef], fl: sw.fl.map(function (f) { return [f.own, f.cap ? f.cap.sc : '', f.cap ? Math.min(1, (t - f.cap.at) / SW_CAP_MS) : 0, f.cap ? f.cap.n : '']; }), n: inRoom(SW_ROOM).length };
}
function swBroadcast(force) { const st = swState(), k = JSON.stringify([st.sc, st.fl.map(function (f) { return [f[0], f[1], Math.round(f[2] * 5)]; }), Math.round(st.left / 1000)]); if (!force && k === sw.lastSt) return; sw.lastSt = k; inRoom(SW_ROOM).forEach(function (x) { send(x, st); }); }
function swFinal() { const o = { og: sw.score.og, as: sw.score.as, ef: sw.score.ef }, nf = { og: 0, as: 0, ef: 0 }; sw.fl.forEach(function (f) { if (f.own) { o[f.own] += SW_FLAG_PTS; nf[f.own]++; } }); return { sc: o, nf: nf }; }
function swKill(c, k) {                       // c died, k killed c
  if (!ev.on || ev.kind !== 'sw' || c.room !== SW_ROOM || !k || k === c || k.room !== SW_ROOM || !k.sc || !c.sc || k.sc === c.sc) return;
  const key = evKey(k) + '>' + evKey(c), now = Date.now(); if (sw.vic[key] && now - sw.vic[key].t < 10000) return;
  const pv = sw.vic[key] || { t: 0, n: 0 }; if (pv.n >= 20) return; pv.t = now; pv.n++; sw.vic[key] = pv;      // the same two players can score at most 20 kills on each other per war (stops alt-account point feeding)
  sw.score[k.sc] += SW_KILL; send(k, { t: 'evsk', p: SW_KILL }); swBroadcast(true);
}
function swCapCancel(f, why) { if (!f.cap) return; const cc = clients.get(f.cap.id); f.cap = null; if (cc && cc.open) send(cc, { t: 'evcn', msg: why }); swBroadcast(true); }
function swTick() {
  sw.fl.forEach(function (f, i) {
    if (!f.cap) return; const cc = clients.get(f.cap.id), fp = SW_FLAGS[i];
    if (!cc || !cc.open || cc.room !== SW_ROOM) swCapCancel(f, 'The flag capture was interrupted.');
    else if ((cc.deadAt || 0) >= f.cap.at || cc.hp <= 0) swCapCancel(f, 'You were defeated! Capture cancelled.');
    else if (Math.hypot(cc.x - fp[0], cc.z - fp[1]) > SW_CAP_R + 2) swCapCancel(f, 'You left the flag. Capture cancelled.');
    else if (Date.now() - f.cap.at >= SW_CAP_MS) { f.own = f.cap.sc; const nm = f.cap.n; f.cap = null; inRoom(SW_ROOM).forEach(function (x) { say(x, '🚩 ' + nm + ' captured flag ' + (i + 1) + ' for ' + f.own.toUpperCase() + '!'); }); swBroadcast(true); }
  });
  swBroadcast(false);
}
function evStart(kind, st) {
  ev.on = true; ev.kind = kind; ev.st = st; ev.day = String(st); ev.endAt = st + EV_LEN; console.log('[event] ' + kind + ' started');
  if (kind === 'gd') { gd.wave = 0; gd.rooms = new Map(); roomDead.forEach(function (v, room) { if (/^gh./.test(room)) roomDead.delete(room); }); }
  else swReset();
  evAll({ t: 'evn', e: kind, k: 'on', left: evLeft() }); evAll(evInfo());
}
function evEnd() {
  const kind = ev.kind; ev.on = false; console.log('[event] ' + kind + ' ended');
  if (kind === 'gd') {
    gd.rooms.forEach(function (r, room) { if (!r.cleared) { r.cleared = true; gdPayRoom(room, r, false); } });
    clients.forEach(function (c) { if (c.open && c.joined && evHall(c)) send(c, { t: 'evge', cl: 0, end: 1 }); });
    roomDead.forEach(function (v, room) { if (/^gh./.test(room)) roomDead.delete(room); }); gd.wave = 0;
  } else {
    const fin = swFinal(), best = Math.max(fin.sc.og, fin.sc.as, fin.sc.ef), win = best > 0 ? SCH_IDS.filter(function (s) { return fin.sc[s] === best; }) : [];
    sw.part.forEach(function (sc, key) { evPay(key, win.indexOf(sc) >= 0 ? SW_WIN_WF : SW_LOSE_WF, 'sw', win.indexOf(sc) >= 0 ? 1 : 0); });
    broadcast({ t: 'evse', sc: [fin.sc.og, fin.sc.as, fin.sc.ef], nf: [fin.nf.og, fin.nf.as, fin.nf.ef], win: win }, undefined, SW_ROOM);
  }
  evAll(evInfo());
}
function evTick() {
  const now = gwNow(), st = evStartOf(now), kind = evKindAt(st), next = now < st ? st : st + 86400000;
  if (!ev.on && now >= st && now < st + EV_LEN && ev.day !== String(st)) evStart(kind, st);
  if (ev.on && now >= ev.endAt) evEnd();
  if (ev.on && ev.kind === 'gd') GD_AT.forEach(function (at, i) { if (now >= ev.st + at && gd.wave < i + 1) gdWave(i + 1); });
  if (ev.on && ev.kind === 'sw') swTick();
  [['10', 600000], ['5', 300000]].forEach(function (a) { const key = next + ':' + a[0]; if (now >= next - a[1] && now < next - a[1] + 60000 && !ev.sent[key]) { ev.sent[key] = 1; evAll({ t: 'evn', e: evKindAt(next), k: a[0], left: next - now }); } });
}
setInterval(function () { try { evTick(); } catch (e) { console.log('ev error', e); } }, 1000);
function evJoined(c) {                       // called after a player joined a room
  send(c, evInfo()); if ((evPend.get(evKey(c)) || []).length) send(c, { t: 'evpk' });
  if (ev.on && ev.kind === 'gd' && evHall(c)) gdEnroll(c);
  if (c.room === SW_ROOM && ev.on) send(c, swState());
}
function evHandle(c, m) {
  if (m.t === 'evcl') { const key = evKey(c), l = evPend.get(key) || []; if (l.length) { evPend.delete(key); evSave(); send(c, { t: 'evr', l: l }); } return true; }
  if (m.t === 'evq') { send(c, evInfo()); return true; }
  if (m.t === 'evcap') {
    if (!ev.on || ev.kind !== 'sw' || c.room !== SW_ROOM || !c.sc) return true; const i = m.i | 0, f = sw.fl[i], fp = SW_FLAGS[i]; if (!f || !fp) return true;
    if (c.hp <= 0 || (c.deadAt && Date.now() - c.deadAt < 3000)) return true;
    if (Math.hypot(c.x - fp[0], c.z - fp[1]) > SW_CAP_R) { send(c, { t: 'evcn', msg: 'Stand next to the flag to capture it.' }); return true; }
    if (f.own === c.sc) { send(c, { t: 'evcn', msg: 'Your school already holds this flag.' }); return true; }
    if (f.cap) { send(c, { t: 'evcn', msg: 'Somebody is already capturing this flag.' }); return true; }
    sw.fl.forEach(function (g) { if (g.cap && g.cap.id === c.id) g.cap = null; });
    f.cap = { id: c.id, sc: c.sc, at: Date.now(), n: c.name }; swBroadcast(true); return true;
  }
  return false;
}

/* ====================== WORLD BOSS: THE CREATOR ======================
   Every Sunday, Wednesday, Thursday and Friday 8:00 PM - 8:30 PM PH time (12:00-12:30 UTC; Guild War is Sat/Mon/Tue). Players enter map 'crboss'; the server puts each player in an INSTANCE
   (room 'crboss_1', 'crboss_2', ...) of max 50 players - when one is full a new one opens. Every instance has its own boss with 10,000,000,000 HP that all players of that instance share.
   The server keeps the boss HP (clients send the damage they deal, capped per second), fires the summon phases at 90 / 70 / 50 / 30 / 10 % HP and pays the rewards:
   boss killed inside 30 minutes: every player who hit it gets 2 White Angel Fragments (paid at the kill); time runs out first: 1 fragment for every player who hit it (paid at the end).
   One entry per player per event day: after the reward is paid the player cannot enter again. Rewards wait in crPend until the client claims them ('crcl'). Test: GW_OFFSET_MS shifts the clock. */
const CR_BASE = 'crboss', CR_DAYS = [0, 3, 4, 5], CR_H = 12, CR_LEN = 30 * 60000, CR_CAP = 50, CR_HP = +process.env.CR_HP_TEST || 1e10, CR_HIT_CAP = 1e7, CR_DPS_CAP = 5e7, CR_FILE = path.join(process.env.DATA_DIR || __dirname, 'cr_rewards.json');
const CR_PH = [[0.9, '90'], [0.7, '70'], [0.5, '50'], [0.3, '30'], [0.1, '10']];
let crDone = { wk: "", keys: {} };
const cr = { on: false, endAt: 0, wk: "", inst: new Map(), part: new Map(), sent: {}, hist: [] }, crPend = new Map();
try { const o = JSON.parse(fs.readFileSync(CR_FILE, 'utf8')); Object.keys(o.pend || {}).forEach(function (k) { crPend.set(k, o.pend[k] | 0); }); crDone = o.done || crDone; cr.hist = o.hist || []; } catch (e) {}
function crSave() { try { const o = { pend: {}, done: crDone, hist: cr.hist.slice(-20) }; crPend.forEach(function (v, k) { if (v > 0) o.pend[k] = v; }); fs.writeFileSync(CR_FILE, JSON.stringify(o)); } catch (e) {} }
function crIs(room) { return String(room || '').indexOf(CR_BASE) === 0; }
function crKey(c) { return c.uid || ('c' + c.id); }
function crStarts(now) { const d = new Date(now), out = []; for (let i = -8; i <= 8; i++) { const t = Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate() + i, CR_H, 0, 0); if (CR_DAYS.indexOf(new Date(t).getUTCDay()) >= 0) out.push(t); } return out; }
function crLeft() { return cr.on ? Math.max(0, cr.endAt - gwNow()) : 0; }
function crToAll(o) { clients.forEach(function (c) { if (c.open && c.joined) send(c, o); }); }
function crPay(key, n) { crPend.set(key, (crPend.get(key) | 0) + n); crDone.keys[key] = 1; crSave(); clients.forEach(function (o) { if (o.open && o.joined && crKey(o) === key) send(o, { t: 'crpk' }); }); }
function crStart(wk, endAt) { cr.on = true; cr.wk = String(wk); cr.endAt = endAt; cr.inst = new Map(); cr.part = new Map(); if (crDone.wk !== cr.wk) { crDone = { wk: cr.wk, keys: {} }; crSave(); } crToAll({ t: 'crn', k: 'on', left: crLeft() }); crToAll({ t: 'cri', on: 1, left: crLeft() }); console.log('[creator] started ' + cr.wk); }
function crEnd() {
  cr.on = false; const rec = { t: Date.now(), wk: cr.wk, inst: [] };
  cr.inst.forEach(function (I, room) {
    let paid = 0;
    if (!I.dead) cr.part.forEach(function (p, key) { if (p.room === room && p.dmg > 0 && !p.paid) { p.paid = true; paid++; crPay(key, 1); } });
    rec.inst.push({ n: I.n, dead: I.dead ? 1 : 0, hp: Math.round(I.hp), paid: paid, top: crTop(I, 3) });
    broadcast({ t: 'cre', done: I.dead ? 1 : 0 }, undefined, room);
  });
  cr.hist.push(rec); crSave(); crToAll({ t: 'cri', on: 0, left: 0 }); console.log('[creator] ended');
}
function crTop(I, n) { return Array.from(I.names.entries()).map(function (e) { return [e[1], Math.round(I.dmg.get(e[0]) || 0)]; }).sort(function (a, b) { return b[1] - a[1]; }).slice(0, n); }
function crEnter(c) {
  if (!cr.on) return 'The World Boss is not open right now. It opens every Sun, Wed, Thu and Fri at 8:00 PM (PH time) for 30 minutes.';
  const key = crKey(c), p = cr.part.get(key); if ((p && p.paid) || crDone.keys[key]) return 'You already took part in today\'s World Boss. One entry per player.';
  return '';
}
function crAssign(c) {                       // which instance (room) does this player go to?
  if (c.joined && crIs(c.room) && cr.inst.has(c.room)) return c.room;
  const key = crKey(c), p = cr.part.get(key);
  function free(room) { return inRoom(room).filter(function (x) { return x !== c; }).length < CR_CAP; }
  if (p && p.room && cr.inst.has(p.room) && !cr.inst.get(p.room).dead && free(p.room)) return p.room;
  for (let n = 1; n < 200; n++) { const room = CR_BASE + '_' + n, I = cr.inst.get(room); if (I && I.dead) continue; if (!I) { cr.inst.set(room, { n: n, hp: CR_HP, max: CR_HP, fired: {}, dead: false, dmg: new Map(), names: new Map() }); return room; } if (free(room)) return room; }
  return CR_BASE + '_199';
}
function crJoined(c) {
  const key = crKey(c), I = cr.inst.get(c.room); if (!I) return;
  let p = cr.part.get(key); if (!p) { p = { room: c.room, dmg: 0, paid: false }; cr.part.set(key, p); } p.room = c.room; I.names.set(key, c.name);
  send(c, { t: 'crs', inst: I.n, hp: Math.round(I.hp), max: I.max, left: crLeft(), n: inRoom(c.room).length, dead: I.dead ? 1 : 0, top: crTop(I, 3) });
}
function crDmg(c, d) {
  const I = cr.inst.get(c.room); if (!cr.on || !I || I.dead) return;
  const now = Date.now(); c.crTok = Math.min(CR_DPS_CAP * 2, (c.crTok === undefined ? CR_DPS_CAP : c.crTok) + (now - (c.crT || now)) / 1000 * CR_DPS_CAP); c.crT = now;
  d = Math.min(d, c.crTok); if (!(d > 0)) return; c.crTok -= d;
  const key = crKey(c), p = cr.part.get(key); if (!p || p.paid) return;
  p.dmg += d; I.dmg.set(key, (I.dmg.get(key) || 0) + d); I.names.set(key, c.name); I.hp -= d;
  CR_PH.forEach(function (ph) { if (!I.fired[ph[1]] && I.hp > 0 && I.hp / I.max <= ph[0]) { I.fired[ph[1]] = 1; broadcast({ t: 'crph', k: ph[1] }, undefined, c.room); } });
  if (I.hp <= 0) crKill(c.room, I);
}
function crKill(room, I) {
  I.hp = 0; I.dead = true; broadcast({ t: 'crk', top: crTop(I, 5) }, undefined, room);
  let n = 0; cr.part.forEach(function (p, key) { if (p.room === room && p.dmg > 0 && !p.paid) { p.paid = true; n++; crPay(key, 2); } });
  console.log('[creator] instance ' + I.n + ' killed, paid ' + n);
}
let crSendT = 0;
function crTick() {
  const now = gwNow(), starts = crStarts(now), last = starts.filter(function (t) { return t <= now; }).pop(), next = starts.filter(function (t) { return t > now; })[0];
  if (!cr.on && last !== undefined && now >= last && now < last + CR_LEN && cr.wk !== String(last)) crStart(last, last + CR_LEN);
  if (cr.on && now >= cr.endAt) crEnd();
  [['10', 600000], ['5', 300000]].forEach(function (a) { const key = next + ':' + a[0]; if (next && now >= next - a[1] && now < next - a[1] + 60000 && !cr.sent[key]) { cr.sent[key] = 1; crToAll({ t: 'crn', k: a[0], left: next - now }); } });
  if (cr.on && Date.now() - crSendT >= 500) {
    crSendT = Date.now();
    cr.inst.forEach(function (I, room) { const pl = inRoom(room); if (!pl.length) return; broadcast({ t: 'crs', inst: I.n, hp: Math.round(Math.max(0, I.hp)), max: I.max, left: crLeft(), n: pl.length, dead: I.dead ? 1 : 0, top: crTop(I, 3) }, undefined, room); });
  }
}
setInterval(function () { try { crTick(); } catch (e) { console.log('cr error', e); } }, 250);
function crHandle(c, m) {
  if (m.t === 'crcl') { const key = crKey(c), n = crPend.get(key) | 0; if (n > 0) { crPend.delete(key); crSave(); send(c, { t: 'crr', w: n }); } return true; }
  if (m.t === 'crq') { send(c, { t: 'cri', on: cr.on ? 1 : 0, left: crLeft() }); return true; }
  if (m.t === 'crd') { if (!crIs(c.room) || !rate(c.crr || (c.crr = []), 8)) return true; crDmg(c, num(m.d, 0, 1e9, 0)); return true; }
  return false;
}

/* ================= DUNGEON RAID (daily solo boss tower, 600 floors) =================
   The server keeps: one run per account per PH day, the floor counter (a floor can only be cleared after the previous one and not faster than DC_MIN_MS),
   and it ROLLS the rewards itself. Unclaimed rewards wait in dc_state.json until the player claims them. */
const DC_FILE = path.join(process.env.DATA_DIR || __dirname, 'dc_state.json'), DC_MIN_MS = 2000, DC_MAX_F = 600;
const DC_TIERS = [   // [from, to, goldMin, goldMax, [items - several = one random pick per floor], nMin, nMax]
  [1, 30, 18000, 20000, ['burr_stone', 'luxury_stone', 'feather'], 5, 10],
  [31, 60, 20000, 30000, ['burr_stone', 'luxury_stone', 'feather'], 10, 15],
  [61, 90, 30000, 40000, ['burr_stone', 'luxury_stone', 'feather'], 15, 20],
  [91, 120, 40000, 50000, ['burr_stone', 'luxury_stone', 'feather'], 20, 25],
  [121, 150, 60000, 70000, ['burr_stone', 'luxury_stone', 'feather'], 25, 30],
  [151, 180, 70000, 75000, ['burr_stone', 'luxury_stone', 'feather'], 25, 30],
  [181, 210, 75000, 80000, ['godzilla_fragment'], 5, 10],
  [211, 240, 80000, 85000, ['godzilla_fragment'], 10, 15],
  [241, 270, 85000, 90000, ['godzilla_fragment'], 15, 20],
  [271, 300, 90000, 95000, ['godzilla_fragment'], 20, 25],
  [301, 330, 95000, 100000, ['godzilla_fragment'], 25, 30],
  [331, 360, 100000, 105000, ['godzilla_fragment'], 30, 35],
  [361, 390, 105000, 110000, ['godzilla_fragment'], 35, 40],
  [391, 420, 110000, 115000, ['godzilla_fragment'], 40, 45],
  [421, 450, 110000, 115000, ['godzilla_fragment'], 40, 45],
  [451, 480, 115000, 120000, ['godzilla_fragment'], 45, 50],
  [481, 510, 120000, 125000, ['godzilla_fragment'], 50, 55],
  [511, 540, 125000, 130000, ['godzilla_fragment'], 60, 60],
  [541, 570, 130000, 135000, ['godzilla_fragment'], 60, 60],
  [571, 600, 140000, 150000, ['white_angel_fragment'], 1, 1]];
let dc = { day: '', runs: {}, pend: {} };
try { dc = Object.assign(dc, JSON.parse(fs.readFileSync(DC_FILE, 'utf8'))); } catch (e) {}
let dcLoaded = false, dcFbT = null;
function dcFix() { dc.runs = dc.runs || {}; dc.pend = dc.pend || {}; dc.day = dc.day || ''; }
function dcSave() {      // local file + Firebase copy (Render's disk is wiped on restart / sleep - without Firebase everybody could enter again)
  try { fs.writeFileSync(DC_FILE, JSON.stringify(dc)); } catch (e) {}
  if (dcFbT) return; dcFbT = setTimeout(function () { dcFbT = null; fbReq('PUT', { day: dc.day, runs: dc.runs, pend: dc.pend }, function (err) { if (err) console.log('[dcap] Firebase save failed: ' + err.message); }, '/dcap.json'); }, 1500);
}
function dcLoad() { fbReq('GET', undefined, function (err, d) {
  if (err) { console.log('[dcap] Firebase load failed (' + err.message + '), retrying in 30s'); dcLoaded = true; setTimeout(dcLoad, 30000); return; }
  if (d && typeof d === 'object') { if (d.day === dc.day || !dc.day || String(d.day) > String(dc.day)) { dc.day = d.day || dc.day; dc.runs = Object.assign({}, dc.runs, d.runs || {}); dc.pend = Object.assign({}, dc.pend, d.pend || {}); } else { Object.keys(d.pend || {}).forEach(function (u) { if (!dc.pend[u]) dc.pend[u] = d.pend[u]; }); } }
  dcFix(); dcLoaded = true; try { fs.writeFileSync(DC_FILE, JSON.stringify(dc)); } catch (e) {} console.log('[dcap] state loaded (day ' + dc.day + ', ' + Object.keys(dc.runs).length + ' runs)');
}, '/dcap.json'); }
dcFix(); dcLoad();
function dcDay() { return new Date(gwNow() + 8 * 3600000).toISOString().slice(0, 10); }      // PH calendar day
function dcRoll(floors) {
  const o = { g: 0, it: {}, floors: floors }, ri = function (a, b) { return a + Math.floor(Math.random() * (b - a + 1)); };
  for (let f = 1; f <= floors; f++) { const t = DC_TIERS.find(function (x) { return f >= x[0] && f <= x[1]; }); if (!t) continue; o.g += ri(t[2], t[3]); const pk = t[4].length > 1 ? [t[4][Math.floor(Math.random() * t[4].length)]] : t[4]; pk.forEach(function (id) { o.it[id] = (o.it[id] || 0) + ri(t[5], t[6]); }); }
  return o;
}
function dcOk(c) { return c.uid && (!FB_API_KEY || c.vuid === c.uid); }
function dcSendPend(c) { const p = dc.pend[c.uid]; if (p) send(c, { t: 'dcr', floors: p.floors, g: p.g, it: Object.keys(p.it).map(function (k) { return [k, p.it[k]]; }) }); }
function dcFinish(uid) {       // end of a run (fail, leave or lost connection): roll the rewards for the cleared floors and keep them until claimed
  const r = dc.runs[uid]; if (!r || !r.open) return null; r.open = false;
  const p = dcRoll(Math.min(DC_MAX_F, r.floors | 0)); if (p.floors > 0) dc.pend[uid] = p; else delete dc.pend[uid];
  dcSave(); console.log('[dcap] ' + uid + ' finished at floor ' + p.floors + ' gold ' + p.g); return p;
}
function dcHandle(c, m) {
  if (dc.day !== dcDay()) { dc.day = dcDay(); Object.keys(dc.runs).forEach(function (u) { if (dc.runs[u].open) dcFinish(u); }); dc.runs = {}; dcSave(); }      // daily reset: back to floor 1 for everybody
  if (!dcLoaded) { if (m.t === 'dcq' || m.t === 'dcs') send(c, { t: m.t === 'dcs' ? 'dcs' : 'dci', ok: 0, can: 0, msg: 'Dungeon Raid is loading, try again in a few seconds.' }); return true; }
  if (!dcOk(c)) { if (m.t === 'dcq' || m.t === 'dcs') send(c, { t: m.t === 'dcs' ? 'dcs' : 'dci', ok: 0, can: 0, msg: 'Sign in to the game server first.' }); return true; }
  const u = c.uid, r = dc.runs[u];
  if (m.t === 'dcq') {
    if (r && r.open && !m.in) dcFinish(u);
    const r2 = dc.runs[u]; send(c, { t: 'dci', can: r2 ? 0 : 1, floors: r2 ? r2.floors : 0 }); dcSendPend(c); return true;
  }
  if (m.t === 'dcs') {
    if (r) { send(c, { t: 'dcs', ok: 0, msg: 'You already entered Dungeon Raid today. Come back tomorrow (PH time).' }); return true; }
    dc.runs[u] = { floors: 0, start: Date.now(), last: Date.now(), open: true, n: String(c.name || '').slice(0, 20) }; dcSave(); send(c, { t: 'dcs', ok: 1 }); return true;
  }
  if (m.t === 'dck') {
    if (!r || !r.open) return true; const f = m.f | 0, now = Date.now();
    if (f !== r.floors + 1 || f > DC_MAX_F || now - r.last < DC_MIN_MS) { console.log('[dcap] bad clear from ' + u + ' f=' + f + ' have ' + r.floors); send(c, { t: 'dck', ok: 0 }); return true; }
    r.floors = f; r.last = now; dcSave(); send(c, { t: 'dck', ok: 1, f: f }); return true;
  }
  if (m.t === 'dcf') { const p = dcFinish(u) || dc.pend[u] || { floors: 0, g: 0, it: {} }; send(c, { t: 'dcr', floors: p.floors, g: p.g, it: Object.keys(p.it).map(function (k) { return [k, p.it[k]]; }) }); return true; }
  if (m.t === 'dcc') { delete dc.pend[u]; dcSave(); send(c, { t: 'dcd' }); return true; }
  return false;
}

function gwCanEnter(c, uid) { const gid = uid && userGuild.get(uid); return !!(gw.on && gid && guilds.get(gid)); }
function gwHandle(c, m) {
  if (m.t === 'gwcl') { const g = gwGuildOf(c), mm = g && g.members.get(c.uid); if (mm && (mm.gk > 0 || mm.gf > 0 || mm.wf > 0)) { const n = mm.gk | 0, f = mm.gf | 0, w = mm.wf | 0; mm.gk = 0; mm.gf = 0; mm.wf = 0; saveGuilds(); send(c, { t: 'gwk2', n: n, f: f, w: w }); } return true; }
  if (m.t === 'gwq') { send(c, gwInfoFor(c)); return true; }
  if (m.t === 'gwcap') {
    if (c.room !== GW_ROOM || !gw.on || !rate(c.gwr || (c.gwr = []), 3)) return true;
    const g = gwGuildOf(c); if (!g) return true;
    if (gw.cap) { say(c, '🚩 Someone is already capturing the flag. Defeat the capturer first!'); return true; }
    if (gw.owner === g.id) { say(c, '🚩 Your guild already holds the flag.'); return true; }
    if (c.hp <= 0 || (c.deadAt && Date.now() - c.deadAt < 3000)) return true;
    if (Math.hypot(c.x, c.z) > GW_CAP_R) { say(c, '🚩 Move closer to the flag.'); return true; }
    gw.cap = { id: c.id, gid: g.id, at: Date.now() }; gwAnnounce('🚩 ' + c.name + ' (' + g.name + ') started capturing the flag!'); gwBroadcastState(true); return true;
  }
  return false;
}

/* ====================== MARKET PLACE ====================== */
const MK_TAX_PCT = 10;   // market tax (%) taken from every sale; the tax is rounded down (1,111 -> tax 111, seller gets 1,000)
const MK_PATH = '/moviex_market.json', MK_MAX_USER = 20, MK_MAX = 4000, MK_SLOTS = ['weapon', 'helmet', 'armor', 'pants', 'gloves', 'wings', 'necklace', 'ringL', 'ringR', 'misc'];
const market = new Map(), mkEarn = new Map(); let nextMk = 1, mkLoaded = false, mkDirty = false, mkTimer = null;
function mkPack() { const l = {}, e = {}; market.forEach(function (x, k) { l[k] = x; }); mkEarn.forEach(function (x, k) { if (x.g || x.d) e[k] = x; }); return { listings: l, earn: e, next: nextMk }; }
function mkFromObj(o) { o = o || {}; Object.values(o.listings || {}).forEach(function (x) { if (x && x.id && !market.has(x.id)) market.set(x.id, x); }); Object.keys(o.earn || {}).forEach(function (u) { if (!mkEarn.has(u)) mkEarn.set(u, { g: o.earn[u].g | 0, d: o.earn[u].d | 0 }); }); nextMk = Math.max(nextMk, o.next | 0, 1); }
try { mkFromObj(JSON.parse(fs.readFileSync(path.join(process.env.DATA_DIR || __dirname, 'market.json'), 'utf8'))); } catch (e) {}
function mkLoad() { fbReq('GET', undefined, function (err, data) { if (err) { console.log('[market] Firebase load failed (' + err.message + '), retrying in 30s'); setTimeout(mkLoad, 30000); return; } mkFromObj(data); mkLoaded = true; console.log('[market] loaded: ' + market.size + ' listing(s)'); if (mkDirty) mkSave(); }, MK_PATH); }
function mkSave() {
  clearTimeout(mkTimer);
  mkTimer = setTimeout(function () {
    try { fs.writeFileSync(path.join(process.env.DATA_DIR || __dirname, 'market.json'), JSON.stringify(mkPack())); } catch (e) {}
    if (!mkLoaded) { mkDirty = true; return; }
    fbReq('PUT', mkPack(), function (err) { if (err) console.log('[market] Firebase save failed: ' + err.message); }, MK_PATH);
  }, 600);
}
mkLoad();
function mkView(x) { return { id: x.id, sn: x.sn, slot: x.slot, it: x.it, p: x.p, cur: x.cur }; }
function mkMine(c) { const l = []; market.forEach(function (x) { if (x.uid === c.uid) l.push(mkView(x)); }); const e = mkEarn.get(c.uid) || { g: 0, d: 0 }; send(c, { t: 'mxmine', l: l, e: { g: e.g, d: e.d } }); }
function mkHandle(c, m) {
  const t = m.t; if (!c.uid) { send(c, { t: 'mxo', ok: 0, msg: 'Market needs a logged-in account id.' }); return true; }
  if (!rate(c.mxr || (c.mxr = []), 8)) return true;
  if (t === 'mxl') {
    const cur = m.cur === 'd' ? 'd' : 'g', slot = String(m.slot || ''), out = [];
    market.forEach(function (x) { if (x.cur === cur && x.slot === slot) out.push(x); });
    out.sort(function (a, b) { return m.sort === 'lo' ? a.p - b.p : b.p - a.p; });
    send(c, { t: 'mxl', cur: cur, slot: slot, n: out.length, l: out.slice(0, 60).map(mkView) }); return true;
  }
  if (t === 'mxs') {
    const it = lootItem(m.it), cur = m.cur === 'd' ? 'd' : 'g', p = Math.floor(+m.p), slot = String(m.slot || '');
    if (!it || MK_SLOTS.indexOf(slot) < 0 || !(p >= 1) || p > (cur === 'd' ? 1000000 : 2000000000)) { send(c, { t: 'mxo', ok: 0, msg: 'Invalid listing.' }); return true; }
    let mine = 0; market.forEach(function (x) { if (x.uid === c.uid) mine++; });
    if (mine >= MK_MAX_USER) { send(c, { t: 'mxo', ok: 0, msg: 'You can list at most ' + MK_MAX_USER + ' items.' }); return true; }
    if (market.size >= MK_MAX) { send(c, { t: 'mxo', ok: 0, msg: 'The market is full.' }); return true; }
    const x = { id: 'M' + (nextMk++), uid: c.uid, sn: c.name, slot: slot, it: it, p: p, cur: cur, at: Date.now() };
    market.set(x.id, x); mkSave(); send(c, { t: 'mxo', ok: 1, id: x.id, msg: 'Item listed.', tok: String(m.tok || '') }); return true;
  }
  if (ad.mkOff && t !== 'mxm' && t !== 'mxe') { send(c, { t: t === 'mxb' ? 'mxbk' : 'mxo', ok: 0, msg: 'The Market Place is closed for a short time.' }); return true; }
  if (t === 'mxb') {
    const x = market.get(String(m.id));
    if (!x) { send(c, { t: 'mxbk', ok: 0, msg: 'That item was already sold or removed.' }); return true; }
    if (x.uid === c.uid) { send(c, { t: 'mxbk', ok: 0, msg: 'You cannot buy your own item.' }); return true; }
    if (x.lk && Date.now() - x.lk < 15000) { send(c, { t: 'mxbk', ok: 0, msg: 'Someone is buying that right now.' }); return true; }
    x.lk = Date.now();
    audGate(c, x.p, x.cur, function (why) {
      x.lk = 0; if (why) { send(c, { t: 'mxbk', ok: 0, msg: why }); return; }
      if (market.get(x.id) !== x) { send(c, { t: 'mxbk', ok: 0, msg: 'That item was already sold or removed.' }); return; }
      (ad.pend[c.uid] = ad.pend[c.uid] || []).push({ cur: x.cur, p: x.p, t: Date.now() });
    ad.sales.push({ b: c.name, bu: c.uid, s: x.sn, su: x.uid, p: x.p, cur: x.cur, it: String((x.it && (x.it.b || x.it.id)) || ''), t: Date.now() }); if (ad.sales.length > 300) ad.sales.shift(); adSave();
    market.delete(x.id); const e = mkEarn.get(x.uid) || { g: 0, d: 0 }; const net = x.p - Math.floor(x.p * MK_TAX_PCT / 100); e[x.cur] += net; mkEarn.set(x.uid, e); mkSave();
    rcLog({ ty: 'market', a: c.name, au: c.uid || '', b: x.sn, bu: x.uid || '', it: adNm((x.it && (x.it.b || x.it.id)) || ''), p: x.p, cur: x.cur, net: net });
    if (x.cur === 'd' && net > 0) fbReq('POST', { u: x.uid, n: x.sn, a: net, ty: 'market', d: c.name, p: x.p, t: Date.now() }, function (err) { if (err) console.log('[diatrans] log failed: ' + err.message); }, '/diatrans.json');
    send(c, { t: 'mxbk', ok: 1, it: x.it, p: x.p, cur: x.cur, id: x.id, slot: x.slot, sn: x.sn });
    { let seen2 = false; clients.forEach(function (o) { if (o.uid === x.uid && o.open && o.joined) seen2 = true; }); if (!seen2) adMailTo(x.uid, 'Your item was sold', c.name + ' bought your item for ' + x.p + (x.cur === 'd' ? ' diamonds' : ' gold') + ' (you get ' + net + ' after 10% tax). Collect it at the Market Place.'); }
    clients.forEach(function (o) { if (o.uid === x.uid && o.open && o.joined) send(o, { t: 'mxe', msg: c.name + ' bought your item for ' + x.p + (x.cur === 'd' ? ' diamonds' : ' gold') + ' (you get ' + net + ' after 10% tax). Collect it at the Market Place.' }); });
    });
    return true;
  }
  if (t === 'mxc') {
    const x = market.get(String(m.id)); if (!x || x.uid !== c.uid) { send(c, { t: 'mxcx', ok: 0 }); return true; }
    market.delete(x.id); mkSave(); send(c, { t: 'mxcx', ok: 1, it: x.it, id: x.id }); return true;
  }
  if (t === 'mxm') { mkMine(c); return true; }
  if (t === 'mxe') { const e = mkEarn.get(c.uid); if (!e || (!e.g && !e.d)) { send(c, { t: 'mxcl', g: 0, d: 0 }); return true; } const g = e.g, d = e.d; e.g = 0; e.d = 0; ad.gain[c.uid] = (ad.gain[c.uid] | 0) + (d | 0); mkSave(); send(c, { t: 'mxcl', g: g, d: d }); return true; }
  return false;
}
function social(c, m) {
  const t = m.t;
  if (t.length === 3 && t.indexOf('mx') === 0) return mkHandle(c, m);
  if (t === 'pi' || t === 'pn') {                                 // invite to party (by id or by name)
    let v = null; if (t === 'pi') v = clients.get(m.to | 0); else { const nm = clean(m.name, 20).toLowerCase(); clients.forEach(function (x) { if (x.joined && x.open && x.name.toLowerCase() === nm) v = x; }); }
    if (!v || !v.joined || v === c) { say(c, 'Player not found (they must be online).'); return true; }
    if (v.party) { say(c, v.name + ' is already in a party.'); return true; }
    const pa = parties.get(c.party); if (pa && pa.leader !== c.id) { say(c, 'Only the party leader can invite.'); return true; }
    if (pa && pa.members.length >= PARTY_MAX) { say(c, 'Party is full (5).'); return true; }
    v.inv = { from: c.id, at: Date.now() }; send(v, { t: 'pi', from: c.id, fn: c.name, fl: c.lvl }); say(c, 'Party invite sent to ' + v.name + '.'); return true;
  }
  if (t === 'pa') {
    const inv = c.inv; c.inv = null; if (!inv || Date.now() - inv.at > 60000) { say(c, 'Invite expired.'); return true; }
    const ld = clients.get(inv.from); if (!ld || !ld.open) { say(c, 'The inviter went offline.'); return true; }
    if (c.party) { say(c, 'Leave your party first.'); return true; }
    let pa = parties.get(ld.party);
    if (!pa) { pa = { id: nextParty++, leader: ld.id, members: [] }; parties.set(pa.id, pa); pa.members.push(ld.id); ld.party = pa.id; }
    if (pa.members.length >= PARTY_MAX) { say(c, 'Party is full.'); return true; }
    partyJoin(c, pa); partySend(pa, { t: 'sm', msg: '👥 ' + c.name + ' joined the party.' }); return true;
  }
  if (t === 'pd') { const inv = c.inv; c.inv = null; const ld = inv && clients.get(inv.from); if (ld) say(ld, c.name + ' declined your party invite.'); return true; }
  if (t === 'pl') { if (c.party) { const pa = parties.get(c.party); partyLeave(c, 'left'); if (pa) partySend(pa, { t: 'sm', msg: '👥 ' + c.name + ' left the party.' }); } return true; }
  if (t === 'pk') { const pa = parties.get(c.party); if (!pa || pa.leader !== c.id) return true; const v = clients.get(m.id | 0); if (v && v.party === pa.id && v !== c) { partyLeave(v, 'kicked'); say(v, 'You were removed from the party.'); } return true; }
  if (t === 'pc') { const pa = parties.get(c.party); if (pa && rate(c.chat || (c.chat = []), 3)) partySend(pa, { t: 'pc', n: c.name, msg: clean(m.msg, 120) }); return true; }
  if (t === 'px') {                                               // a party member killed a mob: share EXP with members nearby
    const pa = parties.get(c.party); if (!pa || !rate(c.pxr || (c.pxr = []), 20)) return true;
    const base = num(m.x, 0, 5e6, 0); if (base <= 0) return true;
    const near = partyMembers(pa).filter(function (x) { return x === c || (x.room === c.room && (c.room.indexOf('x_') === 0 || Math.hypot(x.x - c.x, x.z - c.z) <= 80)); });
    const share = Math.floor(base / near.length); near.forEach(function (x) { send(x, { t: 'px', x: share, n: near.length }); });
    return true;
  }
  if (t === 'pdr') {                                              // a party member's kill dropped loot: every member nearby gets their own copy on the floor
    const pa = parties.get(c.party); if (!pa || !rate(c.pdr || (c.pdr = []), 20) || !Array.isArray(m.ids)) return true;
    const ids = m.ids.slice(0, 12).map(function (x) { return String(x).replace(/[^A-Za-z0-9_#~\-]/g, '').slice(0, 40); }).filter(Boolean), gold = num(m.g, 0, 5e6, 0);
    partyMembers(pa).forEach(function (x) { if (x !== c && x.open && x.room === c.room && Math.hypot(x.x - c.x, x.z - c.z) <= 90) send(x, { t: 'pdr', ids: ids, g: gold, x: num(m.x, -2000, 2000, 0), z: num(m.z, -2000, 2000, 0) }); });
    return true;
  }
  if (t === 'ch') {                                               // chat: world / map / whisper (guild chat is 'gc')
    if (!rate(c.chr || (c.chr = []), 2)) { say(c, 'You are chatting too fast.'); return true; }
    const msg = clean(m.msg, 120); if (!msg) return true; const ch = m.c;
    if (ch === 'world') { if (Date.now() - (c.lastWorld || 0) < 3000) { say(c, 'World chat cooldown: 3 seconds.'); return true; } c.lastWorld = Date.now(); const o = { t: 'ch', c: 'world', n: c.name, msg: msg }; clients.forEach(function (x) { if (x.joined && x.open) send(x, o); }); }
    else if (ch === 'map') { const o = { t: 'ch', c: 'map', n: c.name, msg: msg }; clients.forEach(function (x) { if (x.joined && x.open && x.room === c.room) send(x, o); }); }
    else if (ch === 'priv') {
      const nm = clean(m.to, 20).toLowerCase(); let v = null; clients.forEach(function (x) { if (x.joined && x.open && x.name.toLowerCase() === nm) v = x; });
      if (!v) { say(c, 'Player "' + clean(m.to, 20) + '" is not online.'); return true; }
      send(v, { t: 'ch', c: 'priv', n: c.name, msg: msg }); send(c, { t: 'ch', c: 'priv', n: c.name, to: v.name, msg: msg, me: 1 });
    }
    return true;
  }
  /* ---- guild ---- */
  if (t[0] !== 'g' || t === 'gok') return false;
  if (!c.uid) { say(c, 'Guild needs a logged-in account id.'); return true; }
  const gid = userGuild.get(c.uid), mine = gid && guilds.get(gid);
  if (t === 'gv') { send(c, { t: 'gok', g: mine ? guildView(mine) : null }); return true; }
  if (t === 'gs') {
    const q = clean(m.q, 16).toLowerCase();
    const list = Array.from(guilds.values()).filter(function (g) { return !q || g.name.toLowerCase().indexOf(q) >= 0; }).sort(function (a, b) { return b.members.size - a.members.size; }).slice(0, 25).map(function (g) { const ld = g.members.get(g.leader); return { id: g.id, name: g.name, n: g.members.size, max: guildMax(g), lv: g.lv || 1, ml: g.ml || 1, mr: g.mr | 0, leader: ld ? ld.n : '?', desc: g.desc }; });
    send(c, { t: 'gl', list: list, q: q }); return true;
  }
  if (t === 'gcr') {
    if (mine) { send(c, { t: 'ge', msg: 'You are already in a guild.' }); return true; }
    const name = clean(m.name, 16).replace(/\s+/g, ' ');
    if (name.length < 3 || !/^[A-Za-z0-9 ]+$/.test(name)) { send(c, { t: 'ge', msg: 'Guild name: 3-16 letters/numbers.' }); return true; }
    let dup = false; guilds.forEach(function (g) { if (g.name.toLowerCase() === name.toLowerCase()) dup = true; });
    if (dup) { send(c, { t: 'ge', msg: 'That guild name is taken.' }); return true; }
    const g = { id: nextGuild++, name: name, desc: clean(m.desc, 60), leader: c.uid, created: Date.now(), lv: 1, xp: 0, ml: Math.max(1, Math.min(250, m.ml | 0 || 1)), mr: Math.max(0, Math.min(300, m.mr | 0)), members: new Map([[c.uid, { n: c.name, l: c.lvl }]]) };
    guilds.set(g.id, g); userGuild.set(c.uid, g.id); saveGuilds(); send(c, { t: 'gok', g: guildView(g), created: 1 }); return true;
  }
  if (t === 'gj') {
    if (mine) { send(c, { t: 'ge', msg: 'Leave your guild first.' }); return true; }
    const g = guilds.get(m.id | 0); if (!g) { send(c, { t: 'ge', msg: 'Guild not found.' }); return true; }
    if (g.members.size >= guildMax(g)) { send(c, { t: 'ge', msg: 'That guild is full.' }); return true; }
    const myReb = (c.cw && c.cw._rb) | 0; if (c.lvl < (g.ml || 1)) { send(c, { t: 'ge', msg: 'You need Lv ' + g.ml + ' to join this guild.' }); return true; }
    if (myReb < (g.mr | 0)) { send(c, { t: 'ge', msg: 'You need Rebirth ' + g.mr + ' to join this guild.' }); return true; }
    g.members.set(c.uid, { n: c.name, l: c.lvl }); userGuild.set(c.uid, g.id); saveGuilds();
    guildPush(g); guildOnline(g).forEach(function (x) { say(x, '🏰 ' + c.name + ' joined the guild!'); }); return true;
  }
  if (!mine) return true;
  if (t === 'gx') {
    const wasLead = mine.leader === c.uid; guildLeave(c.uid, mine); send(c, { t: 'gok', g: null });
    if (guilds.has(mine.id)) { guildPush(mine); guildOnline(mine).forEach(function (x) { say(x, '🏰 ' + c.name + ' left the guild.' + (wasLead ? ' New leader chosen.' : '')); }); }
    return true;
  }
  if (t === 'gk') {
    if (mine.leader !== c.uid) return true; const nm = clean(m.name, 20).toLowerCase(); let tu = null; mine.members.forEach(function (mm, u) { if (mm.n.toLowerCase() === nm && u !== c.uid) tu = u; });
    if (!tu) return true; mine.members.delete(tu); userGuild.delete(tu); saveGuilds();
    clients.forEach(function (x) { if (x.uid === tu) { send(x, { t: 'gok', g: null }); say(x, 'You were removed from the guild.'); } }); guildPush(mine); return true;
  }
  if (t === 'gd') {
    if (mine.leader !== c.uid) return true; const on = guildOnline(mine); mine.members.forEach(function (mm, u) { userGuild.delete(u); }); guilds.delete(mine.id); saveGuilds();
    on.forEach(function (x) { send(x, { t: 'gok', g: null }); say(x, '🏰 The guild was disbanded.'); }); return true;
  }
  if (t === 'gqd') {                                       // a member finished a Guild Quest: guild EXP by rank C20/B50/A70/S100 (max 5 quests per member per day)
    const mm = mine.members.get(c.uid), day = Math.floor((Date.now() + 8 * 3600000) / 86400000);
    if (!mm) return true; if (mm.qd !== day) { mm.qd = day; mm.qn = 0; mm.qs = []; }
    const qi = m.q == null ? -1 : (m.q | 0); if (qi >= 0) { mm.qs = mm.qs || []; if (mm.qs.indexOf(qi) >= 0) { send(c, { t: 'gqr', ok: 0, left: GUILD_QDAY - (mm.qn | 0), msg: 'You already completed that quest today. Try again tomorrow.' }); return true; } }
    if ((mm.qn | 0) >= GUILD_QDAY) { send(c, { t: 'gqr', ok: 0, left: 0, msg: 'Daily Guild Quest limit reached (' + GUILD_QDAY + ' per day).' }); return true; }
    const qx = GUILD_QXP[m.k] || GUILD_QXP.C; if (qi >= 0) mm.qs.push(qi); mm.qn = (mm.qn | 0) + 1; send(c, { t: 'gqr', ok: 1, left: GUILD_QDAY - mm.qn, xp: qx }); guildAddXp(mine, qx, 'quest'); treasuryAdd(mine, Math.floor((GQ_GOLD[m.k] || GQ_GOLD.C) * 0.5)); return true;
  }
  if (t === 'gpb') { gpBuy(c, mine); return true; }
  if (t === 'gpf') { gpFeed(c, mine, m); return true; }
  if (t === 'gts') { send(c, treasuryState(mine, c.uid)); return true; }
  if (t === 'gtc') { treasuryClaim(c, mine); return true; }
  if (t === 'glc') { lockerGoldClaim(c); return true; }
  if (t === 'gqs') { const mm = mine.members.get(c.uid), day = Math.floor((Date.now() + 8 * 3600000) / 86400000); send(c, { t: 'gqr', ok: 2, left: GUILD_QDAY - (mm && mm.qd === day ? (mm.qn | 0) : 0) }); return true; }
  if (t === 'gn') { if (mine.leader === c.uid) { mine.desc = clean(m.desc, 60); if (m.ml != null) mine.ml = Math.max(1, Math.min(250, m.ml | 0 || 1)); if (m.mr != null) mine.mr = Math.max(0, Math.min(300, m.mr | 0)); saveGuilds(); guildPush(mine); } return true; }
  if (t === 'gc') { if (rate(c.chat || (c.chat = []), 3)) { const o = { t: 'gc', n: c.name, msg: clean(m.msg, 120) }; guildOnline(mine).forEach(function (x) { send(x, o); }); } return true; }
  return false;
}

/* ---------- ADMIN: maintenance / reload everyone / drop rollback.  Set ADMIN_KEY on Render, then open  https://YOUR-SERVER/admin?key=YOUR_KEY ---------- */
const ADMIN_KEY = String(process.env.ADMIN_KEY || ''), AD_FILE = path.join(process.env.DATA_DIR || __dirname, 'admin.json');
const ad = { ann: { hist: [] }, mq: {}, maint: false, msg: 'The game is under maintenance. Please come back soon.', rv: {}, seq: 0, bans: {}, sales: [], mkOff: false, aud: {}, gain: {}, flags: {}, rcp: {}, rdm: {}, bxo: {}, bxg: {}, auto: false, pend: {}, audT: {}, ips: {}, ipBans: {}, adj: {}, adjLog: [] }, seen = new Map();
try { const o = JSON.parse(fs.readFileSync(AD_FILE, 'utf8')); ad.maint = !!o.maint; if (o.msg) ad.msg = String(o.msg); ad.rv = o.rv || {}; ad.mq = o.mq || {}; ad.ann = o.ann || { hist: [] }; ad.seq = o.seq | 0; ad.bans = o.bans || {}; ad.sales = o.sales || []; ad.mkOff = !!o.mkOff; ad.aud = o.aud || {}; ad.gain = o.gain || {}; ad.flags = o.flags || {}; ad.rcp = o.rcp || {}; ad.rdm = o.rdm || {}; ad.bxo = o.bxo || {}; ad.bxg = o.bxg || {}; ad.auto = !!o.auto; ad.ips = o.ips || {}; ad.ipBans = o.ipBans || {}; ad.adj = o.adj || {}; ad.adjLog = o.adjLog || []; } catch (e) {}
if (process.env.MAINTENANCE === '1') ad.maint = true; else if (process.env.MAINTENANCE === '0') ad.maint = false;
function adSave() { try { fs.writeFileSync(AD_FILE, JSON.stringify({ maint: ad.maint, msg: ad.msg, rv: ad.rv, seq: ad.seq, bans: ad.bans, sales: ad.sales, mkOff: ad.mkOff, aud: ad.aud, gain: ad.gain, flags: ad.flags, rcp: ad.rcp, rdm: ad.rdm, bxo: ad.bxo, bxg: ad.bxg, auto: ad.auto, ips: ad.ips, ipBans: ad.ipBans, adj: ad.adj, adjLog: ad.adjLog, mq: ad.mq, ann: ad.ann })); } catch (e) {} }
/* ---- BANS: kept in admin.json AND in Firebase  bans/{uid}  (so they survive a server restart and the game itself can refuse a banned account at login) ---- */
function adBanMsg(b) { return 'This account has been banned.' + (b && b.why ? ' Reason: ' + b.why : '') + ' If you think this is a mistake, contact the game admin.'; }
function adBanKick(uid) { clients.forEach(function (c) { if (c.uid === uid) { send(c, { t: 'ban', msg: adBanMsg(ad.bans[uid]) }); setTimeout(function () { try { c.sock.end(); } catch (e) {} }, 400); } }); }
function adMkPurge(uid) { let n = 0; try { market.forEach(function (x, id) { if (x.uid === uid) { market.delete(id); n++; } }); const e = mkEarn.get(uid); const had = e ? (e.g | 0) + ' gold, ' + (e.d | 0) + ' diamonds' : ''; mkEarn.delete(uid); mkSave(); return n + ' listings removed' + (had ? ', uncollected earnings voided (' + had + ')' : ''); } catch (e) { return 'purge failed'; } }
/* ---- IP BANS: a banned cheater keeps making fresh accounts, so the IP address is banned too (IPBAN_DAYS, default 7). DT_EXEMPT = comma list of account ids the DevTools trap never bans. ---- */
const IPBAN_MS = (+process.env.IPBAN_DAYS || 7) * 86400000, DT_EXEMPT = String(process.env.DT_EXEMPT || '').split(',').map(function (x) { return x.trim(); }).filter(Boolean);
function adClientIp(req, sock) { const h = req.headers || {}; let ip = String(h['cf-connecting-ip'] || h['true-client-ip'] || String(h['x-forwarded-for'] || '').split(',')[0] || (sock && sock.remoteAddress) || '').trim().replace(/^::ffff:/, ''); return ip.slice(0, 60); }
function adIpBanned(ip) { const b = ip && ad.ipBans[ip]; if (!b) return null; if (b.until && b.until < Date.now()) { delete ad.ipBans[ip]; adSave(); return null; } return b; }
function adBanIp(ip, why, uid, name) { if (!ip || ip === '127.0.0.1' || ip === '::1') return; ad.ipBans[ip] = { t: Date.now(), until: Date.now() + IPBAN_MS, why: String(why || '').slice(0, 80), u: uid || '', n: String(name || '').slice(0, 24) }; adSave(); clients.forEach(function (c) { if (c.ip === ip) { send(c, { t: 'ban', msg: 'This device / network has been banned. Contact the game admin if you think this is a mistake.' }); setTimeout(function () { try { c.sock.end(); } catch (e) {} }, 400); } }); console.log('[ban] IP ' + ip + ' banned (' + why + ')'); }
function adBoardDel(uid) { if (uid) fbReq('DELETE', undefined, function (e) { if (e) console.log('[ban] board delete failed: ' + e.message); }, '/board/' + String(uid).replace(/[^A-Za-z0-9_\-]/g, '') + '.json'); }   // a banned account must not stay in the Diamond ranking
function adBan(uid, name, why) { adBoardDel(uid); try { const k = ad.ips[uid]; if (k && k.ip) adBanIp(k.ip, why || 'cheating', uid, name); clients.forEach(function (c) { if (c.uid === uid && c.ip) adBanIp(c.ip, why || 'cheating', uid, name); }); } catch (e) {} const b = { n: String(name || '').slice(0, 24), why: String(why || '').slice(0, 80), t: Date.now() }; ad.bans[uid] = b; adMkPurge(uid); adSave(); fbReq('PUT', b, function (e) { if (e) console.log('[ban] Firebase write failed: ' + e.message); }, '/bans/' + uid + '.json'); adBanKick(uid); }
function adUnban(uid) { delete ad.bans[uid]; adSave(); fbReq('DELETE', undefined, function (e) { if (e) console.log('[ban] Firebase delete failed: ' + e.message); }, '/bans/' + uid + '.json'); }
fbReq('GET', undefined, function (e, d) { if (!e && d) { Object.keys(d).forEach(function (k) { if (d[k] && !ad.bans[k]) ad.bans[k] = d[k]; }); adSave(); } Object.keys(ad.bans).forEach(adBoardDel); }, '/bans.json');
function adSeen(c) { if (c.uid && c.room) seen.set(c.uid, { n: c.name, room: c.room, t: Date.now() }); }
function adSendAdj(c) { const l = c.uid && ad.adj[c.uid]; if (l) l.forEach(function (r) { send(c, { t: 'adj', k: r.k, g: r.g, d: r.d, it: r.it, n: r.n }); }); }
function adSendMail(c) { const q = c.uid && ad.mq[c.uid]; if (q && q.length) { q.forEach(function (r) { send(c, { t: 'mail', k: r.k, ti: r.ti, m: r.m }); }); delete ad.mq[c.uid]; adSave(); } }
function adMailTo(uid, ti, m) {       // mailbox notice: sent now if the player is online, otherwise kept until the next login (max 30 per player)
  if (!uid) return; const k = 'sale' + Date.now() + Math.floor(Math.random() * 1e4); let on = false;
  clients.forEach(function (o) { if (o.uid === uid && o.open && o.joined) { on = true; send(o, { t: 'mail', k: k, ti: ti, m: m }); } });
  if (!on) { const q = ad.mq[uid] || (ad.mq[uid] = []); q.push({ k: k, ti: ti, m: m }); if (q.length > 30) q.shift(); adSave(); }
}
function adAnnSend(c) { const a = ad.ann && ad.ann.hist && ad.ann.hist[0]; if (a && a.keep && Date.now() - a.at < a.keep * 3600000) send(c, { t: 'ch', c: 'ann', n: '', msg: a.msg, quiet: 1 }); }
function adSendRv(c) { try { adSendAdj(c); } catch (e) {} try { adAnnSend(c); } catch (e) {} try { adSendMail(c); } catch (e) {} const l = c.uid && ad.rv[c.uid]; if (l) l.forEach(function (r) { send(c, { t: 'rv', k: r.k, it: r.it, n: r.n }); }); }
let adNames = {};
/* item_rules.json / item_names.json: the copy in the data folder (uploaded from the Item Editor with "Upload to server") wins when it is newer than the file shipped next to pvp_server.js */
function adLoadJson(name, dflt) { let o = dflt, best = -1; [path.join(__dirname, name), path.join(process.env.DATA_DIR || __dirname, name)].forEach(function (f) { try { const t = fs.statSync(f).mtimeMs; if (t >= best) { o = JSON.parse(fs.readFileSync(f, 'utf8')); best = t; } } catch (e) {} }); return o; }
adNames = adLoadJson('item_names.json', {});
/* ---- RECORD OF TRADES (rec_trans.html): the server watches the relayed trade messages; when BOTH sides send their final confirm (k:2) it logs what each side offered ---- */
function rcItems(l) { return (Array.isArray(l) ? l : []).slice(0, 30).map(function (w) { if (!w) return ''; if (w.k === 'g') { const d = w.d || {}; return adNm(d.b) + ' (gear' + (d.lv ? ' +' + (d.lv | 0) : '') + ')'; } return adNm(w.id) + ' x' + (w.n | 0); }).filter(Boolean); }
function rcLog(rec) { rec.t = Date.now(); fbReq('POST', rec, function (err) { if (err) console.log('[rectrans] log failed: ' + err.message); }, '/rectrans.json'); }
function rcTrade(c, o, t, p) {
  if (t === 'tq' || t === 'tx' || t === 'tn') { c.rcK = o.rcK = c.rcO = o.rcO = null; return; }
  if (t === 'ta') { c.rcK = o.rcK = null; c.rcO = { to: o.id, g: 0, it: [], v: 0 }; o.rcO = { to: c.id, g: 0, it: [], v: 0 }; return; }   // a side that offers nothing never sends 'to', so start both offers empty
  if (t === 'to') { c.rcO = { to: o.id, g: Math.max(0, Math.min(1e12, +p.g || 0)), it: rcItems(p.it), v: p.v | 0 }; c.rcK = o.rcK = null; return; }
  if (t === 'tc' && p.k === 2) {
    c.rcK = { to: o.id, mv: p.mv, tv: p.tv };
    if (o.rcK && o.rcK.to === c.id) {
      const a = (c.rcO && c.rcO.to === o.id) ? c.rcO : { g: 0, it: [] }, b = (o.rcO && o.rcO.to === c.id) ? o.rcO : { g: 0, it: [] }; c.rcK = o.rcK = null;
      if (!a.g && !a.it.length && !b.g && !b.it.length) return;
      rcLog({ ty: 'trade', a: c.name, au: c.uid || '', b: o.name, bu: o.uid || '', ag: a.g, ai: a.it, bg: b.g, bi: b.it });
      c.rcO = o.rcO = null;
    }
  }
}
/* =====================================================================================
   ACCOUNT AUDIT + BACKUPS + VERIFIED ACCOUNT ID
   The game keeps the account on the player's phone, so a hacked phone can write ANY save to Firebase. The server therefore:
   - checks the Firebase login token the game sends (needs env FIREBASE_API_KEY) so nobody can pretend to be another account,
   - audits each online account's cloud save every few minutes: diamonds may only grow by what the server / log can explain, new costumes must be paid for, no giant item or gold jumps,
   - keeps the last 3 CLEAN saves in Firebase  backups/{uid}/s0..s2  (needs FIREBASE_SECRET) and lets the admin restore one,
   - lets the Market Place buy only up to the audited balance.
   ===================================================================================== */
const FB_API_KEY = process.env.FIREBASE_API_KEY || '', FB_AUTH_URL = process.env.FB_AUTH_URL || 'https://identitytoolkit.googleapis.com';
const AUD_EVERY = 5 * 60 * 1000, AUD_CLIENT_CAP = 3000, AUD_SLACK = 30;
let MOBS = {}; try { MOBS = JSON.parse(fs.readFileSync(path.join(__dirname, 'mob_stats.json'), 'utf8')); } catch (e) {}     // base HP / Atk / Def of every mob + boss (made by the game build)
let adRules = adLoadJson('item_rules.json', { costumePrice: {} });
function fbVerifyTok(tok, cb) {
  let u; try { u = new URL(FB_AUTH_URL + '/v1/accounts:lookup?key=' + encodeURIComponent(FB_API_KEY)); } catch (e) { return cb(e); }
  const mod = u.protocol === 'http:' ? http : require('https'), data = JSON.stringify({ idToken: String(tok).slice(0, 4000) });
  const rq = mod.request(u, { method: 'POST', headers: { 'Content-Type': 'application/json', 'Content-Length': Buffer.byteLength(data) }, timeout: 8000 }, function (rs) {
    let b = ''; rs.on('data', function (d) { b += d; }); rs.on('end', function () { try { const j = JSON.parse(b), id = j.users && j.users[0] && j.users[0].localId; id ? cb(null, String(id)) : cb(new Error('bad token')); } catch (e) { cb(e); } });
  });
  rq.on('error', cb); rq.on('timeout', function () { rq.destroy(new Error('timeout')); }); rq.write(data); rq.end();
}
function audSnap(s, ts) { const inv = {}; if (s.inv && typeof s.inv === 'object') Object.keys(s.inv).slice(0, 400).forEach(function (k) { inv[k] = s.inv[k] | 0; });
  if (s.lk && typeof s.lk === 'object') Object.keys(s.lk).slice(0, 400).forEach(function (k) { inv[k] = (inv[k] | 0) + (s.lk[k] | 0); });      // items stored in the Guild Hall locker still count as the player's items
  return { d: Math.max(0, s.diamonds | 0), g: Math.max(0, Math.round(+s.gold || 0) + Math.round(+s.lkg || 0)), c: Array.isArray(s.costumes) ? s.costumes.map(String).slice(0, 200) : [], own: Array.isArray(s.owned) ? s.owned.length : 0, inv: inv, ts: ts || 0, t: Date.now() }; }
function audImpossible(s) {              // things a real account can not have: level without kills, billions of gold on a young account
  const why = []; let sc = 0, k = 0; try { k = typeof s.kills === 'object' ? Object.values(s.kills || {}).reduce(function (a, b) { return a + (b | 0); }, 0) : (s.kills | 0); } catch (e) {}
  const lvl = s.lvl | 0, gold = (+s.gold || 0) + (+s.lkg || 0), reb = s.reb | 0;      // gold in the Personal Locker counts too
  if (/^hero$/i.test(String(s.name || '')) && !s.named) { sc += 4; why.push('Named "Hero" (never chose a name): Lv ' + lvl + ', ' + Math.round(gold).toLocaleString('en-US') + ' gold'); }
  if (lvl >= 50 && k < lvl * 3) { sc += 2; why.push('Level ' + lvl + ' with only ' + k + ' monster kills'); }
  if (gold >= 5e8 && k < 2000) { sc += 2; why.push(Math.round(gold).toLocaleString('en-US') + ' gold with only ' + k + ' kills'); }
  if (lvl >= 100 && k < 300 && reb > 0) { sc += 1; why.push('Rebirth ' + reb + ' with ' + k + ' kills'); }
  const ab = audAchBad(s); if (ab.length) { sc += 2; ab.slice(0, 3).forEach(function (x) { why.push(x); }); }
  return { score: sc, why: why };
}
function audAchBad(s) {             // achievement tier claimed without the kills (boss tiers need 1 / 5 / 10 kills, monster tiers 100 / 200 / 500) -> edited save
  const out = [], A = s && typeof s.ach === 'object' && s.ach ? s.ach : {}, K = s && typeof s.kills === 'object' && s.kills ? s.kills : {};
  Object.keys(A).forEach(function (k) { const t = Math.min(3, A[k] | 0); if (t >= 1 && (K[k] | 0) < [1, 5, 10][t - 1]) out.push('Achievement "' + k + '" tier ' + t + ' with only ' + (K[k] | 0) + ' kills'); });
  return out;
}
function audGet(uid, cb) { fbReq('GET', undefined, function (err, o) { if (err) return cb(err); if (!o || !o.save) return cb(null, null); const s = adSave2(o); cb(null, s ? { raw: o, s: s } : null); }, '/users/' + uid + '.json'); }
function audGains(uid, since, cb) {            // diamonds the GAME logged for this account (redeem / achievements / boss drop / gift). Client-written, so capped.
  fbReq('GET', undefined, function (err, tr) { if (err) return cb(err); let sum = 0; Object.keys(tr || {}).forEach(function (k) { const x = tr[k]; if (x && x.ty !== 'market' && (x.t | 0) >= since - 120000) sum += Math.max(0, x.a | 0); }); cb(null, Math.min(sum, AUD_CLIENT_CAP)); }, '/diatrans.json?orderBy=' + encodeURIComponent('"u"') + '&equalTo=' + encodeURIComponent('"' + uid + '"'));
}
function audBackup(uid, raw, snap) {
  const a = ad.aud[uid]; if (!a) return; a.slots = a.slots || []; const i = (a.bi | 0) % 3; a.bi = (a.bi | 0) + 1; a.bt = Date.now();
  a.slots = a.slots.filter(function (x) { return x.i !== i; }); a.slots.push({ i: i, t: Date.now(), d: snap.d, g: snap.g }); adSave();
  fbReq('PUT', { save: raw.save, ts: raw.ts || 0, d: snap.d, g: snap.g, t: Date.now() }, function (e) { if (e) console.log('[audit] backup failed: ' + e.message); }, '/backups/' + uid + '/s' + i + '.json');
}
/* PURCHASE RECEIPTS: the game sends {t:'rcp'} the moment a costume / diamond item is bought. The server checks the price against its OWN table, stores the receipt under the VERIFIED account id (the shoplog in Firebase is written by the phone, so it can be forged; this can not) and flags prices that are too low. */
function rcpHandle(c, m) {
  const u = c.vuid; if (!u) return; const now = Date.now(); c.rcpN = c.rcpN || []; c.rcpN = c.rcpN.filter(function (x) { return now - x < 60000; }); if (c.rcpN.length >= 30) return; c.rcpN.push(now);
  const id = String(m.i || '').replace(/[^A-Za-z0-9_\-]/g, '').slice(0, 60), cur = m.c === 'd' ? 'd' : 'g', a = Math.max(0, Math.min(1e12, Math.round(+m.a || 0))); if (!id) return;
  const dp = (adRules.costumePrice || {})[id] | 0, gp = (adRules.costumeGold || {})[id] | 0; let bad = '';
  if (dp >= 100 && cur === 'd' && a < dp) bad = 'paid ' + a + ' diamonds for ' + id + ' (price ' + dp + ')';
  if (gp && cur === 'g' && a < gp && !(adRules.costumeFrag || {})[id]) bad = 'paid ' + a + ' gold for ' + id + ' (price ' + gp + ')';
  else if (gp && cur === 'd' && !dp) bad = 'paid diamonds for gold-only ' + id;
  const r = ad.rcp[u] = ad.rcp[u] || []; r.push({ i: id, c: cur, a: a, t: now }); if (r.length > 300) r.splice(0, r.length - 300); adSave();
  if (bad) { ad.flags[u] = { t: now, n: String(c.name || '').slice(0, 20), why: ['Bad purchase receipt: ' + bad], d: 0, g: 0 }; adSave(); console.log('[rcp] BAD ' + u + ' ' + bad); }
}
function rcpHas(uid, id) { const r = ad.rcp[uid]; if (!r) return false; for (let i = 0; i < r.length; i++) if (r[i].i === id) return true; return false; }
/* REDEEM CODES, checked by the SERVER: the code is read from Firebase codes/{key} here, "already redeemed" is kept per VERIFIED account on the server (not in the save, which can be edited), and one-person ("single") codes are claimed here, so a forged phone can not repeat or share a code. The phone only gets the reward AFTER this says ok. */
const rdmLock = new Set();
function rdmKey(raw) { return String(raw || '').trim().toLowerCase().replace(/[^a-z0-9_-]+/g, '_').replace(/^_+|_+$/g, '').slice(0, 40); }
function rdmHandle(c, m) {
  const u = c.vuid, no = function (msg) { send(c, { t: 'rdm', ok: 0, msg: msg }); }, now = Date.now();
  if (!u) return no('Log in to your account to redeem codes (they are checked online).');
  if (c.rdmBusy || now - (c.rdmT || 0) < 1500) return no('Please wait a moment.'); c.rdmT = now;
  const key = rdmKey(m.code); if (!key) return no('Enter a code first.');
  ad.rdm[u] = ad.rdm[u] || {}; if (ad.rdm[u][key]) return no('You already redeemed this code.');
  c.rdmFail = (c.rdmFail || []).filter(function (x) { return now - x < 600000; }); if (c.rdmFail.length >= 10) return no('Too many wrong codes. Try again in a few minutes.');
  c.rdmBusy = true;
  fbReq('GET', undefined, function (err, r) {
    c.rdmBusy = false;
    if (err) return no('Could not check the code. Try again.');
    if (!r || typeof r !== 'object' || r.enabled === false || r.enabled === 'false') { c.rdmFail.push(Date.now()); return no('Invalid code.'); }
    if (+r.expires && Date.now() > +r.expires) return no('This code has expired.');
    const gold = Math.max(0, Math.min(1e12, +r.gold || 0)), dia = Math.max(0, Math.min(1e9, +r.diamonds || 0)), xp = Math.max(0, Math.min(1e10, +(r.xp || r.exp) || 0));
    if (!gold && !dia && !xp && !srvItems(r.items).length) return no('Invalid code.');
    const its = srvItems(r.items), fin = function () {
      ad.rdm[u][key] = Date.now(); if (dia) ad.gain[u] = (ad.gain[u] | 0) + dia;
      its.forEach(function (q) { if (/^box_/.test(q[0])) { ad.bxg[u] = ad.bxg[u] || {}; ad.bxg[u][q[0].slice(4)] = (ad.bxg[u][q[0].slice(4)] | 0) + q[1]; } }); adSave();
      console.log('[redeem] ' + u + ' ' + key); send(c, { t: 'rdm', ok: 1, key: key, r: { gold: gold, diamonds: dia, xp: xp, items: its.length ? Object.fromEntries(its) : null } });
    };
    if (r.single === true || r.single === 'true') {
      if (r.used || rdmLock.has(key)) return no('This code was already used.'); rdmLock.add(key);
      fbReq('PUT', u, function (e2) { rdmLock.delete(key); if (e2) return no('Could not claim the code. Try again.'); fin(); }, '/codes/' + key + '/used.json');
    } else fin();
  }, '/codes/' + key + '.json');
}
function srvItems(x) {            // "a,b:5" | ["a","b"] | {a:1,b:5}  ->  [[id, n]]
  let l = []; if (!x) return l;
  if (typeof x === 'string') l = x.split(',').map(function (y) { const q = y.trim().split(':'); return [q[0], +q[1] || 1]; });
  else if (Array.isArray(x)) l = x.map(function (y) { return Array.isArray(y) ? [String(y[0]), +y[1] || 1] : [String(y), 1]; });
  else if (typeof x === 'object') l = Object.keys(x).map(function (k) { return [k, +x[k] || 1]; });
  return l.filter(function (q) { return /^[A-Za-z0-9_\-]{1,60}$/.test(q[0]); }).map(function (q) { return [q[0], Math.max(1, Math.min(1e9, q[1] | 0))]; }).slice(0, 60);
}
/* SPECIAL BOXES, opened on the SERVER: it reads the box contents (built-in table below, or Firebase boxes/{id}), rolls the random box itself, checks the pick is really inside the box and tells the phone what it won. Every opening is counted per account; more openings than boxes the server knows were handed out (welcome gift, achievements, admin, codes) flags the account. */
const BOX_BUILTIN = {
  white_angel: { mode: 'pick', items: ['white_angel_wings', 'white_angel_pants', 'white_angel_armor', 'white_angel_gloves', 'white_angel_aura', 'white_angel_helmet'] },
  dark_angel: { mode: 'pick', items: ['cos_dka_wings', 'cos_dka_pants', 'cos_dka_armor', 'cos_dka_gloves', 'cos_dka_helm'] },
  gm_acc: { mode: 'pick', items: ['gm_necklace', 'gm_ring_l', 'gm_ring_r'] },
  gm_all: { mode: 'all', items: ['gm_necklace', 'gm_ring_l', 'gm_ring_r'] },
  angel_random: { mode: 'random', items: ['white_angel_wings', 'white_angel_pants', 'white_angel_armor', 'white_angel_gloves', 'white_angel_aura', 'white_angel_helmet', 'cos_dka_wings', 'cos_dka_pants', 'cos_dka_armor', 'cos_dka_gloves', 'cos_dka_helm'] }
};
function bxKnownGrants(u, id) {
  let n = (id === 'register' ? 1 : 0) + (id === 'white_angel' ? 2 : 0) + ((ad.bxg[u] && ad.bxg[u][id]) | 0);
  (ad.adjLog || []).forEach(function (r) { if (r && r.u === u && r.it && String(r.it).indexOf('box_' + id) >= 0) n += Math.max(1, r.cnt | 0); });
  return n;
}
function bxoHandle(c, m) {
  const u = c.vuid, no = function (msg) { send(c, { t: 'bxo', ok: 0, msg: msg }); }, now = Date.now();
  if (!u) return no('Log in to your account to open boxes.'); if (c.bxBusy || now - (c.bxT || 0) < 800) return no('Please wait a moment.'); c.bxT = now;
  const id = String(m.b || '').replace(/[^A-Za-z0-9_\-]/g, '').slice(0, 40); if (!id) return no('Unknown box.');
  const go = function (def) {
    if (!def) return no('The contents of this box have not loaded yet.');
    const mode = def.mode === 'all' || def.mode === 'random' ? def.mode : 'pick', list = srvItems(def.items), own = new Set(Array.isArray(m.own) ? m.own.map(String).slice(0, 400) : []);
    let out;
    if (mode === 'pick') { const q = list.filter(function (x) { return x[0] === String(m.p || ''); })[0]; if (!q) return no('That item is not in this box.'); out = [q]; }
    else if (mode === 'random') { const pool = list.filter(function (x) { return !own.has(x[0]); }); if (!pool.length) return no('You already own everything in this box.'); out = [pool[Math.floor(Math.random() * pool.length)]]; }
    else { out = list.filter(function (x) { return !own.has(x[0]); }); if (!out.length) return no('You already own everything in this box.'); }
    ad.bxo[u] = ad.bxo[u] || {}; ad.bxo[u][id] = (ad.bxo[u][id] | 0) + 1; adSave();
    if (ad.bxo[u][id] > bxKnownGrants(u, id) + 6) { ad.flags[u] = { t: now, n: String(c.name || '').slice(0, 20), why: ['Opened box "' + id + '" ' + ad.bxo[u][id] + ' times but only ' + bxKnownGrants(u, id) + ' were handed out (admin / codes / welcome / achievements)'], d: 0, g: 0 }; adSave(); console.log('[box] SUSPICIOUS ' + u + ' ' + id); }
    send(c, { t: 'bxo', ok: 1, b: id, mode: mode, got: out });
  };
  if (BOX_BUILTIN[id]) return go(BOX_BUILTIN[id]);
  c.bxBusy = true;
  fbReq('GET', undefined, function (err, d) { c.bxBusy = false; if (err) return no('Could not load the box. Try again.'); go(d && typeof d === 'object' ? d : null); }, '/boxes/' + id + '.json');
}
/* provenance check: premium costumes (>= 1000 diamonds) must leave a trace - an NPC purchase row (shoplog) or an admin gift. A save that simply lists them (edited / forged) leaves none. Runs on the FIRST time an account is seen, which is the gap a forged save used to slip through. */
function audProv(uid, costumes, cb) {
  const price = adRules.costumePrice || {}, prem = (costumes || []).filter(function (x) { return (price[x] | 0) >= 1000; });
  const sch = (costumes || []).filter(function (x) { return /^cos_sch_(og|as|ef)_(armor|pants|wings|gloves)$/.test(x); });   // School Uniform costumes: 3,000,000 GOLD each, bought from the School Uniform NPC (leaves a shoplog row)
  if (!prem.length && !sch.length) return cb(null);
  fbReq('GET', undefined, function (err, all) {
    if (err) return cb(null);                                    // cannot read the log: do not accuse
    const mine = []; Object.keys(all || {}).forEach(function (k) { const x = all[k]; if (x && x.u === uid && x.i) mine.push(String(x.i).toLowerCase()); });
    const gifts = {}; (ad.adjLog || []).forEach(function (r) { if (r && r.u === uid && r.it) String(r.it).split(/[,+ ]+/).forEach(function (z) { gifts[z] = 1; }); });
    const SN = { og: 'obsidian gate', as: 'aether spire', ef: 'ember forge' }, SK = { armor: 'uniform armor', pants: 'uniform pants', wings: 'flag wings', gloves: 'uniform gloves' };
    const unSch = sch.filter(function (id) { if (rcpHas(uid, id)) return false; const mt = /^cos_sch_(..)_(.+)$/.exec(id), nm = SN[mt[1]] + ' ' + SK[mt[2]]; return !gifts[id] && !mine.some(function (m) { return m.indexOf(nm) >= 0; }); });
    const un = prem.filter(function (id) {
      if (gifts[id] || rcpHas(uid, id)) return false; const nm = adNm(id).toLowerCase().replace(/^\[costume\]\s*/, '').replace(/\s*\([a-z]+\)\s*$/, '');
      return !mine.some(function (m) { return m.indexOf(nm) >= 0 || nm.indexOf(m) >= 0; });
    });
    let tot = 0; un.forEach(function (id) { tot += price[id] | 0; });
    const msg = []; if (tot >= 3000) msg.push(un.length + ' premium costume(s) worth ' + tot.toLocaleString('en-US') + ' diamonds with NO purchase record / gift: ' + un.slice(0, 6).map(adNm).join(', '));
    if (unSch.length >= 2) msg.push(unSch.length + ' School Uniform costume(s) (3,000,000 gold each) with NO purchase record / gift: ' + unSch.slice(0, 6).join(', '));
    cb(msg.length ? msg.join(' | ') : null);
  }, '/shoplog.json?orderBy=%22%24key%22&limitToLast=5000');
}
/* result: cb(err, {none} | {cur, upperD, flags, clean}) */
function audCheck(uid, cb) {
  audGet(uid, function (err, r) {
    if (err) return cb(err); if (!r) return cb(null, { none: true });
    const cur = audSnap(r.s, +r.raw.ts || 0); let a = ad.aud[uid];
    const im = audImpossible(r.s); if (im.score >= 2) {                    // impossible fresh account (edited save): flag, and ban + IP-ban when it is clear
      ad.flags[uid] = { t: Date.now(), n: String(r.raw.name || '').slice(0, 20), why: im.why, d: cur.d, g: cur.g }; adSave(); console.log('[audit] IMPOSSIBLE ' + uid + ' ' + im.why.join(' | '));
      if (im.score >= 4 && !ad.bans[uid]) { fbReq('PUT', { save: r.raw.save, ts: r.raw.ts || 0, t: Date.now() }, function () {}, '/backups/' + uid + '/bad.json'); adBan(uid, r.raw.name, 'Edited save (auto): ' + im.why[0]); adBanKick(uid); }
      return cb(null, { cur: cur, upperD: 0, flags: im.why, clean: false });
    }
    if (!a) {
      return audProv(uid, cur.c, function (why) {
        if (why) { ad.flags[uid] = { t: Date.now(), n: String(r.raw.name || '').slice(0, 20), why: [why], d: cur.d, g: cur.g }; adSave(); console.log('[audit] FLAG(first sight) ' + uid + ' ' + why); fbReq('PUT', { save: r.raw.save, ts: r.raw.ts || 0, t: Date.now() }, function () {}, '/backups/' + uid + '/bad.json'); return cb(null, { cur: cur, upperD: 0, flags: [why], clean: false }); }
        ad.aud[uid] = { good: cur, bi: 0, slots: [], n: String(r.raw.name || '').slice(0, 20) }; audBackup(uid, r.raw, cur); cb(null, { cur: cur, upperD: cur.d, flags: [], clean: true });
      });
    }
    audGains(uid, a.good.t, function (e2, gain) {
      if (e2) return cb(e2);
      const base = a.good, explained = (ad.gain[uid] | 0) + gain, upperD = base.d + explained + AUD_SLACK, flags = [];
      if (cur.d > upperD) flags.push('Diamonds ' + base.d + ' → ' + cur.d + ' (+' + (cur.d - base.d) + ', only +' + explained + ' explained)');
      const nc = cur.c.filter(function (x) { return base.c.indexOf(x) < 0; });
      if (nc.length) { let cost = 0; nc.forEach(function (x) { cost += (adRules.costumePrice && adRules.costumePrice[x]) | 0; }); const paid = Math.max(0, base.d + explained - cur.d); if (cost - paid > 300) flags.push(nc.length + ' new costume(s) not paid for: ' + nc.slice(0, 6).map(adNm).join(', ')); else if (nc.length >= 6) flags.push(nc.length + ' new costumes at once'); }
      if (cur.own - base.own > 80) flags.push('Gear count +' + (cur.own - base.own));
      Object.keys(cur.inv).forEach(function (k) { if (cur.inv[k] - (base.inv[k] | 0) > 3000) flags.push(adNm(k) + ' +' + (cur.inv[k] - (base.inv[k] | 0))); });
      if (cur.g > base.g * 20 + 2e7) flags.push('Gold ' + base.g + ' → ' + cur.g);
      a.n = String(r.raw.name || a.n || '').slice(0, 20);
      if (flags.length) {
        if (!ad.flags[uid]) { fbReq('PUT', { save: r.raw.save, ts: r.raw.ts || 0, t: Date.now() }, function () {}, '/backups/' + uid + '/bad.json'); }
        ad.flags[uid] = { t: Date.now(), n: a.n, why: flags.slice(0, 8), d: cur.d, g: cur.g }; adSave(); console.log('[audit] FLAG ' + uid + ' ' + flags.join(' | '));
        if (ad.auto && !ad.bans[uid]) audRestore(uid, function (er, msg) { console.log('[audit] auto restore ' + uid + ': ' + (er ? er.message : msg)); });
        return cb(null, { cur: cur, upperD: upperD, flags: flags, clean: false });
      }
      a.good = cur; ad.gain[uid] = 0; delete ad.flags[uid];
      if (!a.bt || Date.now() - a.bt > 10 * 60 * 1000) audBackup(uid, r.raw, cur); else adSave();
      cb(null, { cur: cur, upperD: cur.d + AUD_SLACK, flags: [], clean: true });
    });
  });
}
function audRestore(uid, cb) {
  const a = ad.aud[uid], sl = a && a.slots && a.slots.slice().sort(function (x, y) { return y.t - x.t; })[0]; if (!sl) return cb(new Error('no clean backup yet for this account'));
  fbReq('GET', undefined, function (e1, b) {
    if (e1 || !b || !b.save) return cb(e1 || new Error('backup empty'));
    fbReq('GET', undefined, function (e2, u) {
      if (e2) return cb(e2); u = u || {};
      fbReq('PUT', { save: b.save, ts: Date.now(), sid: 'admin', name: u.name || a.n || '', lvl: u.lvl | 0, email: u.email || '' }, function (e3) {
        if (e3) return cb(e3);
        const s2 = adSave2({ save: b.save }); if (s2) a.good = audSnap(s2, 0); ad.gain[uid] = 0; delete ad.flags[uid]; adSave();
        cb(null, 'restored the clean save from ' + new Date(sl.t).toISOString().slice(0, 16).replace('T', ' ') + ' UTC (diamonds ' + sl.d + ', gold ' + sl.g + '). The player gets it the next time they log in.');
      }, '/users/' + uid + '.json');
    }, '/users/' + uid + '.json');
  }, '/backups/' + uid + '/s' + sl.i + '.json');
}
function audAccept(uid, cb) {          // "this is fine": make the current cloud save the new clean baseline
  audGet(uid, function (err, r) { if (err || !r) return cb(err || new Error('no save')); const cur = audSnap(r.s, +r.raw.ts || 0); ad.aud[uid] = ad.aud[uid] || { bi: 0, slots: [] }; ad.aud[uid].good = cur; ad.gain[uid] = 0; delete ad.flags[uid]; audBackup(uid, r.raw, cur); cb(null, 'current save accepted as the clean baseline'); });
}
/* =====================================================================================
   TRADE VERIFICATION (server side)
   The old trade trusted both phones: a modified game could "offer" items / gold it does not own and the other phone simply added them.
   Now the server holds back the final confirmation (tc k:2) of BOTH players until it has checked each player's offer against that
   player's own cloud save:
     - gold, stackable items and every gear piece (base, upgrade, stars, stat rolls, certificates) must really be in the save,
     - the account must not be flagged / impossible (level without kills ...) / banned and must be a verified login,
     - anti-duplication: after a completed trade the save must show the items gone before the same items can be offered again,
     - if either side fails, the trade is cancelled for both and written to the Trade Records page as BLOCKED.
   The players' phones only swap items when both confirmations arrive, so nothing is swapped unless both sides pass.
   ===================================================================================== */
const TR_SLACK = { hp_potion: 999, mp_potion: 999 };            // bulk consumables can be bought/dropped between trade and save, so they get a tolerance
function trBase(id) { return String(id).split('~')[0]; }
function trCleanOffer(p) {
  const o = { g: Math.max(0, Math.min(1e12, Math.floor(+p.g || 0))), it: [] };
  (Array.isArray(p.it) ? p.it : []).slice(0, 30).forEach(function (w) {
    if (!w) return;
    if (w.k === 'g' && w.d && typeof w.d === 'object') {
      let cu = ''; try { cu = w.d.c && typeof w.d.c === 'object' ? JSON.stringify(w.d.c).slice(0, 3000) : ''; } catch (e) {}
      o.it.push({ k: 'g', d: { b: String(w.d.b || '').slice(0, 60), u: w.d.u | 0, s: w.d.s | 0, m: +w.d.m || 1, c: cu, r: (Array.isArray(w.d.r) ? w.d.r : []).slice(0, 12).filter(Array.isArray).map(function (r) { return [String(r[0]), +r[1] || 0]; }) } });
    } else if (w.k === 'i') o.it.push({ k: 'i', id: String(w.id || '').slice(0, 60), n: Math.max(0, w.n | 0) });
  });
  return o;
}
/* null-result = the offer is covered by the save; otherwise {msg, fatal}; on success returns {ok:true, snap} */
function trCheckSave(uid, r, off) {
  const s = r.s, fatal = function (m) { return { msg: m, fatal: true }; }, soft = function (m) { return { msg: m }; };
  const NOSYNC = 'The server could not confirm that you own everything you offered. Wait a few seconds for your game to save, then try again.';
  if (ad.flags[uid]) return fatal('Your account is under review, so trading is turned off for now.');
  const im = audImpossible(s);
  if (im.score >= 2) { ad.flags[uid] = { t: Date.now(), n: String(r.raw.name || s.name || '').slice(0, 20), why: im.why, d: s.diamonds | 0, g: Math.round(+s.gold || 0) }; adSave(); console.log('[trade] impossible account ' + uid + ': ' + im.why.join(' | ')); return fatal('Your account is under review, so trading is turned off for now.'); }
  const gold = Math.max(0, Math.round(+s.gold || 0)), inv = (s.inv && typeof s.inv === 'object') ? s.inv : {};
  if (off.g > gold) return soft(NOSYNC);
  const need = {}; off.it.forEach(function (x) { if (x.k === 'i') need[x.id] = (need[x.id] | 0) + x.n; });
  const ids = Object.keys(need);
  for (let i = 0; i < ids.length; i++) if ((inv[ids[i]] | 0) < need[ids[i]]) return soft(NOSYNC);
  const owned = Array.isArray(s.owned) ? s.owned.map(String) : [], rolls = (s.rolls && typeof s.rolls === 'object') ? s.rolls : {}, upg = s.upg || {}, stars = s.stars || {}, used = {}, gearIds = [];
  for (let i = 0; i < off.it.length; i++) {
    const x = off.it[i]; if (x.k !== 'g') continue; const d = x.d; let hit = '';
    for (let j = 0; j < owned.length && !hit; j++) {
      const id = owned[j]; if (used[id] || trBase(id) !== d.b) continue;
      const sv = rolls[id] || {}, sr = Array.isArray(sv.r) ? sv.r : [];
      if ((upg[id] | 0) < d.u || (stars[id] | 0) < d.s || (+sv.bm || 1) < d.m - 1e-9) continue;
      if (!d.r.every(function (o) { return sr.some(function (q) { return Array.isArray(q) && String(q[0]) === o[0] && (+q[1]) >= o[1] * 0.999 - 1e-9; }); })) continue;
      if (d.c) { let sc = ''; try { sc = sv.cu && typeof sv.cu === 'object' ? JSON.stringify(sv.cu) : ''; } catch (e) {} if (sc !== d.c) continue; }
      hit = id;
    }
    if (!hit) return soft(NOSYNC);
    used[hit] = 1; gearIds.push(hit);
  }
  /* anti-duplication: things traded away earlier must be gone from the save (the save must also be newer than the last trade) */
  const L = ad.trl && ad.trl[uid], now = Date.now(), ts = +r.raw.ts || 0, stale = 'Your last trade is not saved yet. Wait a few seconds for your game to save, then try again.', dup = 'Your save still shows items from your last trade, so this trade was stopped.';
  if (L) {
    let waiting = false, bad = false;
    ids.forEach(function (k) { const e = L.inv[k]; if (!e) return; if (now - e.t > 30 * 60000) { delete L.inv[k]; return; } if (ts <= e.ts) { waiting = true; return; } if ((inv[k] | 0) > e.b - e.n + (TR_SLACK[k] | 0)) bad = true; else delete L.inv[k]; });
    gearIds.forEach(function (id) { const e = L.gear[id]; if (!e) return; if (now - e.t > 30 * 60000) { delete L.gear[id]; return; } if (ts <= e.ts) waiting = true; else bad = true; });
    if (off.g > 0 && L.g) { const e = L.g; if (now - e.t > 30 * 60000) L.g = null; else if (ts <= e.ts) waiting = true; else if (gold > e.b - e.n + Math.max(5e6, 0.15 * e.b)) bad = true; else L.g = null; }
    if (bad) return { msg: dup, dup: true };
    if (waiting) return soft(stale);
  }
  const snap = { ts: ts, inv: {}, gear: gearIds, g: off.g > 0 ? { b: gold, n: off.g } : null };
  ids.forEach(function (k) { snap.inv[k] = { b: inv[k] | 0, n: need[k] }; });
  return { ok: true, snap: snap };
}
function trVerify(c, st, cb) {            // cb(null, snap) = ok;  cb(reason) = blocked
  const off = st.off; if (!off.g && !off.it.length) return cb(null, null);
  if (!FB_SECRET) return cb(null, null);                                                  // cannot check without the Firebase key (the admin page already warns about it)
  const uid = c.uid; if (!uid || (FB_API_KEY && c.vuid !== uid)) return cb('Please update the game and log in again to trade.');
  if (ad.bans[uid]) return cb('This account cannot trade.');
  let tries = 0;
  const go = function () {
    audGet(uid, function (err, r) {
      if (err || !r) { if (++tries < 3) return setTimeout(go, 2000); return cb(err ? 'The server could not read your save, please try again in a moment.' : 'No cloud save found for your account - log in again.'); }
      const res = trCheckSave(uid, r, off);
      if (res.ok) return cb(null, res.snap);
      if (res.fatal || res.dup && tries >= 1 || ++tries >= 3) return cb(res.msg);
      setTimeout(go, 2600);
    });
  };
  go();
}
function trRecord(c, st) {                 // after a COMPLETED trade: remember what this account gave away
  const uid = c.uid, sn = st.snap; if (!uid || !sn) return; ad.trl = ad.trl || {}; const L = ad.trl[uid] || (ad.trl[uid] = { inv: {}, gear: {}, g: null }), now = Date.now();
  Object.keys(sn.inv).forEach(function (k) { L.inv[k] = { b: sn.inv[k].b, n: sn.inv[k].n, t: now, ts: sn.ts }; });
  sn.gear.forEach(function (id) { L.gear[id] = { t: now, ts: sn.ts }; });
  if (sn.g && sn.g.n > 0) L.g = { b: sn.g.b, n: sn.g.n, t: now, ts: sn.ts };
}
function trBlock(c, o, why, st) {
  console.log('[trade] BLOCKED ' + (c.name || '?') + ' (' + (c.uid || '?') + ') -> ' + (o.name || '?') + ': ' + why);
  try { rcLog({ ty: 'blocked', a: c.name, au: c.uid || '', b: o.name, bu: o.uid || '', ag: st.off.g, ai: rcItems(st.off.it), why: String(why).slice(0, 200) }); } catch (e) {}
  c.trS = o.trS = null; c.rcK = o.rcK = c.rcO = o.rcO = null;
  send(c, { t: 'trb', msg: 'Trade stopped by the server: ' + why }); send(o, { t: 'trb', msg: 'The server stopped this trade because ' + (c.name || 'the other player') + '\'s offer could not be verified. Nothing was exchanged.' });
  send(c, { t: 'tx', from: o.id, fn: o.name, p: {} }); send(o, { t: 'tx', from: c.id, fn: c.name, p: {} });          // older games only understand "cancelled"
}
function trRelease(c, o) {
  const a = c.trS, b = o.trS; if (!a || !b || !a.ok || !b.ok || a.peer !== o.id || b.peer !== c.id || !a.k2 || !b.k2) return;
  if (!a.rel) { a.rel = b.rel = true; try { rcTrade(c, o, 'tc', a.k2); rcTrade(o, c, 'tc', b.k2); } catch (e) { console.log('[rectrans] ' + e.message); } trRecord(c, a); trRecord(o, b); }
  send(o, { t: 'tc', from: c.id, fn: c.name, p: a.k2 }); send(c, { t: 'tc', from: o.id, fn: o.name, p: b.k2 });
}
function trOnReady(c, o, p) {
  let st = c.trS; if (!st || st.peer !== o.id) st = c.trS = { peer: o.id, off: { g: 0, it: [] }, ov: 0, ok: false, k2: null, busy: false };
  if ((p.mv | 0) !== st.ov) { if (st.ok && st.rel) return trRelease(c, o); return trBlock(c, o, 'your trade window was out of sync. Please start the trade again.', st); }
  st.k2 = p; if (st.ok) return trRelease(c, o);
  if (st.busy) return; st.busy = true;
  trVerify(c, st, function (why, snap) { st.busy = false; if (c.trS !== st || !o.open) return; if (why) return trBlock(c, o, why, st); st.ok = true; st.snap = snap; trRelease(c, o); });
}
/* market purchase gate: buyer must really have the money (audited), and the account must not be flagged */
function audGate(c, price, cur, done) {
  if (!FB_SECRET) return done(null);                                              // cannot check without the Firebase key (admin page shows a warning)
  if (FB_API_KEY && c.vuid !== c.uid) return done('Please update the game and log in again to use the Market Place.');
  if (ad.flags[c.uid]) return done('Your account is under review. Please contact the game admin.');
  audCheck(c.uid, function (err, res) {
    if (err) return done('Could not check your account right now. Try again in a moment.');
    if (res.none) return done('Your progress is not saved to the cloud yet. Wait a few seconds and try again.');
    if (!res.clean) return done('Your account is under review. Please contact the game admin.');
    let spent = 0; ad.pend[c.uid] = (ad.pend[c.uid] || []).filter(function (x) { return Date.now() - x.t < 8000; }); ad.pend[c.uid].forEach(function (x) { if (x.cur === cur) spent += x.p; });
    const have = (cur === 'd' ? Math.min(res.cur.d, res.upperD) : res.cur.g) - spent;
    if (have < price) return done('Your saved balance is too low. Wait a few seconds for your game to sync, then try again.');
    done(null);
  });
}
setInterval(function () {           // audit one online account every 3 seconds, each at most every 5 minutes
  if (!FB_SECRET) return; let pick = null;
  clients.forEach(function (c) { const u = c.uid; if (pick || !u || !c.open || !c.joined || ad.bans[u]) return; if (FB_API_KEY && c.vuid !== u) return; if (Date.now() - (ad.audT[u] || 0) > AUD_EVERY) pick = u; });
  if (pick) { ad.audT[pick] = Date.now(); audCheck(pick, function (e) { if (e) console.log('[audit] ' + pick + ': ' + e.message); }); }
}, 3000);
function adNm(id) { id = String(id || ''); return adNames[id] || adNames[id.split('~')[0]] || id; }
function adSave2(o) { try { const s = String(o.save || ''); return JSON.parse(s.indexOf('AC1.') === 0 ? s.slice(s.indexOf('.', 4) + 1) : s); } catch (e) { return null; } }
/* read-only view of ONE player's cloud save (the save itself is plain JSON behind a signature) */
function adView(uid, K, cb) {
  fbReq('GET', undefined, function (err, u) {
    if (err) return cb('<p style="color:#f99">Could not read the account: ' + adEsc(err.message) + '</p>');
    if (!u) return cb('<p style="color:#f99">No cloud save found for that id.</p>');
    const s = adSave2(u); if (!s) return cb('<p style="color:#f99">The save could not be read.</p>');
    const num = function (n) { return Math.round(+n || 0).toLocaleString('en-US'); }, list = function (arr) { return arr.length ? arr.join(', ') : '-'; };
    let h = '<h3>' + adEsc(u.name || s.name || '?') + ' <small style="color:#888">Lv ' + num(s.lvl) + '</small>' + (ad.bans[uid] ? ' <span style="color:#f88">BANNED</span>' : '') + '</h3>';
    h += '<p>Account id: <small>' + adEsc(uid) + '</small><br>Email: <b>' + adEsc(u.email || '-') + '</b><br>Last cloud save: ' + (u.ts ? new Date(+u.ts).toLocaleString() : '-') + '<br>Anti-cheat strikes in save: <b>' + num(s.ac) + '</b> &nbsp; Rebirths: ' + num(s.reb) + ' &nbsp; Kills: ' + num(typeof s.kills === 'object' ? Object.values(s.kills || {}).reduce(function (a, b) { return a + (b | 0); }, 0) : s.kills) + '</p>';
    h += '<p style="font-size:17px">💰 <b>' + num(s.gold) + '</b> gold &nbsp; 💎 <b style="color:#5fe3ff">' + num(s.diamonds) + '</b> diamonds</p>';
    h += '<p><a style="color:#f88" onclick="return confirm(\'Ban this account?\')" href="/admin/ban?uid=' + encodeURIComponent(uid) + '&n=' + encodeURIComponent(u.name || '') + '&why=cheating&key=' + K + '">[BAN this account]</a> &nbsp; <a style="color:#7cf" href="/admin/save?uid=' + encodeURIComponent(uid) + '&key=' + K + '">[raw save JSON]</a></p>';
    const eq = s.equip || {}; h += '<h4>Wearing</h4><p>' + list(Object.keys(eq).filter(function (k) { return eq[k]; }).map(function (k) { return '<b>' + adEsc(k) + '</b>: ' + adEsc(adNm(eq[k])); })) + '</p>';
    const cw = s.costumeWorn || {}; h += '<h4>Costumes worn</h4><p>' + list(Object.keys(cw).map(function (k) { return adEsc(adNm(cw[k])); })) + '</p>';
    const cs = s.costumes || []; h += '<h4>Costumes owned (' + cs.length + ')</h4><p>' + list(cs.map(function (c) { return adEsc(adNm(c)); })) + '</p>';
    const pets = Object.keys(s.pets || {}); h += '<h4>Pets (' + pets.length + ')</h4><p>' + list(pets.map(function (p) { return adEsc(adNm(p)) + ' L' + ((s.pets[p] || {}).lvl | 0); })) + '</p>';
    const own = s.owned || [], cnt = {}; own.forEach(function (x) { const b = String(x).split('~')[0]; cnt[b] = (cnt[b] || 0) + 1; });
    h += '<h4>Bag items (' + own.length + ')</h4><p>' + list(Object.keys(cnt).sort(function (a, b) { return cnt[b] - cnt[a]; }).map(function (b) { return adEsc(adNm(b)) + ' x' + cnt[b]; })) + '</p>';
    const inv = s.inv || {}; h += '<h4>Potions / materials</h4><p>' + list(Object.keys(inv).filter(function (k) { return inv[k]; }).map(function (k) { return adEsc(adNm(k)) + ' x' + num(inv[k]); })) + '</p>';
    const mounts = s.mounts || []; h += '<h4>Mounts</h4><p>' + list((Array.isArray(mounts) ? mounts : Object.keys(mounts)).map(function (m) { return adEsc(adNm(m)); })) + '</p>';
    const codes = s.codes || []; h += '<h4>Redeem codes used (' + (Array.isArray(codes) ? codes.length : Object.keys(codes).length) + ')</h4><p>' + adEsc(list(Array.isArray(codes) ? codes : Object.keys(codes))) + '</p>';
    cb(h);
  }, '/users/' + uid + '.json');
}
function adEsc(s) { return String(s).replace(/[&<>"]/g, function (ch) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[ch]; }); }
function adRooms() { const r = {}; clients.forEach(function (c) { if (c.joined && c.open) (r[c.room] || (r[c.room] = [])).push(c); }); return r; }
/* ---------- ADMIN: e-mail all registered players (game update / promotions) ----------
   Uses the Brevo (ex-Sendinblue) HTTPS API - free plan = 300 mails/day, no domain needed, just a verified sender address.
   Render env vars:  BREVO_API_KEY (an API key v3),  MAIL_FROM (the verified sender e-mail),  MAIL_NAME (optional, shown as the sender name).
   Every mail carries an Unsubscribe link (/unsub); unsubscribed addresses are skipped next time. */
const MAIL_KEY = String(process.env.BREVO_API_KEY || ''), MAIL_FROM = String(process.env.MAIL_FROM || ''), MAIL_NAME = String(process.env.MAIL_NAME || 'RanCraft');
let mailJob = null;
function mailSig(e) { return crypto.createHmac('sha256', ADMIN_KEY || 'x').update(String(e).toLowerCase()).digest('hex').slice(0, 24); }
function mailUnsub(req, res) {
  const u = new URL(req.url, 'http://x'), e = String(u.searchParams.get('e') || '').toLowerCase().slice(0, 120), ok = ADMIN_KEY && u.searchParams.get('s') === mailSig(e);
  if (ok) { ad.mailOff = ad.mailOff || {}; ad.mailOff[e] = Date.now(); adSave(); }
  res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
  res.end('<meta name=viewport content="width=device-width,initial-scale=1"><body style="font:16px sans-serif;padding:24px;text-align:center">' + (ok ? 'You have been unsubscribed. You will no longer receive game news e-mails.' : 'This unsubscribe link is not valid.') + '</body>');
}
function mailSend(to, subject, text, base, cb) {
  const sig = mailSig(to), link = base + '/unsub?e=' + encodeURIComponent(to) + '&s=' + sig;
  const html = '<div style="font:15px/1.5 sans-serif;max-width:560px;margin:auto">' + adEsc(text).replace(/\n/g, '<br>') + '<hr style="margin-top:24px;border:0;border-top:1px solid #ddd"><p style="color:#888;font-size:12px">You get this because you have a ' + adEsc(MAIL_NAME) + ' account. <a href="' + link + '">Unsubscribe</a></p></div>';
  const body = JSON.stringify({ sender: { name: MAIL_NAME, email: MAIL_FROM }, to: [{ email: to }], subject: subject, htmlContent: html, textContent: text + '\n\nUnsubscribe: ' + link });
  const rq = require('https').request('https://api.brevo.com/v3/smtp/email', { method: 'POST', headers: { 'api-key': MAIL_KEY, 'Content-Type': 'application/json', 'Accept': 'application/json', 'Content-Length': Buffer.byteLength(body) }, timeout: 15000 }, function (rs) {
    let b = ''; rs.on('data', function (d) { b += d; }); rs.on('end', function () { cb(rs.statusCode >= 200 && rs.statusCode < 300 ? null : new Error('HTTP ' + rs.statusCode + ' ' + b.slice(0, 120))); });
  });
  rq.on('error', cb); rq.on('timeout', function () { rq.destroy(new Error('timeout')); }); rq.write(body); rq.end();
}
function mailList(cb) {       // every uid from Firebase, then each one's saved e-mail (deduplicated, lower-case)
  fbReq('GET', undefined, function (e, ids) {
    if (e) return cb(e); const uids = Object.keys(ids || {}), out = {}; let i = 0, run = 0, done = 0;
    if (!uids.length) return cb(null, []);
    (function pump() {
      while (run < 6 && i < uids.length) { run++; const uid = uids[i++]; fbReq('GET', undefined, function (e2, em) { run--; done++; if (!e2 && typeof em === 'string' && /^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(em)) out[em.toLowerCase()] = 1; if (done === uids.length) cb(null, Object.keys(out)); else pump(); }, '/users/' + uid + '/email.json'); }
    })();
  }, '/users.json?shallow=true');
}
function mailStart(subject, text, base, test) {
  mailJob = { subject: subject, total: 0, sent: 0, fail: 0, skipped: 0, last: '', state: 'reading accounts', t: Date.now() };
  const job = mailJob;
  const go = function (list) {
    job.total = list.length; job.state = 'sending'; let i = 0;
    (function next() {
      if (i >= list.length) { job.state = 'finished'; return; }
      const to = list[i++];
      if ((ad.mailOff || {})[to] && !test) { job.skipped++; return setTimeout(next, 0); }
      mailSend(to, subject, text, base, function (e) { if (e) { job.fail++; job.last = to + ': ' + e.message; } else job.sent++; setTimeout(next, 350); });
    })();
  };
  if (test) return go([test]);
  mailList(function (e, list) { if (e) { job.state = 'failed: ' + e.message; return; } go(list); });
}
function adRulesUpload(req, res) {      // POST /admin/rules?key=ADMIN_KEY  body = JSON text { rules:{costumePrice,costumeGold,costumeFrag}, names:{id:name} }  (sent by the Item Editor "Upload to server"; text/plain so the browser needs no preflight)
  const H = { 'Content-Type': 'application/json', 'Access-Control-Allow-Origin': '*' }, done = function (code, o) { res.writeHead(code, H); res.end(JSON.stringify(o)); };
  if (req.method === 'OPTIONS') { res.writeHead(204, { 'Access-Control-Allow-Origin': '*', 'Access-Control-Allow-Headers': '*', 'Access-Control-Allow-Methods': 'POST, GET, OPTIONS' }); return res.end(); }
  const q = new URL(req.url, 'http://x').searchParams; if (!ADMIN_KEY) return done(404, { ok: 0, msg: 'Admin is disabled (set ADMIN_KEY on the server).' });
  if (q.get('key') !== ADMIN_KEY) return done(403, { ok: 0, msg: 'Wrong admin key.' });
  if (req.method !== 'POST') return done(200, { ok: 1, costumes: Object.keys(adRules.costumePrice || {}).length, gold: Object.keys(adRules.costumeGold || {}).length, names: Object.keys(adNames).length });
  let b = '', big = false; req.on('data', function (d) { b += d; if (b.length > 3e6) { big = true; req.destroy(); } });
  req.on('end', function () {
    if (big) return; let o; try { o = JSON.parse(b); } catch (e) { return done(400, { ok: 0, msg: 'Bad data.' }); }
    const r = o && o.rules; if (!r || typeof r.costumePrice !== 'object' || !Object.keys(r.costumePrice).length) return done(400, { ok: 0, msg: 'No costume prices in the upload (refused so the old table is kept).' });
    const num = function (x) { const out = {}; Object.keys(x || {}).slice(0, 5000).forEach(function (k) { if (/^[A-Za-z0-9_\-]{1,60}$/.test(k) && isFinite(+x[k]) && +x[k] >= 0) out[k] = Math.round(+x[k]); }); return out; };
    const rules = { costumePrice: num(r.costumePrice), costumeGold: num(r.costumeGold), costumeFrag: {} };
    Object.keys(r.costumeFrag || {}).slice(0, 2000).forEach(function (k) { const v = r.costumeFrag[k]; if (/^[A-Za-z0-9_\-]{1,60}$/.test(k) && Array.isArray(v)) rules.costumeFrag[k] = [String(v[0]).slice(0, 40), v[1] | 0]; });
    const names = Object.assign({}, adNames); let nn = 0;
    Object.keys(o.names || {}).slice(0, 8000).forEach(function (k) { if (!/^[A-Za-z0-9_\-~]{1,60}$/.test(k)) return; const nm = String(o.names[k] || '').slice(0, 60); if (!nm) return; const tag = /\s\[[A-Za-z]+\]$/.exec(names[k] || ''); names[k] = nm + (tag && !/\s\[[A-Za-z]+\]$/.test(nm) ? tag[0] : ''); nn++; });
    try { const dd = process.env.DATA_DIR || __dirname; fs.writeFileSync(path.join(dd, 'item_rules.json'), JSON.stringify(rules)); fs.writeFileSync(path.join(dd, 'item_names.json'), JSON.stringify(names)); } catch (e) { return done(500, { ok: 0, msg: 'Could not save on the server: ' + e.message }); }
    adRules = rules; adNames = names; console.log('[rules] uploaded: ' + Object.keys(rules.costumePrice).length + ' diamond costumes, ' + Object.keys(rules.costumeGold).length + ' gold costumes, ' + nn + ' names');
    done(200, { ok: 1, costumes: Object.keys(rules.costumePrice).length, gold: Object.keys(rules.costumeGold).length, names: nn });
  });
}
function adHttp(req, res) {
  if (new URL(req.url, 'http://x').pathname.replace(/\/+$/, '') === '/admin/rules') return adRulesUpload(req, res);
  const u = new URL(req.url, 'http://x'), q = u.searchParams, T = { 'Content-Type': 'text/html; charset=utf-8' };
  if (!ADMIN_KEY) { res.writeHead(404, { 'Content-Type': 'text/plain' }); res.end('Admin is disabled. Set the ADMIN_KEY environment variable on the server.'); return; }
  if (q.get('key') !== ADMIN_KEY) { res.writeHead(403, { 'Content-Type': 'text/plain' }); res.end('Wrong key.'); return; }
  const K = encodeURIComponent(ADMIN_KEY), P = u.pathname.replace(/\/+$/, ''); let note = '';
  if (P === '/admin/reload') { let n = 0; clients.forEach(function (c) { if (c.joined && c.open) { send(c, { t: 'reload' }); n++; } }); note = 'Reload sent to ' + n + ' players. (Only phones that already have the new script can react.)'; }
  else if (P === '/admin/maint') {
    ad.maint = q.get('on') === '1'; if (q.get('msg')) ad.msg = String(q.get('msg')).slice(0, 120); adSave();
    if (ad.maint) { clients.forEach(function (c) { send(c, { t: 'maint', msg: ad.msg }); }); setTimeout(function () { clients.forEach(function (c) { try { c.sock.end(); } catch (e) {} }); }, 400); }
    note = 'Maintenance is now ' + (ad.maint ? 'ON - everyone was kicked and nobody can join.' : 'OFF - players can join again.');
  }
  else if (P === '/admin/revoke') {
    const item = String(q.get('item') || '').replace(/[^A-Za-z0-9_\-]/g, '').slice(0, 60), n = Math.max(1, Math.min(1e9, parseInt(q.get('n'), 10) || 1)), room = String(q.get('room') || '').replace(/[^A-Za-z0-9_\-]/g, ''), uid = String(q.get('uid') || '').replace(/[^A-Za-z0-9_\-]/g, '').slice(0, 64), mins = Math.max(1, Math.min(1440, parseInt(q.get('mins'), 10) || 180));
    const tg = new Map();
    if (uid) tg.set(uid, uid);
    if (room) { clients.forEach(function (c) { if (c.joined && c.open && c.room === room && c.uid) tg.set(c.uid, c.name); }); seen.forEach(function (v, k) { if (v.room === room && Date.now() - v.t <= mins * 60000) tg.set(k, v.n); }); }
    if (!item || !tg.size) note = 'Nothing done: need an item id and a room or uid with at least one player.';
    else {
      tg.forEach(function (nm, k) { const r = { k: 'r' + (++ad.seq), it: item, n: n }; (ad.rv[k] || (ad.rv[k] = [])).push(r); clients.forEach(function (c) { if (c.uid === k && c.joined && c.open) send(c, { t: 'rv', k: r.k, it: r.it, n: r.n }); }); });
      adSave(); note = 'Rollback queued: remove up to ' + n + ' x ' + item + ' from ' + tg.size + ' players: ' + Array.from(tg.values()).join(', ') + '. It applies when each player is on the NEW script (now if online, otherwise next login).';
    }
  }
  else if (P === '/admin/ban') { const bu = String(q.get('uid') || '').replace(/[^A-Za-z0-9_\-]/g, '').slice(0, 64); if (bu) { adBan(bu, q.get('n'), q.get('why')); note = 'BANNED ' + (q.get('n') || bu) + '. They are kicked now and cannot log in or play again.'; } else note = 'Nothing done: need the account id (uid).'; }
  else if (P === '/admin/unbanip') { const ip = String(q.get('ip') || ''); if (ad.ipBans[ip]) { delete ad.ipBans[ip]; adSave(); note = 'IP ' + ip + ' unbanned.'; } }
  else if (P === '/admin/unban') { const bu = String(q.get('uid') || '').replace(/[^A-Za-z0-9_\-]/g, '').slice(0, 64); if (bu) { adUnban(bu); note = 'Unbanned ' + bu + '.'; } }
  else if (P === '/admin/save') { const vu = String(q.get('uid') || '').replace(/[^A-Za-z0-9_\-]/g, '').slice(0, 64); fbReq('GET', undefined, function (e, u) { res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' }); const s = u && adSave2(u); res.end(JSON.stringify(e ? { error: e.message } : s ? { name: u.name, email: u.email, save: s } : { error: 'not found' }, null, 1)); }, '/users/' + vu + '.json'); return; }
  else if (P === '/admin/view' || P === '/admin/find') {
    const vu = String(q.get('uid') || '').replace(/[^A-Za-z0-9_\-]/g, '').slice(0, 64), nm = String(q.get('name') || '').trim().toLowerCase();
    const shell = function (inner) { res.writeHead(200, T); res.end('<meta name=viewport content="width=device-width,initial-scale=1"><body style="font:15px sans-serif;background:#111;color:#eee;padding:12px;max-width:640px;margin:auto"><p><a style="color:#7cf" href="/admin?key=' + K + '">&larr; Admin</a></p>' + inner + '</body>'); };
    if (vu) return adView(vu, K, shell);
    return fbReq('GET', undefined, function (e, bd) { if (e || !bd) return shell('<p style="color:#f99">Could not read the board.</p>'); const hit = Object.keys(bd).filter(function (k) { return String((bd[k] || {}).n || '').toLowerCase().indexOf(nm) >= 0; }).slice(0, 30); shell('<h3>Players matching "' + adEsc(nm) + '"</h3>' + (hit.length ? hit.map(function (k) { return '<p>' + adEsc(bd[k].n) + ' Lv' + (bd[k].l | 0) + ' 💎' + (bd[k].d | 0).toLocaleString('en-US') + ' <a style="color:#7cf" href="/admin/view?uid=' + encodeURIComponent(k) + '&key=' + K + '">[view account]</a></p>'; }).join('') : '<p>No player found. (Only players who opened the new game version appear on the board.)</p>')); }, '/board.json');
  }
  else if (P === '/admin/mk') { ad.mkOff = q.get('off') === '1'; adSave(); note = 'Market Place is now ' + (ad.mkOff ? 'CLOSED (nobody can list or buy; collecting earnings still works).' : 'OPEN.'); }
  else if (P === '/admin/restore' || P === '/admin/accept') {
    const vu = String(q.get('uid') || '').replace(/[^A-Za-z0-9_\-]/g, '').slice(0, 64), sh = function (t) { res.writeHead(200, T); res.end('<meta name=viewport content="width=device-width,initial-scale=1"><body style="font:15px sans-serif;background:#111;color:#eee;padding:12px;max-width:640px;margin:auto"><p><a style="color:#7cf" href="/admin?key=' + K + '">&larr; Admin</a></p><p>' + adEsc(t) + '</p></body>'); };
    if (!vu) return sh('Need a uid.');
    return (P === '/admin/restore' ? audRestore : audAccept)(vu, function (e, msg) { sh(e ? 'Failed: ' + e.message : (P === '/admin/restore' ? 'Account ' : 'Account ') + vu + ': ' + msg); });
  }
  else if (P === '/admin/crstart') { if (cr.on) note = 'The World Boss is already running.'; else { crStart('force' + Date.now(), gwNow() + CR_LEN); note = 'World Boss started for 30 minutes (real rewards are paid).'; } }
  else if (P === '/admin/crend') { if (cr.on) { crEnd(); note = 'World Boss ended now (contributors were paid 1 fragment where the boss still lived).'; } else note = 'The World Boss is not running.'; }
  else if (P === '/admin/evstart') {            // ---- start School War / Guild Defence right now (any time of day) ----
    const k = q.get('k') === 'sw' ? 'sw' : 'gd', nm = k === 'sw' ? 'School War' : 'Guild Defence';
    if (ev.on) note = (ev.kind === 'sw' ? 'School War' : 'Guild Defence') + ' is already running. End it first.';
    else { evStart(k, gwNow()); ev.day = String(evStartOf(gwNow())); note = nm + ' started for 30 minutes (real rewards are paid).'; }
  }
  else if (P === '/admin/evend') {
    const k = q.get('k') === 'sw' ? 'sw' : 'gd', nm = k === 'sw' ? 'School War' : 'Guild Defence';
    if (ev.on && ev.kind === k) { evEnd(); ev.day = String(evStartOf(gwNow())); note = nm + ' ended now (rewards were paid to the players who took part).'; } else note = nm + ' is not running.';
  }
  else if (P === '/admin/auto') { ad.auto = q.get('on') === '1'; adSave(); note = 'Auto-restore on flag is ' + (ad.auto ? 'ON' : 'off') + '.'; }
  else if (P === '/admin/mkvoid') { const vu = String(q.get('uid') || '').replace(/[^A-Za-z0-9_\-]/g, '').slice(0, 64); note = vu ? 'Market purge for ' + vu + ': ' + adMkPurge(vu) + '.' : 'Need a uid.'; }
  else if (P === '/admin/adjust') {              // ---- Player adjust page: add / remove gold, diamonds and items (negative number = remove) ----
    const who = String(q.get('who') || '').trim().slice(0, 64), num = function (k) { const v = parseInt(String(q.get(k) || '').replace(/[^0-9\-]/g, ''), 10); return isFinite(v) ? v : 0; };
    const g = Math.max(-2e9, Math.min(2e9, num('g'))), d = Math.max(-1e7, Math.min(1e7, num('d'))), its = String(q.get('item') || '').split(',').map(function (x) { return x.replace(/[^A-Za-z0-9_\-]/g, '').slice(0, 60); }).filter(Boolean).slice(0, 12), it = its[0] || '', n = Math.max(-1e6, Math.min(1e6, num('n')));
    let msg = ''; if (q.get('cancel')) { ad.adj = {}; adSave(); msg = 'All waiting adjustments were cancelled.'; }
    if (who) {
      let uid = '', nm = '', many = 0; const lw = who.toLowerCase();
      clients.forEach(function (c) { if (c.uid && (c.uid === who || String(c.name).toLowerCase() === lw)) { if (uid && uid !== c.uid) many++; uid = uid || c.uid; nm = nm || c.name; } });
      if (!uid) seen.forEach(function (v, k) { if (k === who || String(v.n).toLowerCase() === lw) { if (uid && uid !== k) many++; uid = uid || k; nm = nm || v.n; } });
      if (!uid && /^[A-Za-z0-9_\-]{20,64}$/.test(who)) { uid = who; nm = who; }
      if (!uid) msg = 'Player "' + who + '" was not found (they must have been online in the last 24 hours, or paste the Account id).';
      else if (!g && !d && !(it && n)) msg = 'Nothing to do: enter Gold, Diamonds, or an Item id with a Count.';
      else if (it && n && its.some(function (x) { return !adNames[x] && x.indexOf('cos_') !== 0 && x.indexOf('box_') !== 0; }) && !q.get('force')) msg = 'Unknown item id "' + its.filter(function (x) { return !adNames[x] && x.indexOf('cos_') !== 0 && x.indexOf('box_') !== 0; }).join(', ') + '". Check the spelling (pick one from the list) - or add &force=1.';
      else { const rs = (it && n ? its : ['']).map(function (x, i) { return { k: 'a' + (++ad.seq), g: i ? 0 : g, d: i ? 0 : d, it: x, n: x ? n : 0 }; }), r = rs[0]; rs.forEach(function (e) { (ad.adj[uid] || (ad.adj[uid] = [])).push(e); }); adSave(); let on = false; clients.forEach(function (c) { if (c.uid === uid && c.joined && c.open) { rs.forEach(function (e) { send(c, { t: 'adj', k: e.k, g: e.g, d: e.d, it: e.it, n: e.n }); }); on = true; } });
        msg = 'Queued for ' + nm + (many ? ' (WARNING: ' + (many + 1) + ' players share this name, used the first - use the Account id to be exact)' : '') + ': gold ' + g + ', diamonds ' + d + (r.it ? ', ' + r.n + ' x ' + its.join(' + ') : '') + '. ' + (on ? 'Player is online - applied now.' : 'Player is offline - applies at their next login.'); }
    }
    let h = '<meta name=viewport content="width=device-width,initial-scale=1"><body style="font:15px sans-serif;background:#111;color:#eee;padding:12px;max-width:640px;margin:auto"><p><a style="color:#7cf" href="/admin?key=' + K + '">&larr; Admin</a></p><h2>Adjust a player</h2><p style="color:#aaa">Use a <b>negative number</b> to take away, a positive number to give. Gold and diamonds never go below 0 on the player (the result shows how much was really taken).</p>';
    if (msg) h += '<p style="background:#234;padding:8px;border-radius:6px">' + adEsc(msg) + '</p>';
    h += '<form action="/admin/adjust"><input type=hidden name=key value="' + adEsc(ADMIN_KEY) + '"><style>input{padding:7px;margin:3px 0;width:100%;box-sizing:border-box;background:#222;color:#fff;border:1px solid #555;border-radius:5px}</style>Player name or Account id<input name=who value="' + adEsc(who) + '" placeholder="e.g. LittleHooligan">Gold (+ / -)<input name=g inputmode=numeric placeholder="e.g. -1500000000">Diamonds (+ / -)<input name=d inputmode=numeric placeholder="e.g. -6000">Item id<input name=item list=il placeholder="item id (several: id1,id2,id3)"><datalist id=il>' + Object.keys(adNames).slice(0, 4000).map(function (k) { return '<option value="' + adEsc(k) + '">' + adEsc(adNames[k]) + '</option>'; }).join('') + '</datalist>Item count (+ add / - remove)<input name=n inputmode=numeric placeholder="e.g. -1"><button style="margin-top:8px;padding:10px 18px;background:#c44;color:#fff;border:0;border-radius:6px;font-weight:700">APPLY</button></form>';
    const pq = []; Object.keys(ad.adj).forEach(function (u) { ad.adj[u].forEach(function (r) { pq.push(adEsc(u.slice(0, 8)) + '… gold ' + r.g + ', dia ' + r.d + (r.it ? ', ' + r.n + ' x ' + adEsc(r.it) : '')); }); });
    h += '<h3>Waiting (player offline)</h3><p>' + (pq.length ? pq.join('<br>') : 'none') + (pq.length ? ' <a style="color:#f88" href="/admin/adjust?cancel=1&key=' + K + '">[cancel all]</a>' : '') + '</p>';
    h += '<h3>Done</h3><p style="font-size:13px">' + (ad.adjLog.slice(0, 40).map(function (r) { return new Date(r.t + 288e5).toISOString().slice(5, 16).replace('T', ' ') + ' ' + adEsc(r.n) + ': gold ' + r.g + ' (took/gave ' + r.rg + (r.rgm ? ', short ' + r.rgm : '') + '), diamonds ' + r.d + ' (' + r.rd + (r.rdm ? ', short ' + r.rdm : '') + ')' + (r.it ? ', ' + r.cnt + ' x ' + adEsc(r.it) + ' (' + r.rn + ')' : ''); }).join('<br>') || 'nothing yet') + '</p><p style="color:#888;font-size:12px">Times are PH time.</p>';
    res.writeHead(200, T); res.end(h); return;
  }
  else if (P === '/admin/backup') {             // ---- full item backup: downloads a JSON file with every player's gold / diamonds / items / costumes / gear / achievements ----
    return fbReq('GET', undefined, function (e, all) {
      if (e || !all) { res.writeHead(200, T); res.end('Could not read the players: ' + (e ? e.message : 'empty')); return; }
      const out = { made: new Date().toISOString(), players: {} }; let n = 0;
      Object.keys(all).forEach(function (uid) { const o = all[uid], sv = o && adSave2(o); if (!sv) return; n++;
        out.players[uid] = { name: o.name || sv.name || '', email: o.email || '', lvl: sv.lvl | 0, reb: sv.reb | 0, gold: Math.round(+sv.gold || 0), diamonds: sv.diamonds | 0, costumes: sv.costumes || [], owned: sv.owned || [], equip: sv.equip || {}, inv: sv.inv || {}, pets: sv.pets || [], mounts: sv.mounts || {}, ach: sv.ach || {}, kills: sv.kills || {} }; });
      out.count = n;
      res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8', 'Content-Disposition': 'attachment; filename="rancraft_backup_' + new Date().toISOString().slice(0, 10) + '.json"' });
      res.end(JSON.stringify(out));
    }, '/users.json'); }
  else if (P === '/admin/scan') {               // ---- cheat scan over ALL accounts: achievements without kills, impossible levels / gold ----
    const shell = function (inner) { res.writeHead(200, T); res.end('<meta name=viewport content="width=device-width,initial-scale=1"><body style="font:14px sans-serif;background:#111;color:#eee;padding:12px;max-width:720px;margin:auto"><p><a style="color:#7cf" href="/admin?key=' + K + '">&larr; Admin</a></p>' + inner + '</body>'); };
    return fbReq('GET', undefined, function (e, all) {
      if (e || !all) return shell('<p style="color:#f99">Could not read the players.</p>');
      const rows = []; let n = 0;
      Object.keys(all).forEach(function (uid) { const o = all[uid], sv = o && adSave2(o); if (!sv) return; n++; const im = audImpossible(sv); if (im.score >= 2) rows.push({ uid: uid, nm: o.name || sv.name || '?', sc: im.score, why: im.why, lvl: sv.lvl | 0 }); });
      rows.sort(function (a, b) { return b.sc - a.sc; });
      shell('<h3>Cheat scan: ' + n + ' accounts checked, ' + rows.length + ' suspicious</h3>' + (rows.length ? rows.slice(0, 200).map(function (r) { return '<div style="background:#1b1b1b;border-radius:8px;padding:8px;margin:6px 0"><b>' + adEsc(r.nm) + '</b> Lv' + r.lvl + ' (score ' + r.sc + ')<br><span style="color:#fa8;font-size:12px">' + r.why.map(adEsc).join('<br>') + '</span><br><a style="color:#7cf" href="/admin/view?uid=' + encodeURIComponent(r.uid) + '&key=' + K + '">[view]</a> &nbsp; <a style="color:#f88" onclick="return confirm(\'Ban this account?\')" href="/admin/ban?uid=' + encodeURIComponent(r.uid) + '&n=' + encodeURIComponent(r.nm) + '&why=' + encodeURIComponent('Cheat scan: ' + r.why[0]) + '&key=' + K + '">[ban]</a></div>'; }).join('') : '<p>Nothing suspicious found.</p>'));
    }, '/users.json'); }
  else if (P === '/admin/shop') {               // ---- NPC purchase log (Firebase "shoplog"): player, amount, Gold / Diamond, NPC, item ----
    const sq = String(q.get('name') || '').trim().toLowerCase(), nq = String(q.get('npc') || '').trim().toLowerCase();
    const shell = function (inner) { res.writeHead(200, T); res.end('<meta name=viewport content="width=device-width,initial-scale=1"><body style="font:13px sans-serif;background:#111;color:#eee;padding:12px;max-width:760px;margin:auto"><p><a style="color:#7cf" href="/admin?key=' + K + '">&larr; Admin</a></p>' + inner + '</body>'); };
    return fbReq('GET', undefined, function (e, all) {
      if (e) return shell('<p style="color:#f99">Could not read the log: ' + adEsc(e.message) + '</p>');
      let rows = Object.keys(all || {}).map(function (k) { return all[k]; }).filter(function (x) { return x && (!sq || String(x.n || '').toLowerCase().indexOf(sq) >= 0) && (!nq || String(x.npc || '').toLowerCase().indexOf(nq) >= 0); });
      rows.sort(function (a, b) { return (b.t | 0) - (a.t | 0); });
      let gold = 0, dia = 0; rows.forEach(function (x) { if (x.c === 'diamond') dia += x.a | 0; else gold += x.a | 0; });
      const ph = function (t) { const d = new Date((t | 0) + 288e5); return d.toISOString().slice(0, 16).replace('T', ' '); };
      shell('<h3>NPC purchases</h3><form action="/admin/shop"><input type=hidden name=key value="' + adEsc(ADMIN_KEY) + '">Player: <input name=name value="' + adEsc(sq) + '" size=10> NPC: <input name=npc value="' + adEsc(nq) + '" size=10> <button>Search</button></form><p>' + rows.length + ' purchases &middot; Gold spent: <b>' + gold.toLocaleString('en-US') + '</b> &middot; Diamonds spent: <b>' + dia.toLocaleString('en-US') + '</b> (latest 500 shown)</p>' +
        '<table style="border-collapse:collapse;width:100%"><tr style="color:#9ab"><td>Time (PH)</td><td>Player</td><td>Amount</td><td>NPC</td><td>Item</td></tr>' + rows.slice(0, 500).map(function (x) { return '<tr style="border-top:1px solid #333"><td>' + ph(x.t) + '</td><td>' + adEsc(x.n) + '</td><td style="color:' + (x.c === 'diamond' ? '#7fe9ff' : '#ffd54f') + '">' + (x.a | 0).toLocaleString('en-US') + (x.c === 'diamond' ? ' 💎' : ' G') + '</td><td>' + adEsc(x.npc) + '</td><td>' + adEsc(x.i) + '</td></tr>'; }).join('') + '</table>');
    }, '/shoplog.json?orderBy=%22%24key%22&limitToLast=3000'); }
  else if (P === '/admin/shopclear') {          // ---- delete the whole Firebase "shoplog" (asks to confirm first) ----
    const pg = function (inner) { res.writeHead(200, T); res.end('<meta name=viewport content="width=device-width,initial-scale=1"><body style="font:15px sans-serif;background:#111;color:#eee;padding:12px;max-width:640px;margin:auto">' + inner + '<p><a style="color:#7cf" href="/admin?key=' + encodeURIComponent(ADMIN_KEY) + '">&larr; Admin</a></p>'); };
    if (q.get('yes') !== '1') return pg('<h3>Delete ALL NPC purchase logs?</h3><p>This permanently deletes the Firebase <b>shoplog</b> node. Nothing else is touched.</p><p><a style="color:#f88;font-weight:700" href="/admin/shopclear?yes=1&key=' + encodeURIComponent(ADMIN_KEY) + '">[ Yes, delete all shop logs ]</a></p>');
    return fbReq('DELETE', undefined, function (e) { pg(e ? '<p style="color:#f99">Could not delete: ' + adEsc(e.message) + '</p>' : '<p style="color:#7f7">All shop logs deleted.</p>'); }, '/shoplog.json'); }
  else if (P === '/admin/announce') {          // ---- In-game announcement: shows "[Announcement] text" in every online player's chat ----
    const pg = function (inner) { res.writeHead(200, T); res.end('<meta name=viewport content="width=device-width,initial-scale=1"><body style="font:15px sans-serif;background:#111;color:#eee;padding:12px;max-width:640px;margin:auto"><p><a style="color:#7cf" href="/admin?key=' + K + '">&larr; Admin</a></p><h2>📢 Announcement</h2>' + inner + '</body>'); };
    const am = String(q.get('msg') || '').replace(/[\r\n]+/g, ' ').trim().slice(0, 300);
    let nt = '';
    if (q.get('go') === '1' && am) {
      const keep = Math.max(0, Math.min(72, +q.get('keep') || 0)); let n = 0; const o = { t: 'ch', c: 'ann', n: '', msg: am };
      clients.forEach(function (x) { if (x.joined && x.open) { send(x, o); n++; } });
      ad.ann.hist.unshift({ msg: am, at: Date.now(), keep: keep }); ad.ann.hist = ad.ann.hist.slice(0, 15); adSave();
      nt = '<p style="background:#143;padding:8px;border-radius:6px;color:#7f7">Sent to ' + n + ' online players.' + (keep ? ' Players who log in within ' + keep + ' h will also see it.' : '') + '</p>';
    } else if (q.get('go') === '1') nt = '<p style="color:#f99">Type a message first.</p>';
    if (q.get('clear') === '1') { ad.ann.hist.forEach(function (a) { a.keep = 0; }); adSave(); nt = '<p style="color:#fc6">Stopped showing the last announcement to new logins.</p>'; }
    let h = nt + '<form action="/admin/announce"><input type=hidden name=key value="' + adEsc(ADMIN_KEY) + '"><input type=hidden name=go value=1><style>input,textarea{padding:7px;margin:3px 0;width:100%;box-sizing:border-box;background:#222;color:#fff;border:1px solid #555;border-radius:5px}</style>Message (max 300 characters). Players will see: <b style="color:#ff7a45">[Announcement] your text</b><textarea name=msg rows=4 maxlength=300 placeholder="e.g. Server maintenance tonight at 9 PM!"></textarea>Also show to players who log in within (hours, 0 = online players only)<input name=keep inputmode=numeric value=0><button style="margin-top:8px;padding:10px 18px;background:#e8742a;color:#fff;border:0;border-radius:6px;font-weight:700" onclick="return confirm(\'Send this announcement to ALL online players?\')">📢 SEND ANNOUNCEMENT</button></form>';
    h += '<h3>Recent</h3>' + (ad.ann.hist.length ? ad.ann.hist.map(function (a) { return '<p style="background:#1b1b1b;padding:6px;border-radius:6px">' + adEsc(a.msg) + '<br><small style="color:#888">' + new Date(a.at + 8 * 3600000).toISOString().slice(0, 16).replace('T', ' ') + ' PH' + (a.keep ? ' &middot; shown to new logins for ' + a.keep + ' h' : '') + '</small></p>'; }).join('') + '<p><a style="color:#f88" href="/admin/announce?clear=1&key=' + K + '">[stop showing to new logins]</a></p>' : '<p>none yet</p>');
    return pg(h);
  }
  else if (P === '/admin/mail') {
    const sh = function (inner) { res.writeHead(200, T); res.end('<meta name=viewport content="width=device-width,initial-scale=1"><body style="font:15px sans-serif;background:#111;color:#eee;padding:12px;max-width:640px;margin:auto"><p><a style="color:#7cf" href="/admin?key=' + K + '">&larr; Admin</a></p><h2>E-mail all players</h2>' + inner + '</body>'); };
    const base = 'https://' + String(req.headers.host || '').replace(/[^A-Za-z0-9.:\-]/g, '');
    if (!MAIL_KEY || !MAIL_FROM) return sh('<p style="color:#f99">E-mail is not set up. On Render add the environment variables <b>BREVO_API_KEY</b> and <b>MAIL_FROM</b> (a sender address verified in Brevo), then redeploy.</p>');
    const sub = String(q.get('subject') || '').slice(0, 150), msg = String(q.get('msg') || '').slice(0, 5000), mode = q.get('go');
    if (mode && sub && msg) {
      if (mailJob && mailJob.state !== 'finished' && mailJob.state.indexOf('failed') !== 0) return sh('<p style="color:#fc6">A mailing is already running. Wait until it finishes.</p><p><a style="color:#7cf" href="/admin/mail?key=' + K + '">Back</a></p>');
      if (mode === 'test') { const to = String(q.get('to') || '').trim(); if (!/^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(to)) return sh('<p style="color:#f99">Type a valid test address.</p>'); mailStart(sub, msg, base, to); }
      else if (mode === 'all') mailStart(sub, msg, base, null);
      return sh('<p style="color:#7f7">Started. Refresh the page to see progress.</p><p><a style="color:#7cf" href="/admin/mail?key=' + K + '">Progress</a></p>');
    }
    let h = ''; if (mailJob) h += '<p style="background:#234;padding:8px;border-radius:6px">Last mailing: <b>' + adEsc(mailJob.subject) + '</b><br>State: <b>' + adEsc(mailJob.state) + '</b> &nbsp; Sent: <b>' + mailJob.sent + '</b> / ' + mailJob.total + ' &nbsp; Failed: ' + mailJob.fail + ' &nbsp; Unsubscribed (skipped): ' + mailJob.skipped + (mailJob.last ? '<br><small style="color:#f99">Last error: ' + adEsc(mailJob.last) + '</small>' : '') + '<br><a style="color:#7cf" href="/admin/mail?key=' + K + '">Refresh</a></p>';
    h += '<form action="/admin/mail"><input type=hidden name=key value="' + adEsc(ADMIN_KEY) + '">Subject:<br><input name=subject size=40 style="width:100%"><br>Message (plain text, new lines kept):<br><textarea name=msg rows=9 style="width:100%"></textarea><br>Test address: <input name=to size=26 placeholder="you@gmail.com"><br><br><button name=go value=test>Send TEST to that address</button> &nbsp; <button name=go value=all onclick="return confirm(\'Send this to ALL registered players?\')" style="background:#a33;color:#fff">Send to ALL players</button></form><p style="color:#888;font-size:13px">Sender: ' + adEsc(MAIL_NAME) + ' &lt;' + adEsc(MAIL_FROM) + '&gt; &middot; free Brevo plan = 300 mails/day &middot; each mail has an Unsubscribe link &middot; unsubscribed so far: ' + Object.keys(ad.mailOff || {}).length + '</p>';
    return sh(h);
  }
  else if (P === '/admin/clear') { ad.rv = {}; adSave(); note = 'All pending rollbacks cleared.'; }
  seen.forEach(function (v, k) { if (Date.now() - v.t > 864e5) seen.delete(k); });
  const rooms = adRooms(); let pend = 0; Object.keys(ad.rv).forEach(function (k) { pend += ad.rv[k].length; });
  let h = '<meta name=viewport content="width=device-width,initial-scale=1"><body style="font:15px sans-serif;background:#111;color:#eee;padding:12px;max-width:640px;margin:auto"><h2>RanCraft Admin</h2>';
  if (note) h += '<p style="background:#234;padding:8px;border-radius:6px">' + adEsc(note) + '</p>';
  h += '<p>Players online: <b>' + clients.size + '</b> &nbsp; Maintenance: <b>' + (ad.maint ? 'ON' : 'off') + '</b> &nbsp; Pending rollbacks: <b>' + pend + '</b></p>';
  h += '<p><a style="color:#7cf" href="/admin/reload?key=' + K + '">[ Reload everyone ]</a><br><br>' + (ad.maint ? '<a style="color:#7f7" href="/admin/maint?on=0&key=' + K + '">[ Turn Maintenance OFF ]</a>' : '<a style="color:#f88" href="/admin/maint?on=1&key=' + K + '">[ Turn Maintenance ON (kicks everyone) ]</a>') + '<br><br><a style="color:#aaa" href="/admin?key=' + K + '">[ Refresh ]</a></p>';
  h += '<p><a style="color:#7fe9ff;font-weight:700" href="/admin/shop?key=' + K + '">[ NPC purchase log: who bought what from which NPC ]</a> &nbsp; <a style="color:#f88" href="/admin/shopclear?key=' + K + '">[ Delete all shop logs ]</a></p>';
  h += '<p><a style="color:#7fe9ff;font-weight:700" href="/admin/scan?key=' + K + '">[ Cheat scan: all accounts ]</a><br><br><a style="color:#7fe9ff;font-weight:700" href="/admin/backup?key=' + K + '">[ Download backup file: items / gold / diamonds of every player ]</a></p>';
  h += '<p><a style="color:#9f9;font-weight:700" href="/admin/mail?key=' + K + '">[ E-mail all players: updates / promotions ]</a></p>';
  h += '<p><a style="color:#ff9a55;font-weight:700" href="/admin/announce?key=' + K + '">[ 📢 Announcement: message in everyone\'s chat ]</a></p>';
  h += '<p><a style="color:#ffd54f;font-weight:700" href="/admin/adjust?key=' + K + '">[ Adjust a player: add / remove gold, diamonds, items ]</a></p>';
  h += '<h3>Rollback drops</h3><form action="/admin/revoke"><input type=hidden name=key value="' + adEsc(ADMIN_KEY) + '">Item id: <input name=item size=22 placeholder="e.g. white_angel_frag"><br>Remove up to: <input name=n size=8 value=1> of it (use 999999 for all)<br>Map / room id: <input name=room size=14 list=rl placeholder="e.g. plains"><datalist id=rl>' + Object.keys(rooms).map(function (r) { return '<option value="' + adEsc(r) + '">'; }).join('') + '</datalist><br>Also players seen there in last <input name=mins size=4 value=180> min<br>or one player uid: <input name=uid size=24><br><br><button>Queue rollback</button></form>';
  h += '<h3>Who is where</h3>'; const rk = Object.keys(rooms).sort(function (a, b) { return rooms[b].length - rooms[a].length; });
  rk.forEach(function (r) { h += '<p><b>' + adEsc(r) + '</b> (' + rooms[r].length + '): ' + rooms[r].map(function (c) { return adEsc(c.name) + ' Lv' + c.lvl + ' <small style="color:#888">' + adEsc(String(c.uid || '-').slice(-6)) + '</small>'; }).join(', ') + '</p>'; });
  h += '<form action="/admin/find" style="margin:8px 0"><input type=hidden name=key value="' + adEsc(ADMIN_KEY) + '">View an account - player name: <input name=name size=14> <button>Find</button></form><form action="/admin/view"><input type=hidden name=key value="' + adEsc(ADMIN_KEY) + '">or account id: <input name=uid size=22> <button>View</button></form>';
  { const fl = Object.keys(ad.flags);
    { let wb = '<h3>World Boss: The Creator</h3><p style="color:#888;font-size:12px">Sun / Wed / Thu / Fri 8:00-8:30 PM PH. Max 50 players per map, each map has its own 10B HP boss. Status: ' + (cr.on ? '<b style="color:#7f7">RUNNING</b> (' + Math.ceil(crLeft() / 60000) + ' min left) <a style="color:#f88" href="/admin/crend?key=' + K + '" onclick="return confirm(\'End the event now?\')">[end now]</a>' : 'not running <a style="color:#7cf" href="/admin/crstart?key=' + K + '" onclick="return confirm(\'Start a real 30 minute World Boss now? Rewards are paid.\')">[start now]</a>') + '</p>';
      cr.inst.forEach(function (I, room) { const pl = inRoom(room).length; wb += '<div style="background:#1a2230;border-left:4px solid ' + (I.dead ? '#7f7' : '#6cf') + ';padding:6px 8px;margin:5px 0;border-radius:6px"><b>Map ' + I.n + '</b> · ' + pl + ' players · HP ' + (Math.max(0, I.hp) / 1e9).toFixed(2) + 'B / 10B (' + (Math.max(0, I.hp) / I.max * 100).toFixed(1) + '%)' + (I.dead ? ' · <b style="color:#7f7">KILLED</b>' : '') + '<br><small style="color:#9ab">Top damage: ' + (crTop(I, 5).map(function (t) { return adEsc(t[0]) + ' ' + (t[1] / 1e6).toFixed(1) + 'M'; }).join(' · ') || '-') + '</small></div>'; });
      if (!cr.inst.size) wb += '<p style="color:#888">No players have entered yet.</p>';
      wb += '<p style="color:#888;font-size:12px">Past events: ' + (cr.hist.slice(-3).reverse().map(function (r) { return new Date(r.t).toISOString().slice(0, 16).replace('T', ' ') + ' UTC: ' + r.inst.length + ' map(s), ' + r.inst.filter(function (x) { return x.dead; }).length + ' killed'; }).join(' | ') || 'none yet') + '</p>';
      h += wb; }
    { const evb = function (k, nm, sch) { const on = ev.on && ev.kind === k; return '<div style="background:#1a2230;border-left:4px solid ' + (on ? '#7f7' : '#666') + ';padding:6px 8px;margin:5px 0;border-radius:6px"><b>' + nm + '</b> <span style="color:#888;font-size:12px">' + sch + '</span><br>' + (on ? '<b style="color:#7f7">RUNNING</b> (' + Math.ceil(evLeft() / 60000) + ' min left)' : 'not running') + '<br><a style="display:inline-block;margin:6px 8px 2px 0;padding:6px 12px;background:#245;color:#7cf;border-radius:6px;text-decoration:none" href="/admin/evstart?k=' + k + '&key=' + K + '" onclick="return confirm(\'Start ' + nm + ' now for 30 minutes? Rewards are paid.\')">Start ' + nm + '</a><a style="display:inline-block;margin:6px 0 2px;padding:6px 12px;background:#522;color:#f88;border-radius:6px;text-decoration:none" href="/admin/evend?k=' + k + '&key=' + K + '" onclick="return confirm(\'End ' + nm + ' now?\')">End ' + nm + '</a></div>'; };
      h += '<h3>9 PM events (start / end any time)</h3>' + evb('sw', 'School War', 'Sun / Tue / Thu 9:00-9:30 PM PH') + evb('gd', 'Guild Defence', 'Sat / Mon / Wed / Fri 9:00-9:30 PM PH'); }
    h += '<h3>Account audit</h3><p style="color:#888;font-size:12px">Checks: ' + (FB_SECRET ? '<span style="color:#7f7">active</span>' : '<span style="color:#f88">OFF - set FIREBASE_SECRET</span>') + ' &nbsp; Login-token check: ' + (FB_API_KEY ? '<span style="color:#7f7">on</span>' : '<span style="color:#fa6">OFF - set FIREBASE_API_KEY (anyone can pretend to be any account id)</span>') + ' &nbsp; Accounts tracked: ' + Object.keys(ad.aud).length + '<br>Auto-restore flagged accounts: <b>' + (ad.auto ? 'ON' : 'off') + '</b> ' + (ad.auto ? '<a style="color:#f88" href="/admin/auto?on=0&key=' + K + '">[turn off]</a>' : '<a style="color:#7cf" href="/admin/auto?on=1&key=' + K + '">[turn on]</a>') + '</p>';
    h += '<h3>Flagged accounts (' + fl.length + ')</h3>' + (fl.length ? fl.map(function (u) { const f = ad.flags[u], a = ad.aud[u] || {}, sl = (a.slots || []).slice().sort(function (x, y) { return y.t - x.t; })[0], eu = encodeURIComponent(u);
      return '<div style="background:#2a1a1a;border-left:4px solid #f55;padding:8px;margin:6px 0;border-radius:6px"><b>' + adEsc(f.n || '?') + '</b> <small style="color:#888">' + adEsc(u) + '</small><br>' + f.why.map(adEsc).join('<br>') + '<br><small style="color:#999">' + new Date(f.t).toISOString().slice(0, 16).replace('T', ' ') + ' UTC. Last clean backup: ' + (sl ? new Date(sl.t).toISOString().slice(0, 16).replace('T', ' ') + ' (' + sl.d + ' diamonds)' : 'none') + '</small><br><a style="color:#7cf" href="/admin/view?uid=' + eu + '&key=' + K + '">[view]</a> &nbsp; <a style="color:#fa6" href="/admin/restore?uid=' + eu + '&key=' + K + '" onclick="return confirm(\'Replace the cloud save with the last clean backup?\')">[restore last clean save]</a> &nbsp; <a style="color:#7f7" href="/admin/accept?uid=' + eu + '&key=' + K + '" onclick="return confirm(\'Accept the current save as OK?\')">[accept as OK]</a> &nbsp; <a style="color:#f88" href="/admin/ban?uid=' + eu + '&n=' + encodeURIComponent(f.n || '') + '&why=cheating&key=' + K + '">[BAN]</a></div>'; }).join('') : '<p>None.</p>'); }
  h += '<p>Market Place: <b>' + (ad.mkOff ? 'CLOSED' : 'open') + '</b> ' + (ad.mkOff ? '<a style="color:#7f7" href="/admin/mk?off=0&key=' + K + '">[ Open market ]</a>' : '<a style="color:#f88" href="/admin/mk?off=1&key=' + K + '">[ Close market ]</a>') + '</p>';
  { const pair = {}; ad.sales.forEach(function (x) { const k = x.bu + '>' + x.su; pair[k] = (pair[k] || 0) + 1; });
    { let rows = ''; mkEarn.forEach(function (e, u) { if ((e.g | 0) > 0 || (e.d | 0) > 0) rows += '<tr style="border-top:1px solid #333"><td>' + adEsc(u.slice(0, 10)) + '…</td><td>' + (e.g | 0) + ' gold</td><td>' + (e.d | 0) + ' 💎</td><td><a style="color:#f88" href="/admin/mkvoid?uid=' + encodeURIComponent(u) + '&key=' + K + '">[void]</a> <a style="color:#7cf" href="/admin/view?uid=' + encodeURIComponent(u) + '&key=' + K + '">[view]</a></td></tr>'; });
      h += '<h3>Uncollected market earnings</h3><p style="color:#888;font-size:12px">Money sellers have not collected yet. [void] removes that player\'s listings and this money (only do it for cheaters).</p>' + (rows ? '<table style="width:100%;font-size:13px">' + rows + '</table>' : '<p>None.</p>'); }
    h += '<h3>Recent market sales</h3><p style="color:#888;font-size:12px">Buying is only checked on the player\'s phone, so a hacked phone can buy for free while the seller (usually a second account) collects real gold/diamonds. Red = same buyer to same seller 3+ times. [void] removes that seller\'s listings and uncollected earnings.</p><table style="width:100%;border-collapse:collapse;font-size:12px">';
    ad.sales.slice(-40).reverse().forEach(function (x) { const sus = pair[x.bu + '>' + x.su] >= 3; h += '<tr style="border-top:1px solid #333;' + (sus ? 'color:#f88' : '') + '"><td>' + adEsc(x.b) + ' &rarr; seller ' + adEsc(x.s) + '<br><small style="color:#666">' + adEsc(String(x.bu).slice(-8)) + ' &rarr; ' + adEsc(String(x.su).slice(-8)) + '</small></td><td>' + (x.p | 0).toLocaleString('en-US') + (x.cur === 'd' ? ' 💎' : ' G') + '<br><small>' + adEsc(x.it) + '</small></td><td><a style="color:#fa4" href="/admin/mkvoid?uid=' + encodeURIComponent(x.su) + '&key=' + K + '">[void seller]</a></td></tr>'; });
    h += '</table>'; }
  h += '<h3>Banned accounts (' + Object.keys(ad.bans).length + ')</h3>';
  h += '<h3>Banned IP addresses (' + Object.keys(ad.ipBans).length + ')</h3><p style="color:#888">Expire after ' + Math.round(IPBAN_MS / 86400000) + ' days.</p>';
  Object.keys(ad.ipBans).forEach(function (ip) { const b = ad.ipBans[ip]; h += '<p>' + adEsc(ip) + ' <small style="color:#888">' + adEsc(b.n || '') + ' · ' + adEsc(b.why || '') + ' · until ' + new Date(b.until).toISOString().slice(0, 10) + '</small> <a style="color:#7f7" href="/admin/unbanip?ip=' + encodeURIComponent(ip) + '&key=' + K + '">[unban IP]</a></p>'; });
  Object.keys(ad.bans).forEach(function (k) { const b = ad.bans[k]; h += '<p>' + adEsc(b.n || '?') + ' <small style="color:#888">' + adEsc(k) + '</small> ' + adEsc(b.why || '') + ' <a style="color:#7f7" href="/admin/unban?uid=' + encodeURIComponent(k) + '&key=' + K + '">[unban]</a></p>'; });
  h += '<form action="/admin/ban">Ban by account id: <input type=hidden name=key value="' + adEsc(ADMIN_KEY) + '"><input name=uid size=26 placeholder="uid"> <input name=n size=10 placeholder="name"> <input name=why size=16 placeholder="reason"> <button>Ban</button></form>';
  adBoard(function (bh) { h += bh + '</body>'; res.writeHead(200, T); res.end(h); }, K);
}
/* richest accounts from the public Diamond Top board, with how many diamonds the transaction log can account for (diatrans): a big gap = suspicious */
function adBoard(cb, K) {
  fbReq('GET', undefined, function (e1, board) {
    if (e1 || !board) return cb('<h3>Richest accounts</h3><p style="color:#f99">Could not read the board from Firebase' + (e1 ? ': ' + adEsc(e1.message) : '') + '. Check FIREBASE_SECRET / rules.</p>');
    fbReq('GET', undefined, function (e2, tr) {
      const logged = {}; if (!e2 && tr) Object.keys(tr).forEach(function (k) { const x = tr[k]; if (x && x.u) logged[x.u] = (logged[x.u] || 0) + (x.a | 0); });
      const rows = Object.keys(board).map(function (k) { const b = board[k] || {}; return { u: k, n: b.n || '?', l: b.l | 0, d: b.d | 0, lg: logged[k] || 0 }; }).sort(function (a, b) { return b.d - a.d; }).slice(0, 20);
      let h = '<h3>Richest accounts (Diamond Top)</h3><p style="color:#888;font-size:12px">Logged = diamonds the transaction log can explain (only since logging began). Big difference = look closer.</p><table style="width:100%;border-collapse:collapse;font-size:13px"><tr style="color:#9ab"><td>Player</td><td>Lv</td><td>Diamonds</td><td>Logged</td><td></td></tr>';
      rows.forEach(function (r) { h += '<tr style="border-top:1px solid #333"><td>' + adEsc(r.n) + '<br><small style="color:#666">' + adEsc(r.u) + '</small></td><td>' + r.l + '</td><td style="color:#5fe3ff">' + r.d.toLocaleString('en-US') + '</td><td>' + r.lg.toLocaleString('en-US') + '</td><td><a style="color:#7cf" href="/admin/view?uid=' + encodeURIComponent(r.u) + '&key=' + K + '">[view]</a> ' + (ad.bans[r.u] ? '<span style="color:#f88">banned</span>' : '<a style="color:#f88" onclick="return confirm(\'Ban ' + adEsc(r.n).replace(/'/g, '') + '?\')" href="/admin/ban?uid=' + encodeURIComponent(r.u) + '&n=' + encodeURIComponent(r.n) + '&why=cheating&key=' + K + '">[BAN]</a>') + '</td></tr>'; });
      cb(h + '</table>');
    }, '/diatrans.json');
  }, '/board.json');
}
function onMessage(c, txt) {
  c.last = Date.now(); let m; try { m = JSON.parse(txt); } catch (e) { return; }
  if (!m || typeof m.t !== 'string') return;
  if (m.t === 'p') { send(c, { t: 'p', ts: m.ts, n: c.joined ? inRoom(c.room).length : clients.size }); return; }
  if (m.t === 'sc' || m.t === 'bk') {          // mob / boss stat watch + boss kill report: FLAG only (admin decides about a ban)
    const u = c.uid; if (!u || (FB_API_KEY && c.vuid !== u) || ad.bans[u]) return; let why = '';
    if (m.t === 'sc') why = 'Mob/boss stats changed on the phone: ' + String(m.w || '').slice(0, 220);
    else { const k = String(m.k || '').slice(0, 30), M = MOBS[k], hp = +m.hp || 0, df = +m.def || 0, ms = +m.ms || 0;
      if (M && hp < M.hp * 0.5) why = 'Boss ' + (M.n || k) + ' had ' + hp + ' HP (real ' + M.hp + ')';
      else if (M && df < M.def * 0.5 && M.def > 10) why = 'Boss ' + (M.n || k) + ' had ' + df + ' Def (real ' + M.def + ')';
      else if (M && M.hp >= 1000000 && ms < 1000) why = 'Boss ' + (M.n || k) + ' (' + M.hp + ' HP) killed in ' + (ms / 1000).toFixed(1) + 's at Lv ' + (m.lv | 0); }
    if (!why) return;
    const f = ad.flags[u], now = Date.now(); if (f && f.sc && now - f.sc < 120000) return;       // not more than one entry per 2 minutes
    const arr = ((f && f.why) || []).filter(function (x) { return x !== why; }); arr.push(why);
    ad.flags[u] = { t: f ? f.t : now, n: String(c.name || (f && f.n) || '').slice(0, 20), why: arr.slice(-8), d: f ? f.d : 0, g: f ? f.g : 0, sc: now }; adSave(); console.log('[flag] ' + c.name + ' ' + u + ' ' + why); return;
  }
  if (m.t === 'dt') {          // DevTools trap fired on the client: ban the account (and its IP) - only for a verified account id
    const u = c.uid; if (!u || (FB_API_KEY && c.vuid !== u) || DT_EXEMPT.indexOf(u) >= 0 || ad.bans[u]) return;
    console.log('[trap] DevTools (' + String(m.w || '').slice(0, 16) + ') ' + c.name + ' ' + u + ' ' + c.ip); adBan(u, c.name, 'Cheating tool (DevTools) detected'); adBanKick(u); return;
  }
  if (m.t === 'auth') { if (!FB_API_KEY || !m.tok || c.authBusy) return; c.authBusy = true; fbVerifyTok(m.tok, function (err, id) { c.authBusy = false; if (err || !id) return; c.vuid = String(id).replace(/[^A-Za-z0-9_\-]/g, '').slice(0, 64); c.uid = c.vuid; if (ad.bans[c.vuid]) { send(c, { t: 'ban', msg: adBanMsg(ad.bans[c.vuid]) }); setTimeout(function () { try { c.sock.end(); } catch (e) {} }, 400); return; } ad.audT[c.vuid] = Date.now() - AUD_EVERY + 20000; }); return; }
  if (m.t === 'join' || m.t === 'map') { const bu = String(m.uid || c.uid || '').replace(/[^A-Za-z0-9_\-]/g, '').slice(0, 64); if (bu && ad.bans[bu]) { c.uid = bu; send(c, { t: 'ban', msg: adBanMsg(ad.bans[bu]) }); setTimeout(function () { try { c.sock.end(); } catch (e) {} }, 400); return; } }
  if (ad.maint && m.t === 'join' && !c.joined) { send(c, { t: 'maint', msg: ad.msg }); setTimeout(function () { try { c.sock.end(); } catch (e) {} }, 300); return; }
  if ((m.t === 'join' && !c.joined) || (m.t === 'map' && c.joined)) {   // join a map room (or switch rooms when the player travels)
    let room = roomOf(m); const was = c.joined ? c.room : null;
    if (room === GH_ROOM) { const gh = c.uid && userGuild.get(c.uid); if (gh && guilds.get(gh)) room = 'gh' + gh; else { send(c, { t: 'ghno', msg: 'Only guild members can enter the Guild Hall.' }); if (was !== null) return; room = 'plains'; } }   // every guild has its OWN hall room: only its members can see each other there
    if (room === 'campus') { const scid = String(m.sc || (m.cw && m.cw._sc) || ''); if (/^(og|as|ef)$/.test(scid)) room = 'sc_' + scid; else { send(c, { t: 'ghno', msg: 'Enroll in a school at the School Registrar first.' }); if (was !== null) return; room = 'plains'; } }   // each school has its OWN campus room: only students of the same school see each other
    if (room === GW_ROOM) { const gu = String(m.uid || c.uid || '').replace(/[^A-Za-z0-9_\-]/g, '').slice(0, 64); if (gwCanEnter(c, gu)) gw.part.set(gu, userGuild.get(gu)); else { send(c, { t: 'gwno', msg: !gw.on ? 'Guild War is not running right now.' : 'Only guild members can enter the Guild War.' }); if (was !== null) return; room = 'plains'; } }
    if (room === SW_ROOM && was !== SW_ROOM) { const sc0 = String(m.sc || (m.cw && m.cw._sc) || ''); if (!ev.on || ev.kind !== 'sw') { send(c, { t: 'evno', msg: 'School War is not running right now.' }); if (was !== null) return; room = 'plains'; } else if (SCH_IDS.indexOf(sc0) < 0) { send(c, { t: 'evno', msg: 'Enroll in a school at the School Registrar first.' }); if (was !== null) return; room = 'plains'; } }
    if (room === SV_ROOM && was !== SV_ROOM) { const why = svEnter(c); if (why) { send(c, { t: 'svno', msg: why }); if (was !== null) return; room = 'plains'; } }
    if (crIs(room)) { const why = crEnter(c); if (why) { send(c, { t: 'crno', msg: why }); if (was !== null) return; room = 'plains'; } else room = crAssign(c); }
    if (was === room) { if (c.joined) send(c, { t: 'w', v: 8, loot: lootList(room), dead: deadList(room), id: c.id, x: c.x, z: c.z, players: inRoom(room).filter(function (x) { return x !== c; }).map(pub), top: top(room) }); return; }   // same map reloaded: resend who is here
    if (inRoom(room).filter(function (x) { return x !== c; }).length >= ((room === GW_ROOM || room === SV_ROOM || room === SW_ROOM) ? 120 : (crIs(room) ? CR_CAP : MAX_PLAYERS))) { send(c, { t: 'full' }); if (!c.joined) c.sock.end(); return; }
    if (was === SV_ROOM && room !== SV_ROOM) svLeave(c);
    if (was !== null) broadcast({ t: 'l', id: c.id }, c, was);
    c.room = room;
    c.name = String(m.name || c.name || 'Player').replace(/[^A-Za-z0-9]/g, '').slice(0, 14) || ('Player' + c.id); c.lvl = num(m.lvl, 1, 250, 1) | 0;
    if (m.uid) c.uid = String(m.uid).replace(/[^A-Za-z0-9_\-]/g, '').slice(0, 64);
    if (c.vuid) c.uid = c.vuid;
    if (/^hero$/i.test(c.name)) {      // 'Hero' is only the default name of an account that never chose a name - the real game never lets it connect: edited client => automatic ban (+ IP ban)
      console.log('[trap] "Hero" account: ' + c.uid + ' lvl ' + c.lvl + ' ' + c.ip);
      if (c.uid && (!FB_API_KEY || c.vuid === c.uid)) { if (!ad.bans[c.uid]) adBan(c.uid, 'Hero#' + String(c.uid).slice(0, 6), 'Name "Hero" (never named, edited game) - acct ' + c.uid); adBanKick(c.uid); }
      else { send(c, { t: 'noname', msg: 'Choose your character name first.' }); setTimeout(function () { try { c.sock.end(); } catch (e) {} }, 300); }
      return;
    }
    c.look = small(m.look); c.eq = small(m.eq); c.cw = small(m.cw); c.mh = num(m.mh, 1, 1e9, 100); c.hp = c.mh;
    { const sc1 = String(m.sc || (m.cw && m.cw._sc) || ''); c.sc = SCH_IDS.indexOf(sc1) >= 0 ? sc1 : ''; }
    if (room === SW_ROOM && c.sc) { sw.part.set(evKey(c), c.sc); }
    const a = Math.random() * Math.PI * 2, r = isArena(room) ? 14 + Math.random() * 38 : 4 + Math.random() * 10; c.x = Math.cos(a) * r; c.z = Math.sin(a) * r; c.joined = true;
    send(c, { t: 'w', v: 8, loot: lootList(room), dead: deadList(room), id: c.id, x: c.x, z: c.z, players: inRoom(room).filter(function (x) { return x !== c; }).map(pub), top: top(room) });
    broadcast({ t: 'j', p: pub(c) }, c, room);
    if (room === SV_ROOM) { const kk = svKey(c); if (!sv.part.has(kk)) sv.part.set(kk, { kills: 0, done: false, paid: false, vic: {} }); send(c, { t: 'svs', left: svLeft(), kills: sv.part.get(kk).kills, need: SV_NEED }); }
    try { send(c, { t: 'svi', on: sv.on ? 1 : 0, left: svLeft() }); if ((svPend.get(svKey(c)) | 0) > 0) send(c, { t: 'svpk' }); } catch (e) {}
    try { if (crIs(room)) crJoined(c); send(c, { t: 'cri', on: cr.on ? 1 : 0, left: crLeft() }); if ((crPend.get(crKey(c)) | 0) > 0) send(c, { t: 'crpk' }); } catch (e) {}
    try { if (c.uid && c.ip) { const k0 = ad.ips[c.uid]; if (!k0 || k0.ip !== c.ip) { ad.ips[c.uid] = { ip: c.ip, t: Date.now() }; if (Object.keys(ad.ips).length > 5000) delete ad.ips[Object.keys(ad.ips)[0]]; adSave(); } } } catch (e) {}
    try { adSeen(c); adSendRv(c); } catch (e) {}
    try { evJoined(c); } catch (e) { console.log('ev join error', e); }
    try { socialJoined(c, was === null); gwSendKeys(c); if (was === null && gw.on && gwGuildOf(c)) send(c, { t: 'gwn', k: 'on', left: Math.max(0, gw.endAt - gwNow()) }); } catch (e) {} return;
  }
  if (m.t === 'adjok') {       // the player's game applied an admin adjustment: log what really happened
    const l = c.uid && ad.adj[c.uid], r = l && l.find(function (x) { return x.k === String(m.k); });
    if (r) { ad.adj[c.uid] = l.filter(function (x) { return x !== r; }); if (!ad.adj[c.uid].length) delete ad.adj[c.uid]; ad.adjLog.unshift({ t: Date.now(), u: c.uid, n: c.name, g: r.g, d: r.d, it: r.it, cnt: r.n, rg: m.g | 0, rd: m.d | 0, rn: m.n | 0, rgm: +m.gm || 0, rdm: +m.dm || 0 }); ad.adjLog = ad.adjLog.slice(0, 200); adSave(); console.log('[adjust] applied for ' + c.name); }
    return;
  }
  if (m.t === 'rvok') { const l = c.uid && ad.rv[c.uid]; if (l) { ad.rv[c.uid] = l.filter(function (r) { return r.k !== String(m.k); }); if (!ad.rv[c.uid].length) delete ad.rv[c.uid]; adSave(); } return; }
  if (!c.joined) return;
  if (m.t === 'ld') {                                             // a dead player drops an item
    if (!c.joined || c.room.indexOf('x_') === 0 || !rate(c.ldr || (c.ldr = []), 0.5)) return;
    const it = lootItem(m.it); if (!it) return; const lid = 'L' + (++lootSeq);
    const l = { lid: lid, it: it, x: num(m.x, -lim(c), lim(c), 0), z: num(m.z, -lim(c), lim(c), 0), at: Date.now() };
    if (!roomLoot.has(c.room)) roomLoot.set(c.room, new Map()); roomLoot.get(c.room).set(lid, l);
    broadcast({ t: 'ld', l: { lid: lid, it: it, x: l.x, z: l.z } }, undefined, c.room); return;
  }
  if (m.t === 'lp') {                                             // pick up: first request wins
    const rl = roomLoot.get(c.room), l = rl && rl.get(String(m.lid)); if (!l || !c.joined || !rate(c.lpr || (c.lpr = []), 5)) return;
    rl.delete(l.lid); send(c, { t: 'lg', it: l.it }); broadcast({ t: 'lx', lid: l.lid }, undefined, c.room); return;
  }
  if (m.t === 'dq' || m.t === 'da' || m.t === 'dn' || m.t === 'dx') {          // duel messages: relayed to the other player in the same room
    if (!c.joined || c.room.indexOf('x_') === 0 || !rate(c.dur || (c.dur = []), 6)) return;
    const o = clients.get(m.to | 0); if (!o || !o.joined || o.room !== c.room || o === c) return;
    send(o, { t: m.t, from: c.id, fn: c.name, cx: +m.cx || 0, cz: +m.cz || 0, r: m.r === 'lost' ? 'lost' : 'draw' }); return;
  }
  if (m.t === 'tq' || m.t === 'ta' || m.t === 'tn' || m.t === 'to' || m.t === 'tl' || m.t === 'tc' || m.t === 'tx' || m.t === 'vq' || m.t === 'vr') {   // TRADE + VIEW (v8): relayed to the other player in the same room (the clients do the item swap after both confirm)
    if (!c.joined || c.room.indexOf('x_') === 0 || !rate(c.trr || (c.trr = []), 14)) return;
    const o = clients.get(m.to | 0); if (!o || !o.joined || o.room !== c.room || o === c) return;
    let p = {}; try { const j = JSON.stringify(m.p || {}); if (j.length < 8000) p = m.p || {}; } catch (e) {}
    if (m.t === 'tq' || m.t === 'ta' || m.t === 'tn' || m.t === 'tx') c.trS = o.trS = null;                                  // a new / ended trade: forget the old verification state
    if (m.t === 'to') c.trS = { peer: o.id, off: trCleanOffer(p), ov: p.v | 0, ok: false, k2: null, busy: false };            // what this player says he offers (checked before the trade can finish)
    if (m.t === 'tc' && p.k === 2) { try { trOnReady(c, o, p); } catch (e) { console.log('[trade] ' + e.message); } return; }      // the final confirmations are held until BOTH offers are verified
    try { rcTrade(c, o, m.t, p); } catch (e) { console.log('[rectrans] ' + e.message); }
    send(o, { t: m.t, from: c.id, fn: c.name, p: p }); return;
  }
  if (m.t === 'slq') { if (c.room.indexOf('x_') === 0 || !rate(c.slr || (c.slr = []), 12)) return; const map = String(m.map || ''); if (map !== c.room) return; send(c, slyMsg(map, slyGet(map, m.r0, m.r1))); return; }
  if (m.t === 'slk') { if (c.room.indexOf('x_') === 0 || !rate(c.slkr || (c.slkr = []), 6)) return; const map = String(m.map || ''), s = sly[map]; if (map !== c.room || !s || s.until || (m.n | 0) !== s.n) return;
    const nr = function (x, z) { return Math.hypot((c.x || 0) - x, (c.z || 0) - z) <= 70; };      // the killer must really be standing at the slayer (its spot, or where the fight was streamed)
    if ((c.lvl | 0) < 100 || !(nr(s.x, s.z) || (s.lt && Date.now() - s.lt < 60000 && nr(s.lx, s.lz)))) { console.log('[slayer] rejected kill report from ' + (c.name || '?') + ' (not near / low level)'); send(c, slyMsg(map, s)); return; }
    s.hp = null; s.lt = 0; s.until = Date.now() + SL_WAIT; slySave(); console.log('[slayer] ' + map + ' #' + s.n + ' killed by ' + (c.name || '?')); broadcast({ t: 'slx', map: map, n: s.n, c: Array.isArray(m.c) ? m.c.slice(0, 20).map(function (x) { return x | 0; }) : [], w: SL_WAIT }, null, map); return; }
  if (m.t === 'mk') { if (c.room.indexOf('x_') === 0 || !rate(c.mkr || (c.mkr = []), 30)) return; const id = String(m.s || '').replace(/[^A-Za-z0-9_#]/g, '').slice(0, 40), rt = num(m.rt, 1, 900, 8); if (!id) return; let d = roomDead.get(c.room); if (!d) roomDead.set(c.room, d = new Map()); d.set(id, Date.now() + rt * 1000); if (id.indexOf('gd') === 0) { try { gdKill(c, id); } catch (e) { console.log('gd kill error', e); } } broadcast({ t: 'mk', s: id, rt: rt, c: Array.isArray(m.c) ? m.c.slice(0, 20).map(function (x) { return x | 0; }) : [] }, c, c.room); return; }
  if (m.t === 'ms' || m.t === 'mr' || m.t === 'md' || m.t === 'mh') {            // shared mobs: the player who aggroed a mob simulates it and streams it to the room; others send their damage to that owner
    if (!c.joined || c.room.indexOf('x_') === 0) return;
    if (m.t === 'md' || m.t === 'mh') { if (!rate(c.mdr || (c.mdr = []), 60)) return; const o = clients.get(m.to | 0); if (!o || !o.open || o.room !== c.room || o === c) return; send(o, { t: m.t, s: String(m.s || '').slice(0, 40), d: num(m.d, 0, 5e8, 0), f: c.id }); return; }
    if (!rate(c.msr || (c.msr = []), m.t === 'ms' ? 8 : 40)) return;
    const out = { t: m.t, f: c.id }; if (m.t === 'ms') { if (!Array.isArray(m.a)) return; out.a = m.a.slice(0, 60); slyNote(c.room, out.a); } else { out.s = String(m.s || '').slice(0, 40); out.x = num(m.x, -3000, 3000, 0); out.z = num(m.z, -3000, 3000, 0); }
    broadcast(out, c, c.room); return;
  }
  if (m.t === 'rdm') { try { rdmHandle(c, m); } catch (e) { console.log('rdm error', e); } return; }
  if (m.t === 'bxo') { try { bxoHandle(c, m); } catch (e) { console.log('bxo error', e); } return; }
  if (m.t === 'rcp') { try { rcpHandle(c, m); } catch (e) { console.log('rcp error', e); } return; }
  try { if (m.t.indexOf('ev') === 0 && evHandle(c, m)) return; } catch (e) { console.log('ev msg error', e); }
  try { if (m.t.indexOf('sv') === 0 && svHandle(c, m)) return; } catch (e) { console.log('sv msg error', e); }
  try { if (m.t.indexOf('cr') === 0 && crHandle(c, m)) return; } catch (e) { console.log('cr msg error', e); }
  try { if (m.t.indexOf('dc') === 0 && dcHandle(c, m)) return; } catch (e) { console.log('dc msg error', e); }
  try { if (gwHandle(c, m)) return; } catch (e) { console.log('gw msg error', e); }
  try { if (social(c, m)) return; } catch (e) { console.log('social error', e); }
  if (m.t === 's') {
    if (!rate(c.states, STATE_PER_SEC)) return;
    c.x = num(m.x, -lim(c), lim(c), c.x); c.z = num(m.z, -lim(c), lim(c), c.z); c.ry = num(m.r, -10, 10, c.ry); c.hp = num(m.hp, 0, 1e9, c.hp); c.mh = num(m.mh, 1, 1e9, c.mh); c.mv = num(m.m, 0, 30, 0); c.y = num(m.y, -5, 300, 0);
    broadcast({ t: 's', id: c.id, y: +c.y.toFixed(1), x: +c.x.toFixed(2), z: +c.z.toFixed(2), r: +c.ry.toFixed(2), hp: Math.round(c.hp), mh: Math.round(c.mh), m: +c.mv.toFixed(1) }, c, c.room);
  } else if (m.t === 'a') {
    if (!rate(c.anims || (c.anims = []), 12)) return;
    broadcast({ t: 'a', id: c.id, k: String(m.k || '').slice(0, 12), d: num(m.d, 0.1, 3, 0.5), sk: String(m.sk || '').slice(0, 24), x: num(m.x, -lim(c), lim(c), 0), z: num(m.z, -lim(c), lim(c), 0) }, c, c.room);
  } else if (m.t === 'e') {
    c.look = small(m.look); c.eq = small(m.eq); c.cw = small(m.cw); c.lvl = num(m.lvl, 1, 250, c.lvl) | 0;
    broadcast({ t: 'e', id: c.id, lvl: c.lvl, look: c.look, eq: c.eq, cw: c.cw }, c, c.room);
  } else if (m.t === 'h') {                                       // attacker -> victim (damage before the victim's defence)
    const v = clients.get(m.to | 0); if (!v || !v.joined || v === c || v.room !== c.room) return;   // PK works in every map room (the client checks safe zones / PK mode)
    if (!rate(c.hits, HITS_PER_SEC)) return;
    if (c.room === SW_ROOM) { if (!c.sc || !v.sc || c.sc === v.sc) return; }   // School War: no friendly fire
    if (c.room === GW_ROOM) { const ga = gwGuildOf(c), gb = gwGuildOf(v); if (!ga || !gb || ga.id === gb.id) return; }   // Guild War: no friendly fire, guild members only
    send(v, { t: 'h', from: c.id, n: c.name, d: Math.round(num(m.d, 1, MAX_HIT, 1)), c: m.c ? 1 : 0 });
  } else if (m.t === 'k') {                                       // victim reports its own death
    if (c.deadAt && Date.now() - c.deadAt < 3000) return; c.deadAt = Date.now(); c.deaths++;
    const k = clients.get(m.by | 0); if (k && k !== c && k.joined) k.kills++;
    try { svKill(c, k); } catch (e) {}
    try { swKill(c, k); } catch (e) {}
    broadcast({ t: 'k', killer: k ? k.id : 0, kn: k ? k.name : '', victim: c.id, vn: c.name, top: top(c.room) }, undefined, c.room);
  }
}
setInterval(function () { const now = Date.now(); clients.forEach(function (c) { if (now - c.last > IDLE_MS) { try { c.sock.destroy(); } catch (e) {} drop(c); } }); }, 10000);
setInterval(function () { if (clients.size) ['pvp', 'pvp2', 'pvp3', 'pvp4', 'pvp5'].forEach(function (r) { if (inRoom(r).length) broadcast({ t: 'top', top: top(r), n: inRoom(r).length }, undefined, r); }); }, 5000);
server.listen(PORT, function () { console.log('RanCraft PvP server listening on port ' + PORT); });
