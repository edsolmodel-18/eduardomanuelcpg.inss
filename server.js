#!/usr/bin/env node
/**
 * server.js — Base de dados partilhada para "EDUARDO MANUEL_CPG/INSS"
 *
 * - Sem dependências: só precisa de Node.js 18 ou superior.
 * - Guarda os dados num ficheiro JSON (data/db.json), com escrita segura.
 * - API REST + tempo real (Server-Sent Events) para a partilha por ID.
 * - Serve a página (index.html, ao lado deste ficheiro) no mesmo endereço.
 *
 * Arranque:   node server.js
 * Abrir:      http://localhost:3000
 *
 * Variáveis de ambiente (todas opcionais):
 *   PORT          porta (3000)
 *   HOST          endereço de escuta (0.0.0.0)
 *   DATA_FILE     ficheiro de dados (./data/db.json)
 *   PUBLIC_FILE   página a servir (./index.html)
 *   ACCESS_KEY    chave de acesso; se definida, é exigida em todas as chamadas da API
 *   CORS_ORIGIN   origem permitida para outras páginas (por defeito "*")
 *   MAX_DOCS      máximo de registos (25000)
 *   RATE_LIMIT    pedidos por minuto e por IP (900)
 *   TRUST_PROXY   "1" se estiver atrás de um proxy (usa X-Forwarded-For)
 */
'use strict';
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const PORT = +process.env.PORT || 3000;
const HOST = process.env.HOST || '0.0.0.0';
const DATA_FILE = path.resolve(process.env.DATA_FILE || path.join(__dirname, 'data', 'db.json'));
const PUBLIC_FILE = path.resolve(process.env.PUBLIC_FILE || path.join(__dirname, 'index.html'));
const ACCESS_KEY = process.env.ACCESS_KEY || '';
const CORS_ORIGIN = process.env.CORS_ORIGIN || '*';
const MAX_DOCS = +process.env.MAX_DOCS || 25000;
const RATE_LIMIT = +process.env.RATE_LIMIT || 900;
const TRUST_PROXY = process.env.TRUST_PROXY === '1';
const MAX_DOC_BYTES = 256 * 1024;
const MAX_STREAMS_PER_IP = 40;
const VERSION = '1.0.0';

/* ------------------------------------------------------------------ */
/* Armazenamento: Map em memória + ficheiro JSON (escrita atómica)     */
/* ------------------------------------------------------------------ */
const docs = new Map();           // caminho -> { data, t }
const bySpace = new Map();        // id do espaço -> Set de caminhos
let saveTimer = null, saving = false, dirty = false;

function indexAdd(p) {
  const s = p.split('/')[1];
  if (!bySpace.has(s)) bySpace.set(s, new Set());
  bySpace.get(s).add(p);
}
function indexDel(p) {
  const s = p.split('/')[1], set = bySpace.get(s);
  if (set) { set.delete(p); if (!set.size) bySpace.delete(s); }
}
function load() {
  try {
    fs.mkdirSync(path.dirname(DATA_FILE), { recursive: true });
    if (!fs.existsSync(DATA_FILE)) return;
    const raw = JSON.parse(fs.readFileSync(DATA_FILE, 'utf8'));
    for (const [p, v] of Object.entries(raw.docs || {})) { docs.set(p, v); indexAdd(p); }
    try { fs.copyFileSync(DATA_FILE, DATA_FILE + '.bak'); } catch (_) { /* cópia de segurança opcional */ }
    console.log(`Dados carregados: ${docs.size} registo(s) em ${bySpace.size} espaço(s).`);
  } catch (e) {
    console.error('ERRO ao ler os dados:', e.message);
    console.error('O servidor NÃO arranca para não apagar dados. Verifique ' + DATA_FILE + ' (ou a cópia .bak).');
    process.exit(1);
  }
}
function scheduleSave() {
  dirty = true;
  if (saveTimer) return;
  saveTimer = setTimeout(() => { saveTimer = null; saveNow(); }, 400);
}
function saveNow() {
  if (saving || !dirty) return;
  saving = true; dirty = false;
  const out = { version: 1, saved: new Date().toISOString(), docs: Object.fromEntries(docs) };
  const tmp = DATA_FILE + '.tmp';
  fs.writeFile(tmp, JSON.stringify(out), (err) => {
    if (err) { console.error('Erro ao guardar:', err.message); saving = false; dirty = true; return; }
    fs.rename(tmp, DATA_FILE, (err2) => {
      if (err2) { console.error('Erro ao guardar:', err2.message); dirty = true; }
      saving = false;
      if (dirty) scheduleSave();
    });
  });
}
function saveSync() {
  if (saveTimer) { clearTimeout(saveTimer); saveTimer = null; }
  try {
    const tmp = DATA_FILE + '.tmp';
    fs.writeFileSync(tmp, JSON.stringify({ version: 1, saved: new Date().toISOString(), docs: Object.fromEntries(docs) }));
    fs.renameSync(tmp, DATA_FILE);
  } catch (e) { console.error('Erro ao guardar ao sair:', e.message); }
}

/* ------------------------------------------------------------------ */
/* Caminhos permitidos                                                 */
/*   spaces/ID                  (documento: colunas)                   */
/*   spaces/ID/people           (coleção: colaboradores)               */
/*   spaces/ID/people/UID       (documento: um colaborador)            */
/* Não existe listagem de "spaces": o ID funciona como segredo.        */
/* ------------------------------------------------------------------ */
const SEG = /^[A-Za-z0-9_\-.~:@+]{1,200}$/;
const SPACE = /^[A-Z0-9]{4}-[A-Z0-9]{4}-[A-Z0-9]{4}$/;
function parsePath(p) {
  if (typeof p !== 'string' || p.length > 600) return null;
  const s = p.split('/');
  if (s.length < 2 || s.length > 4) return null;
  if (s.some((x) => !SEG.test(x) || x === '.' || x === '..')) return null;
  if (s[0] !== 'spaces' || !SPACE.test(s[1])) return null;
  if (s.length === 2) return { kind: 'doc', path: p, space: s[1] };
  if (s[2] !== 'people') return null;
  if (s.length === 3) return { kind: 'col', path: p, space: s[1] };
  return { kind: 'doc', path: p, space: s[1] };
}
function validData(d) {
  if (!d || typeof d !== 'object' || Array.isArray(d)) return false;
  const depth = (v, n) => (n > 12 ? false : v && typeof v === 'object' ? Object.values(v).every((x) => depth(x, n + 1)) : true);
  return depth(d, 0);
}

/* ------------------------------------------------------------------ */
/* Tempo real (SSE)                                                    */
/* ------------------------------------------------------------------ */
const subs = new Set();           // { res, kind, path, space, ip, timer, pending }
function snapshot(sub) {
  if (sub.kind === 'doc') {
    const d = docs.get(sub.path);
    return d ? { exists: true, data: d.data } : { exists: false };
  }
  const prefix = sub.path + '/', list = [];
  for (const p of bySpace.get(sub.space) || []) {
    if (p.startsWith(prefix) && !p.slice(prefix.length).includes('/')) list.push({ id: p.slice(prefix.length), data: docs.get(p).data });
  }
  list.sort((a, b) => (a.id < b.id ? -1 : a.id > b.id ? 1 : 0));
  return { docs: list };
}
function send(sub) {
  sub.pending = false;
  try { sub.res.write('data: ' + JSON.stringify(snapshot(sub)) + '\n\n'); } catch (_) { /* ligação fechada */ }
}
function notify(p, space) {
  for (const sub of subs) {
    if (sub.space !== space || sub.pending) continue;
    const hit = sub.kind === 'doc' ? sub.path === p : p.startsWith(sub.path + '/');
    if (hit) { sub.pending = true; setTimeout(() => send(sub), 30); }
  }
}

/* ------------------------------------------------------------------ */
/* Utilitários HTTP                                                    */
/* ------------------------------------------------------------------ */
const hits = new Map();           // ip -> { n, reset }
setInterval(() => { const now = Date.now(); for (const [k, v] of hits) if (v.reset < now) hits.delete(k); }, 60000).unref();
function clientIp(req) {
  if (TRUST_PROXY) { const f = req.headers['x-forwarded-for']; if (f) return String(f).split(',')[0].trim(); }
  return req.socket.remoteAddress || '?';
}
function limited(ip) {
  const now = Date.now();
  let h = hits.get(ip);
  if (!h || h.reset < now) { h = { n: 0, reset: now + 60000 }; hits.set(ip, h); }
  return ++h.n > RATE_LIMIT;
}
function headers(extra) {
  return Object.assign({
    'Access-Control-Allow-Origin': CORS_ORIGIN,
    'Access-Control-Allow-Methods': 'GET,PUT,DELETE,OPTIONS',
    'Access-Control-Allow-Headers': 'content-type,x-access-key',
    'X-Content-Type-Options': 'nosniff',
    'Referrer-Policy': 'no-referrer',
  }, extra || {});
}
function json(res, code, obj) {
  res.writeHead(code, headers({ 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' }));
  res.end(JSON.stringify(obj));
}
function authorized(req, url) {
  if (!ACCESS_KEY) return true;
  const given = String(req.headers['x-access-key'] || url.searchParams.get('key') || '');
  const a = Buffer.from(given), b = Buffer.from(ACCESS_KEY);
  return a.length === b.length && crypto.timingSafeEqual(a, b);
}
function readBody(req, limit) {
  return new Promise((resolve, reject) => {
    let size = 0, over = false; const chunks = [];
    req.on('data', (c) => {
      size += c.length;
      if (size > 5 * 1024 * 1024) { req.destroy(); return; }   // corte duro: abuso
      if (size > limit) over = true; else chunks.push(c);       // acima do limite: descarta e responde 413 no fim
    });
    req.on('end', () => (over ? reject(Object.assign(new Error('Pedido demasiado grande'), { status: 413 })) : resolve(Buffer.concat(chunks).toString('utf8'))));
    req.on('error', reject);
  });
}

/* ------------------------------------------------------------------ */
/* Servidor                                                            */
/* ------------------------------------------------------------------ */
const server = http.createServer(async (req, res) => {
  let url;
  try { url = new URL(req.url, 'http://x'); } catch (_) { return json(res, 400, { error: 'URL inválido' }); }
  const ip = clientIp(req);

  if (req.method === 'OPTIONS') { res.writeHead(204, headers()); return res.end(); }

  /* página */
  if (req.method === 'GET' && (url.pathname === '/' || url.pathname === '/index.html')) {
    return fs.readFile(PUBLIC_FILE, (err, buf) => {
      if (err) {
        res.writeHead(200, headers({ 'Content-Type': 'text/html; charset=utf-8' }));
        return res.end('<meta charset="utf-8"><h3>Servidor a funcionar ✓</h3><p>Coloque o ficheiro <b>index.html</b> (a página) ao lado de <b>server.js</b>.</p>');
      }
      res.writeHead(200, headers({ 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' }));
      res.end(buf);
    });
  }
  if (url.pathname === '/healthz') return json(res, 200, { ok: true });

  if (!url.pathname.startsWith('/api/')) return json(res, 404, { error: 'Não encontrado' });
  if (limited(ip)) return json(res, 429, { error: 'Demasiados pedidos. Tente daqui a pouco.' });

  /* ping (sem chave: só diz se existe e se pede chave) */
  if (url.pathname === '/api/ping') return json(res, 200, { ok: true, version: VERSION, auth: !!ACCESS_KEY, docs: docs.size });

  if (!authorized(req, url)) return json(res, 401, { error: 'Chave de acesso em falta ou errada.' });
  const pp = parsePath(url.searchParams.get('path'));

  try {
    /* ---- documento ---- */
    if (url.pathname === '/api/doc') {
      if (!pp || pp.kind !== 'doc') return json(res, 400, { error: 'Caminho de documento inválido.' });
      if (req.method === 'GET') {
        const d = docs.get(pp.path);
        return json(res, 200, d ? { exists: true, data: d.data } : { exists: false });
      }
      if (req.method === 'PUT') {
        const raw = await readBody(req, MAX_DOC_BYTES + 4096);
        let data; try { data = JSON.parse(raw); } catch (_) { return json(res, 400, { error: 'JSON inválido.' }); }
        if (!validData(data)) return json(res, 400, { error: 'O documento tem de ser um objeto JSON.' });
        if (Buffer.byteLength(JSON.stringify(data)) > MAX_DOC_BYTES) return json(res, 413, { error: 'Documento maior que 256 KiB.' });
        if (!docs.has(pp.path)) {
          if (docs.size >= MAX_DOCS) return json(res, 507, { error: 'Limite de registos atingido.' });
          indexAdd(pp.path);
        }
        docs.set(pp.path, { data, t: Date.now() });
        scheduleSave(); notify(pp.path, pp.space);
        return json(res, 200, { ok: true });
      }
      if (req.method === 'DELETE') {
        if (docs.delete(pp.path)) { indexDel(pp.path); scheduleSave(); notify(pp.path, pp.space); }
        return json(res, 200, { ok: true });
      }
      return json(res, 405, { error: 'Método não permitido.' });
    }

    /* ---- coleção ---- */
    if (url.pathname === '/api/col' && req.method === 'GET') {
      if (!pp || pp.kind !== 'col') return json(res, 400, { error: 'Caminho de coleção inválido.' });
      return json(res, 200, snapshot({ kind: 'col', path: pp.path, space: pp.space }));
    }

    /* ---- tempo real ---- */
    if (url.pathname === '/api/stream' && req.method === 'GET') {
      const kind = url.searchParams.get('kind');
      if (!pp || pp.kind !== kind) return json(res, 400, { error: 'Caminho inválido.' });
      let n = 0; for (const s of subs) if (s.ip === ip) n++;
      if (n >= MAX_STREAMS_PER_IP) return json(res, 429, { error: 'Demasiadas ligações em tempo real.' });
      res.writeHead(200, headers({ 'Content-Type': 'text/event-stream; charset=utf-8', 'Cache-Control': 'no-cache, no-transform', Connection: 'keep-alive', 'X-Accel-Buffering': 'no' }));
      res.write('retry: 3000\n\n');
      const sub = { res, kind, path: pp.path, space: pp.space, ip, pending: false };
      sub.timer = setInterval(() => { try { res.write(': ping\n\n'); } catch (_) { /* fechada */ } }, 25000);
      subs.add(sub);
      req.on('close', () => { clearInterval(sub.timer); subs.delete(sub); });
      return send(sub);
    }

    return json(res, 404, { error: 'Não encontrado' });
  } catch (e) {
    if (!res.headersSent) json(res, e.status || 500, { error: e.status ? e.message : 'Erro interno' });
    if (!e.status) console.error('Erro:', e);
  }
});

server.keepAliveTimeout = 65000;

function shutdown(sig) {
  console.log(`\n${sig}: a guardar e a sair…`);
  for (const s of subs) { try { s.res.end(); } catch (_) { /* ignorar */ } }
  saveSync();
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 1500).unref();
}
process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('uncaughtException', (e) => { console.error('Erro não tratado:', e); });

if (require.main === module) {
  load();
  server.listen(PORT, HOST, () => {
    console.log(`Servidor ${VERSION} a escutar em http://${HOST === '0.0.0.0' ? 'localhost' : HOST}:${PORT}`);
    console.log('Dados:  ' + DATA_FILE);
    console.log('Página: ' + (fs.existsSync(PUBLIC_FILE) ? PUBLIC_FILE : PUBLIC_FILE + '  (não encontrada: coloque aí o index.html)'));
    console.log(ACCESS_KEY ? 'Chave de acesso: ativa' : 'AVISO: sem ACCESS_KEY — quem souber um ID de partilha consegue ler e alterar esse espaço.');
  });
}
module.exports = { server, docs, parsePath };
