import express from 'express';
import http from 'http';
import WebSocket from 'ws';
import { createHmac, randomBytes } from 'crypto';
import { closeSync, existsSync, mkdirSync, openSync, readdirSync, readFileSync, readSync, statSync, writeFileSync } from 'fs';
import { execFileSync, spawn } from 'child_process';
import readline from 'readline';
import os from 'os';
import { basename, dirname, extname, isAbsolute, join, relative, resolve } from 'path';
import { fileURLToPath } from 'url';

const __dirname = dirname(fileURLToPath(import.meta.url));
const configPath = join(__dirname, 'config.json');
const queueStatePath = join(__dirname, 'queue-state.json');
const codexHome = join(os.homedir(), '.codex');
const uploadsDir = join(__dirname, 'uploads');

function resolveCodexBin() {
  if (process.env.CODEX_BIN && existsSync(process.env.CODEX_BIN)) return process.env.CODEX_BIN;
  const macDesktopBin = '/Applications/ChatGPT.app/Contents/Resources/codex-cli/bin/codex';
  if (process.platform === 'darwin' && existsSync(macDesktopBin)) return macDesktopBin;
  return 'codex';
}

const CODEX_BIN = resolveCodexBin();

let userConfig = {};
if (existsSync(configPath)) {
  userConfig = JSON.parse(readFileSync(configPath, 'utf-8'));
}

const HOST = String(process.env.CODEX_POCKET_HOST || userConfig.host || '127.0.0.1');
const PORT = Number(process.env.CODEX_POCKET_PORT || userConfig.port || 3564);
const AUTH_PASSWORD = String(process.env.CODEX_POCKET_PASSWORD || userConfig.password || 'codex');
const PUBLIC_URL = String(process.env.CODEX_POCKET_PUBLIC_URL || userConfig.publicUrl || '');
const CODEX_WS_URL = String(process.env.CODEX_APP_SERVER_WS || userConfig.codexWsUrl || '').trim();

if (!userConfig.authSecret) {
  userConfig.authSecret = randomBytes(32).toString('hex');
  try { writeFileSync(configPath, JSON.stringify(userConfig, null, 2)); } catch {}
}
const AUTH_SECRET = String(userConfig.authSecret);
const COOKIE_NAME = String(process.env.CODEX_POCKET_COOKIE || userConfig.cookieName || 'codex_pocket_auth');

function signToken(ts) {
  const sig = createHmac('sha256', AUTH_SECRET).update(String(ts)).digest('hex');
  return `${ts}.${sig}`;
}

function verifyToken(token) {
  if (!token || typeof token !== 'string' || !token.includes('.')) return false;
  const [ts, sig] = token.split('.');
  const expected = createHmac('sha256', AUTH_SECRET).update(ts).digest('hex');
  return sig === expected;
}

function parseCookies(cookieHeader = '') {
  const out = {};
  for (const part of cookieHeader.split(';')) {
    const idx = part.indexOf('=');
    if (idx > 0) out[part.slice(0, idx).trim()] = decodeURIComponent(part.slice(idx + 1).trim());
  }
  return out;
}

/* === Codex App-Server JSON-RPC 2.0 Persistent Client === */
const activeTurns = new Map(); // threadId -> { turnId, startedAt, liveText, liveThinking }
const pendingApprovals = new Map(); // approvalId -> { id, rpcId, threadId, method, summary, buttons, createdAt }
const loadedThreads = new Set();
const threadPathCache = new Map(); // threadId -> rollout jsonl path
const threadCwdCache = new Map();  // threadId -> cwd
const threadTitleCache = new Map(); // threadId -> title

let currentModelOverride = '';
let currentEffortOverride = '';
const PERM_PRESETS = {
  Ask: { id: 'Ask', title: 'Ask（按需审批）', desc: '执行命令/写入前向手机弹窗确认', approvalPolicy: 'untrusted', sandbox: 'workspace-write' },
  Auto: { id: 'Auto', title: 'Auto（工作区自动）', desc: '工作区目录内自动读写与执行，无需频繁弹窗', approvalPolicy: 'never', sandbox: 'workspace-write' },
  Full: { id: 'Full', title: 'Full Access（完全权限）', desc: '不限沙盒自动执行（高权限，慎用）', approvalPolicy: 'never', sandbox: 'danger-full-access' }
};
let currentPermPreset = 'Auto';

class CodexAppServerClient {
  constructor() {
    this.proc = null;
    this.ws = null;
    this.ready = false;
    this.nextId = 1;
    this.pending = new Map();
    this.starting = null;
    this.reconnectTimer = null;
    this.start();
  }

  scheduleReconnect() {
    if (this.reconnectTimer) return;
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      this.start();
    }, 2000);
  }

  rejectAllPending(reason) {
    for (const { reject, timer } of this.pending.values()) {
      clearTimeout(timer);
      reject(new Error(reason));
    }
    this.pending.clear();
  }

  start() {
    if (this.starting) return this.starting;
    if (CODEX_WS_URL) {
      this.starting = new Promise(resolveReady => {
        let settled = false;
        const finish = ok => {
          if (settled) return;
          settled = true;
          this.starting = null;
          resolveReady(ok);
        };
        try {
          const ws = new WebSocket(CODEX_WS_URL);
          this.ws = ws;
          this.ready = false;
          loadedThreads.clear();

          ws.on('message', raw => {
            const str = String(raw || '');
            for (const line of str.split('\n')) {
              if (line.trim()) this.handleLine(line);
            }
          });

          ws.on('open', () => {
            this.rpcRaw('initialize', {
              clientInfo: { name: 'codex-pocket', version: '0.1.0' },
              capabilities: {}
            }, 8000).then(() => {
              this.notify('initialized', {});
              this.ready = true;
              finish(true);
            }).catch(() => {
              this.ready = false;
              try { ws.close(); } catch {}
              finish(false);
            });
          });

          ws.on('close', () => {
            if (this.ws === ws) this.ws = null;
            this.ready = false;
            this.rejectAllPending('Codex app-server WebSocket disconnected');
            finish(false);
            this.scheduleReconnect();
          });

          ws.on('error', () => {
            this.ready = false;
            finish(false);
            this.scheduleReconnect();
          });
        } catch {
          this.ready = false;
          finish(false);
          this.scheduleReconnect();
        }
      });
      return this.starting;
    }

    this.starting = new Promise(resolveReady => {
      try {
        const env = process.platform === 'win32'
          ? { ...process.env }
          : { ...process.env, PATH: `${dirname(CODEX_BIN)}:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:${process.env.PATH || ''}` };
        const proc = spawn(CODEX_BIN, ['app-server', '--listen', 'stdio://'], {
          stdio: ['pipe', 'pipe', 'pipe'],
          env,
          shell: process.platform === 'win32',
          windowsHide: true
        });
        this.proc = proc;
        this.ready = false;
        loadedThreads.clear();

        const rl = readline.createInterface({ input: proc.stdout });
        rl.on('line', line => this.handleLine(line));
        proc.stderr.on('data', () => {});

        proc.on('exit', () => {
          this.ready = false;
          this.proc = null;
          this.starting = null;
          this.rejectAllPending('Codex app-server disconnected');
          this.scheduleReconnect();
        });

        this.rpcRaw('initialize', {
          clientInfo: { name: 'codex-pocket', version: '0.1.0' },
          capabilities: {}
        }, 8000).then(() => {
          this.notify('initialized', {});
          this.ready = true;
          this.starting = null;
          resolveReady(true);
        }).catch(() => {
          this.ready = false;
          this.starting = null;
          resolveReady(false);
        });
      } catch {
        this.ready = false;
        this.starting = null;
        resolveReady(false);
      }
    });
    return this.starting;
  }

  write(obj) {
    if (CODEX_WS_URL) {
      if (!this.ws || this.ws.readyState !== WebSocket.OPEN) throw new Error('Codex 共享 app-server (WebSocket) 未就绪');
      this.ws.send(JSON.stringify(obj));
      return;
    }
    if (!this.proc?.stdin?.writable) throw new Error('Codex app-server 未就绪');
    this.proc.stdin.write(JSON.stringify(obj) + '\n');
  }

  notify(method, params = {}) {
    try { this.write({ jsonrpc: '2.0', method, params }); } catch {}
  }

  respond(id, result) {
    this.write({ jsonrpc: '2.0', id, result });
  }

  rpcRaw(method, params = {}, timeoutMs = 15000) {
    return new Promise((resolve, reject) => {
      const id = this.nextId++;
      const timer = setTimeout(() => {
        this.pending.delete(id);
        reject(new Error(`Codex RPC timeout: ${method}`));
      }, timeoutMs);
      this.pending.set(id, { resolve, reject, timer });
      try {
        this.write({ jsonrpc: '2.0', id, method, params });
      } catch (err) {
        clearTimeout(timer);
        this.pending.delete(id);
        reject(err);
      }
    });
  }

  async rpc(method, params = {}, timeoutMs = 15000) {
    if (!this.ready) await this.start();
    if (!this.ready) throw new Error('Codex app-server 连接失败');
    return this.rpcRaw(method, params, timeoutMs);
  }

  handleLine(line) {
    if (!line || !line.trim()) return;
    let msg;
    try { msg = JSON.parse(line); } catch { return; }

    // 1. Response to our RPC request
    if (msg.id !== undefined && !msg.method) {
      const p = this.pending.get(msg.id);
      if (p) {
        clearTimeout(p.timer);
        this.pending.delete(msg.id);
        if (msg.error) p.reject(new Error(msg.error.message || JSON.stringify(msg.error)));
        else p.resolve(msg.result);
      }
      return;
    }

    // 2. Server-initiated request (approval prompt OR requestUserInput question!)
    if (msg.id !== undefined && msg.method) {
      const params = msg.params || {};
      const threadId = params.threadId || params.conversationId || '';
      const approvalId = `appr_${msg.id}`;

      if (msg.method === 'item/tool/requestUserInput') {
        const questions = Array.isArray(params.questions) ? params.questions : [];
        const q0 = questions[0] || { id: 'q0', header: 'Codex 向你提问', question: '请选择或输入回答', options: [] };
        const opts = Array.isArray(q0.options) ? q0.options : [];
        const buttons = opts.map((o, idx) => ({
          label: o.label || `选项 ${idx + 1}`,
          desc: o.description || '',
          kind: 'allow',
          actionType: 'codex-question',
          index: idx
        }));
        pendingApprovals.set(approvalId, {
          id: approvalId,
          rpcId: msg.id,
          threadId,
          method: msg.method,
          type: 'question',
          title: q0.header ? `Codex 提问 · ${q0.header}` : 'Codex 向你提问',
          summary: q0.question || '请选择一个选项或输入自定义回答',
          allowCustom: true,
          questionId: q0.id,
          rawParams: params,
          buttons,
          createdAt: Date.now()
        });
        sendPushNotification('Codex 向你提问', (q0.question || '').slice(0, 120)).catch(() => {});
        return;
      }

      let summary = msg.method;
      if (params.command) summary = `请求执行命令：\n${Array.isArray(params.command) ? params.command.join(' ') : params.command}`;
      else if (params.reason) summary = `${msg.method}\n${params.reason}`;
      else if (params.changes) summary = `请求修改文件：\n${Object.keys(params.changes).slice(0, 6).join('\n')}`;
      else summary = `${msg.method}\n${JSON.stringify(params).slice(0, 260)}`;

      pendingApprovals.set(approvalId, {
        id: approvalId,
        rpcId: msg.id,
        threadId,
        method: msg.method,
        type: 'approval',
        title: msg.method === 'item/permissions/requestApproval' ? 'Codex 请求扩展权限' : 'Codex 请求确认审批',
        summary,
        allowCustom: false,
        rawParams: params,
        buttons: [
          { label: '允许本次', decision: 'accept', kind: 'allow', actionType: 'codex-approval' },
          { label: '本会话始终允许', decision: 'acceptForSession', kind: 'allow', actionType: 'codex-approval' },
          { label: '拒绝', decision: 'decline', kind: 'deny', actionType: 'codex-approval' }
        ],
        createdAt: Date.now()
      });
      sendPushNotification('Codex 等待审批', summary.slice(0, 120)).catch(() => {});
      return;
    }

    // 3. Notifications (streaming turns & deltas)
    const method = msg.method || '';
    const params = msg.params || {};
    if (method === 'serverRequest/resolved' && params.requestId !== undefined) {
      pendingApprovals.delete(`appr_${params.requestId}`);
      return;
    }
    const tid = params.threadId || params.turn?.threadId || '';

    if (method === 'turn/started' && tid) {
      activeTurns.set(tid, {
        turnId: params.turn?.id || params.turnId || '',
        startedAt: Date.now(),
        liveText: '',
        liveThinking: ''
      });
    } else if ((method === 'item/agentMessage/delta' || method === 'agentMessage/delta') && tid) {
      const cur = activeTurns.get(tid) || { turnId: '', startedAt: Date.now(), liveText: '', liveThinking: '' };
      cur.liveText += String(params.delta || params.text || '');
      activeTurns.set(tid, cur);
    } else if ((method === 'item/reasoning/summaryTextDelta' || method === 'item/reasoning/textDelta') && tid) {
      const cur = activeTurns.get(tid) || { turnId: '', startedAt: Date.now(), liveText: '', liveThinking: '' };
      cur.liveThinking += String(params.delta || params.text || '');
      activeTurns.set(tid, cur);
    } else if (method === 'turn/completed' && tid) {
      activeTurns.delete(tid);
      sendPushNotification('Codex 任务已完成', `会话 ${tid.slice(0, 8)} 已执行完毕`).catch(() => {});
    }
  }
}

const codexClient = new CodexAppServerClient();

/* === Push Notifications === */
function getNotifyConfig() {
  const n = userConfig.notify || {};
  return {
    enabled: Boolean(n.enabled),
    barkUrl: String(n.barkUrl || ''),
    webhookUrl: String(n.webhookUrl || '')
  };
}

async function sendPushNotification(title, body) {
  const cfg = getNotifyConfig();
  if (!cfg.enabled) return;
  const tasks = [];
  if (cfg.barkUrl) {
    const base = cfg.barkUrl.replace(/\/+$/, '');
    const url = `${base}/${encodeURIComponent(title)}/${encodeURIComponent(body)}${PUBLIC_URL ? `?url=${encodeURIComponent(PUBLIC_URL)}` : ''}`;
    tasks.push(fetch(url, { signal: AbortSignal.timeout(5000) }).catch(() => {}));
  }
  if (cfg.webhookUrl) {
    const payload = cfg.webhookUrl.includes('feishu')
      ? { msg_type: 'text', content: { text: `${title}\n${body}${PUBLIC_URL ? `\n${PUBLIC_URL}` : ''}` } }
      : { msgtype: 'text', text: { content: `${title}\n${body}${PUBLIC_URL ? `\n${PUBLIC_URL}` : ''}` } };
    tasks.push(fetch(cfg.webhookUrl, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload),
      signal: AbortSignal.timeout(5000)
    }).catch(() => {}));
  }
  await Promise.all(tasks);
}

/* === Rollout JSONL Parser === */
function parseRolloutFile(filePath, threadId) {
  const messages = [];
  let isRunningFromLog = false;
  let lastModel = '';
  let lastEffort = '';
  let tokenUsage = null;

  if (filePath && existsSync(filePath)) {
    try {
      const raw = readFileSync(filePath, 'utf-8');
      const lines = raw.split('\n');
      let openTaskTs = 0;
      let lastEventTs = 0;
      const pendingCalls = new Map();

      for (const line of lines) {
        if (!line.trim()) continue;
        let row;
        try { row = JSON.parse(line); } catch { continue; }
        const p = row.payload || {};
        const ts = row.timestamp ? Date.parse(row.timestamp) : 0;
        if (ts > lastEventTs) lastEventTs = ts;

        if (row.type === 'event_msg') {
          if (p.type === 'task_started') {
            openTaskTs = ts || Date.now();
          } else if (p.type === 'task_complete' || p.type === 'turn_aborted') {
            openTaskTs = 0;
          } else if (p.type === 'thread_settings_applied') {
            if (p.thread_settings?.model) lastModel = p.thread_settings.model;
            if (p.thread_settings?.reasoning_effort) lastEffort = p.thread_settings.reasoning_effort;
          } else if (p.type === 'token_count' && p.info?.total_token_usage) {
            tokenUsage = p.info.total_token_usage;
          } else if (p.type === 'item_completed' && p.item) {
            const it = p.item;
            if (it.type === 'UserMessage') {
              const parts = (it.content || []).map(c => c.text || (c.type === 'localImage' ? `[图片: ${basename(c.path || '')}]` : '')).filter(Boolean);
              const text = parts.join('\n').trim();
              if (text) messages.push({ role: 'user', text });
            } else if (it.type === 'AgentMessage') {
              const parts = (it.content || []).map(c => c.text || '').filter(Boolean);
              const text = parts.join('\n').trim();
              if (text) messages.push({ role: 'assistant', text });
            } else if (it.type === 'Reasoning') {
              const summary = (it.summary_text || it.summary || []).map(x => typeof x === 'string' ? x : (x.text || '')).filter(Boolean).join('\n').trim();
              if (summary) messages.push({ role: 'thinking', text: summary });
            }
          }
        } else if (row.type === 'response_item') {
          if (p.type === 'function_call') {
            const name = p.name || 'tool';
            let summary = name;
            try {
              const args = typeof p.arguments === 'string' ? JSON.parse(p.arguments) : (p.arguments || {});
              if (args.cmd) summary = `${name}: ${String(args.cmd).slice(0, 90)}`;
              else if (args.command) summary = `${name}: ${Array.isArray(args.command) ? args.command.join(' ') : String(args.command)}`.slice(0, 95);
              else if (args.path || args.file_path) summary = `${name}: ${basename(String(args.path || args.file_path))}`;
            } catch {}
            const entry = { role: 'tool', name, summary, output: '' };
            if (p.call_id) pendingCalls.set(p.call_id, entry);
            messages.push(entry);
          } else if (p.type === 'function_call_output') {
            const target = p.call_id ? pendingCalls.get(p.call_id) : null;
            const out = typeof p.output === 'string' ? p.output : JSON.stringify(p.output || '');
            if (target) target.output = out.slice(0, 1200);
          }
        }
      }

      const fileMtime = statSync(filePath).mtimeMs;
      const lastActiveTs = Math.max(openTaskTs, lastEventTs, fileMtime);
      if (openTaskTs > 0 && Date.now() - lastActiveTs < 10 * 60 * 1000) {
        isRunningFromLog = true;
      }
    } catch {}
  }

  // Append live streaming turn content if active via our app-server client
  const live = activeTurns.get(threadId);
  if (live) {
    if (live.liveThinking?.trim()) {
      messages.push({ role: 'thinking', text: live.liveThinking.trim() });
    }
    if (live.liveText?.trim()) {
      messages.push({ role: 'assistant', text: live.liveText.trim() });
    }
  }

  return { messages, isRunningFromLog, lastModel, lastEffort, tokenUsage };
}

const rolloutRunningCache = new Map(); // filePath -> { mtimeMs, size, open }

function quickCheckRolloutRunning(filePath) {
  if (!filePath || !existsSync(filePath)) return false;
  try {
    const st = statSync(filePath);
    const now = Date.now();
    // If file hasn't been touched for >10 minutes, treat as not running
    if (now - st.mtimeMs > 10 * 60 * 1000) {
      rolloutRunningCache.set(filePath, { mtimeMs: st.mtimeMs, size: st.size, open: false });
      return false;
    }
    const cached = rolloutRunningCache.get(filePath);
    if (cached && cached.mtimeMs === st.mtimeMs && cached.size === st.size) {
      return cached.open;
    }

    // Scan backwards from EOF in 256KB chunks until we find the latest task lifecycle event
    const CHUNK = 256 * 1024;
    let fd;
    let open = false;
    let found = false;
    try {
      fd = openSync(filePath, 'r');
      let pos = st.size;
      let carry = '';
      while (pos > 0 && !found) {
        const readLen = Math.min(CHUNK, pos);
        pos -= readLen;
        const buf = Buffer.allocUnsafe(readLen);
        const bytesRead = readSync(fd, buf, 0, readLen, pos);
        const text = buf.toString('utf-8', 0, bytesRead) + carry;
        const lines = text.split('\n');
        // Keep the first (possibly partial) line to prepend to the previous chunk, unless we hit BOF
        carry = pos > 0 ? (lines.shift() || '') : '';
        for (let i = lines.length - 1; i >= 0; i--) {
          const line = lines[i];
          if (!line || (!line.includes('task_started') && !line.includes('task_complete') && !line.includes('turn_aborted'))) continue;
          try {
            const j = JSON.parse(line);
            if (j.type === 'event_msg') {
              const t = j.payload?.type;
              if (t === 'task_started') { open = true; found = true; break; }
              if (t === 'task_complete' || t === 'turn_aborted') { open = false; found = true; break; }
            }
          } catch {}
        }
      }
      if (!found && carry && (carry.includes('task_started') || carry.includes('task_complete') || carry.includes('turn_aborted'))) {
        try {
          const j = JSON.parse(carry);
          if (j.type === 'event_msg') {
            if (j.payload?.type === 'task_started') open = true;
            else if (j.payload?.type === 'task_complete' || j.payload?.type === 'turn_aborted') open = false;
          }
        } catch {}
      }
    } finally {
      if (fd !== undefined) {
        try { closeSync(fd); } catch {}
      }
    }

    rolloutRunningCache.set(filePath, { mtimeMs: st.mtimeMs, size: st.size, open });
    return open;
  } catch {
    return false;
  }
}

/* === Sessions Listing === */
const recentCreatedThreads = new Map(); // id -> { id, title, cwd, model, effort, path, mtime }
let lastSessionsSnapshot = [];
let lastSessionsAt = 0;

async function listSessions() {
  let rows = [];
  try {
    const res = await codexClient.rpc('thread/list', { limit: 60 }, 10000);
    rows = res?.data || [];
    if (rows.length > 0) {
      lastSessionsSnapshot = rows;
      lastSessionsAt = Date.now();
    }
  } catch (err) {
    if (lastSessionsSnapshot.length > 0 && Date.now() - lastSessionsAt < 60 * 1000) {
      rows = lastSessionsSnapshot;
    } else {
      throw err;
    }
  }
  const out = [];
  const seenIds = new Set();
  for (const t of rows) {
    if (!t?.id || t.parentThreadId || seenIds.has(t.id)) continue;
    seenIds.add(t.id);
    if (recentCreatedThreads.has(t.id)) recentCreatedThreads.delete(t.id);
    const cwd = t.cwd || t.environments?.[0]?.cwd || '';
    if (t.path) threadPathCache.set(t.id, t.path);
    if (cwd) threadCwdCache.set(t.id, cwd);
    const liveActive = activeTurns.has(t.id) || t.status?.type === 'active';
    const logActive = !liveActive && quickCheckRolloutRunning(t.path);
    const running = liveActive || logActive;
    const mtime = (t.updatedAt || t.createdAt || 0) * 1000;
    const title = (t.name || t.preview || '').replace(/\s+/g, ' ').trim().slice(0, 80) || `Codex ${t.id.slice(0, 8)}`;
    threadTitleCache.set(t.id, title);
    out.push({
      id: t.id,
      title,
      mainRunning: running,
      running,
      queueCount: getSessionQueue(t.id).length,
      activeSubagents: [],
      activeBgTasks: [],
      workspace: cwd ? basename(cwd) : 'Codex',
      workspacePath: cwd || null,
      branch: t.gitInfo?.branch || '',
      model: t.model || '',
      effort: t.reasoningEffort || '',
      path: t.path || '',
      mtime
    });
  }
  const now = Date.now();
  for (const [id, rec] of recentCreatedThreads.entries()) {
    if (now - rec.mtime > 24 * 3600 * 1000) {
      recentCreatedThreads.delete(id);
      continue;
    }
    if (seenIds.has(id)) continue;
    seenIds.add(id);
    const running = activeTurns.has(id);
    out.push({
      id,
      title: rec.title || '新会话',
      mainRunning: running,
      running,
      queueCount: getSessionQueue(id).length,
      activeSubagents: [],
      activeBgTasks: [],
      workspace: rec.cwd ? basename(rec.cwd) : 'Codex',
      workspacePath: rec.cwd || null,
      branch: '',
      model: rec.model || '',
      effort: rec.effort || '',
      path: rec.path || '',
      mtime: rec.mtime
    });
  }
  out.sort((a, b) => (Number(b.running) - Number(a.running)) || (b.mtime - a.mtime));
  return out;
}

/* === Persistent Message Queue === */
const messageQueues = new Map();
const queueCooldownUntil = new Map();
const queueIdleStreak = new Map();
const queueFlushing = new Set();

function loadQueueState() {
  try {
    if (!existsSync(queueStatePath)) return;
    const raw = JSON.parse(readFileSync(queueStatePath, 'utf-8'));
    for (const [id, arr] of Object.entries(raw || {})) {
      if (Array.isArray(arr) && arr.length) {
        messageQueues.set(id, arr.filter(x => x && typeof x.text === 'string' && x.text.trim()));
      }
    }
  } catch {}
}
function saveQueueState() {
  try {
    const obj = {};
    for (const [id, arr] of messageQueues.entries()) if (arr.length) obj[id] = arr;
    writeFileSync(queueStatePath, JSON.stringify(obj, null, 2));
  } catch {}
}
loadQueueState();

function getSessionQueue(id) {
  return messageQueues.get(id) || [];
}

async function sendTurnToCodex(threadId, text) {
  if (!loadedThreads.has(threadId)) {
    await codexClient.rpc('thread/resume', { threadId }, 15000);
    loadedThreads.add(threadId);
  }
  const preset = PERM_PRESETS[currentPermPreset] || PERM_PRESETS.Auto;
  const params = {
    threadId,
    input: [{ type: 'text', text }],
    approvalPolicy: preset.approvalPolicy
  };
  if (currentModelOverride) params.model = currentModelOverride;
  if (currentEffortOverride) params.effort = currentEffortOverride;

  const result = await codexClient.rpc('turn/start', params, 20000);
  activeTurns.set(threadId, {
    turnId: result?.turn?.id || result?.turnId || '',
    startedAt: Date.now(),
    liveText: '',
    liveThinking: ''
  });
  queueCooldownUntil.set(threadId, Date.now() + 4500);
  return result;
}

async function drainMessageQueues() {
  if (!messageQueues.size || !codexClient.ready) return;
  let sessions;
  try { sessions = await listSessions(); } catch { return; }
  const byId = new Map(sessions.map(s => [s.id, s]));
  const now = Date.now();
  for (const [id, q] of messageQueues.entries()) {
    if (!q.length || queueFlushing.has(id)) continue;
    if ((queueCooldownUntil.get(id) || 0) > now) { queueIdleStreak.set(id, 0); continue; }
    const meta = byId.get(id);
    if (!meta || meta.running || activeTurns.has(id)) {
      queueIdleStreak.set(id, 0);
      continue;
    }
    const streak = (queueIdleStreak.get(id) || 0) + 1;
    queueIdleStreak.set(id, streak);
    if (streak < 2) continue;

    queueFlushing.add(id);
    const nextItem = q[0];
    try {
      await sendTurnToCodex(id, nextItem.text);
      q.shift();
      if (!q.length) messageQueues.delete(id);
      queueIdleStreak.set(id, 0);
      saveQueueState();
    } catch {
      queueIdleStreak.set(id, 0);
    } finally {
      queueFlushing.delete(id);
    }
  }
}
setInterval(drainMessageQueues, 2500);

/* === Host Caffeinate (macOS) === */
let caffeinateProc = null;
function getSystemStatus() {
  const freeMemGB = (os.freemem() / 1073741824).toFixed(1);
  const totalMemGB = (os.totalmem() / 1073741824).toFixed(1);
  const loadAvg = os.loadavg()[0].toFixed(2);
  let battery = '';
  if (process.platform === 'darwin') {
    try {
      const out = execFileSync('pmset', ['-g', 'batt'], { encoding: 'utf-8', timeout: 1500 });
      const m = out.match(/(\d+%[^;\n]*)/);
      if (m) battery = m[1].trim();
    } catch {}
  }
  return {
    platform: process.platform,
    caffeinateSupported: process.platform === 'darwin',
    caffeinate: Boolean(caffeinateProc && !caffeinateProc.killed),
    freeMemGB,
    totalMemGB,
    loadAvg,
    battery
  };
}

/* === Express App === */
const app = express();
app.use(express.json({ limit: '15mb' }));
app.use(express.urlencoded({ extended: false }));
app.use((req, res, next) => {
  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate');
  next();
});

function requireAuth(req, res, next) {
  const cookies = parseCookies(req.headers.cookie);
  if (verifyToken(cookies[COOKIE_NAME])) return next();
  if (req.path.startsWith('/api/')) return res.status(401).json({ ok: false, error: 'Unauthorized' });
  return res.redirect('./login');
}

app.get('/login', (req, res) => {
  const cookies = parseCookies(req.headers.cookie);
  if (verifyToken(cookies[COOKIE_NAME])) return res.redirect('./');
  res.type('html').send(`<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1,maximum-scale=1,user-scalable=no,viewport-fit=cover">
<meta name="apple-mobile-web-app-capable" content="yes">
<meta name="apple-mobile-web-app-status-bar-style" content="black-translucent">
<link rel="manifest" href="./manifest.json">
<title>Codex Pocket</title>
<style>
  body { margin:0; font-family:-apple-system,BlinkMacSystemFont,"PingFang SC",sans-serif; background:#090b10; color:#f0f6fc; display:flex; align-items:center; justify-content:center; min-height:100dvh; }
  .card { width:min(350px,88vw); background:#11151d; border:1px solid #262c36; border-radius:18px; padding:28px 22px; box-sizing:border-box; box-shadow:0 16px 40px rgba(0,0,0,.45); }
  .logo { width:44px; height:44px; border-radius:12px; background:linear-gradient(135deg,#10b981,#06b6d4); display:flex; align-items:center; justify-content:center; font-size:20px; font-weight:800; color:#042f2e; margin:0 auto 14px; }
  h1 { font-size:19px; margin:0 0 6px; text-align:center; }
  p { font-size:13px; color:#8b949e; text-align:center; margin:0 0 20px; }
  input { width:100%; box-sizing:border-box; padding:12px 14px; border-radius:12px; border:1px solid #30363d; background:#0d1117; color:#fff; font-size:15px; outline:none; margin-bottom:14px; }
  input:focus { border-color:#10b981; }
  button { width:100%; padding:12px; border:0; border-radius:12px; background:linear-gradient(135deg,#059669,#10b981); color:#fff; font-size:15px; font-weight:600; cursor:pointer; }
  .err { color:#f87171; font-size:13px; text-align:center; margin-top:10px; }
</style>
</head>
<body>
  <form class="card" method="POST" action="./login">
    <div class="logo">CX</div>
    <h1>Codex Pocket</h1>
    <p>输入访问密码连接电脑端 Codex</p>
    <input type="password" name="password" placeholder="访问密码" required autofocus />
    <button type="submit">进入控制台</button>
    ${req.query.err ? '<div class="err">密码错误，请重试</div>' : ''}
  </form>
</body>
</html>`);
});

app.post('/login', (req, res) => {
  if (req.body?.password === AUTH_PASSWORD) {
    res.cookie(COOKIE_NAME, signToken(Date.now()), { httpOnly: true, sameSite: 'lax', path: '/', maxAge: 14 * 86400 * 1000 });
    return res.redirect('./');
  }
  return res.redirect('./login?err=1');
});

app.get('/vendor/marked.min.js', (req, res) => {
  res.sendFile(join(__dirname, 'node_modules', 'marked', 'lib', 'marked.umd.js'));
});
app.get('/vendor/lucide.min.js', (req, res) => {
  res.sendFile(join(__dirname, 'node_modules', 'lucide', 'dist', 'umd', 'lucide.min.js'));
});

/* === Core Session APIs === */
app.get('/api/sessions', requireAuth, async (req, res) => {
  try {
    const sessions = await listSessions();
    res.json({
      ok: true,
      activeConversationId: sessions[0]?.id || null,
      desktopOnline: codexClient.ready,
      sessions
    });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  }
});

app.get('/api/sessions/:id/messages', requireAuth, async (req, res) => {
  const { id } = req.params;
  try {
    const sessions = await listSessions();
    const meta = sessions.find(s => s.id === id) || null;
    const filePath = meta?.path || threadPathCache.get(id) || '';
    const parsed = parseRolloutFile(filePath, id);
    const running = Boolean(meta?.running || activeTurns.has(id) || parsed.isRunningFromLog);
    const allMessages = parsed.messages || [];
    const reqLimit = Number.parseInt(String(req.query.limit || '200'), 10);
    const maxItems = Number.isFinite(reqLimit) && reqLimit > 0 ? Math.min(reqLimit, 5000) : 200;
    const totalCount = allMessages.length;
    const messages = totalCount > maxItems ? allMessages.slice(-maxItems) : allMessages;
    res.json({
      ok: true,
      id,
      running,
      mainRunning: running,
      activeSubagents: [],
      activeBgTasks: [],
      queue: getSessionQueue(id),
      meta,
      totalCount,
      hasMore: totalCount > messages.length,
      messages
    });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  }
});

app.post('/api/sessions/:id/send', requireAuth, async (req, res) => {
  const { id } = req.params;
  const text = typeof req.body?.text === 'string' ? req.body.text.trim() : '';
  if (!id || !text) return res.status(400).json({ ok: false, error: '参数无效' });
  try {
    const sessions = await listSessions();
    const meta = sessions.find(s => s.id === id);
    const q = getSessionQueue(id);
    const isBusy = Boolean(meta?.running || activeTurns.has(id) || q.length > 0 || (queueCooldownUntil.get(id) || 0) > Date.now());
    if (isBusy) {
      const item = { id: randomBytes(6).toString('hex'), text, createdAt: Date.now() };
      if (!messageQueues.has(id)) messageQueues.set(id, []);
      messageQueues.get(id).push(item);
      queueIdleStreak.set(id, 0);
      saveQueueState();
      return res.json({ ok: true, queued: true, item, queue: getSessionQueue(id) });
    }
    try {
      await sendTurnToCodex(id, text);
      res.json({ ok: true, queued: false, queue: getSessionQueue(id) });
    } catch (sendErr) {
      const msg = String(sendErr?.message || '');
      if (/already has an active or pending turn|already has an active response/i.test(msg)) {
        const item = { id: randomBytes(6).toString('hex'), text, createdAt: Date.now() };
        if (!messageQueues.has(id)) messageQueues.set(id, []);
        messageQueues.get(id).push(item);
        queueIdleStreak.set(id, 0);
        queueCooldownUntil.set(id, Date.now() + 3000);
        saveQueueState();
        return res.json({ ok: true, queued: true, item, queue: getSessionQueue(id) });
      }
      if (/already has (an active|a live local) writer/i.test(msg)) {
        loadedThreads.delete(id);
        return res.status(409).json({
          ok: false,
          error: '该会话正被电脑端 Codex 窗口占用写入锁（active writer）。请在电脑端切换出/关闭该会话后再发，或直接在手机端新建会话。'
        });
      }
      throw sendErr;
    }
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  }
});

app.delete('/api/sessions/:id/queue/:msgId', requireAuth, (req, res) => {
  const { id, msgId } = req.params;
  const q = messageQueues.get(id);
  if (!q) return res.json({ ok: true, queue: [] });
  const next = q.filter(item => item.id !== msgId);
  if (next.length) messageQueues.set(id, next);
  else messageQueues.delete(id);
  saveQueueState();
  res.json({ ok: true, queue: next });
});

app.post('/api/sessions/:id/stop', requireAuth, async (req, res) => {
  const { id } = req.params;
  try {
    const active = activeTurns.get(id);
    const params = { threadId: id };
    if (active?.turnId) params.turnId = active.turnId;
    await codexClient.rpc('turn/interrupt', params, 8000);
    activeTurns.delete(id);
    res.json({ ok: true, clicked: true });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  }
});

/* === Models & Reasoning Efforts === */
app.get('/api/models', requireAuth, async (req, res) => {
  try {
    const [mRes, cRes] = await Promise.all([
      codexClient.rpc('model/list', {}, 8000),
      codexClient.rpc('config/read', {}, 8000).catch(() => ({ config: {} }))
    ]);
    const cfg = cRes?.config || {};
    const activeModel = currentModelOverride || cfg.model || '';
    const activeEffort = currentEffortOverride || cfg.model_reasoning_effort || 'medium';
    const effortLabels = { none: 'None', low: 'Low', medium: 'Medium', high: 'High', xhigh: 'XHigh', max: 'Max' };

    const models = [];
    for (const m of (mRes?.data || [])) {
      if (m.hidden) continue;
      const baseName = m.displayName || m.model || m.id;
      const efforts = (m.supportedReasoningEfforts || []).map(e => e.reasoningEffort);
      if (efforts.length) {
        for (const ef of efforts) {
          models.push({ label: `${baseName} (${effortLabels[ef] || ef})`, model: m.model || m.id, effort: ef, tag: m.isDefault ? '默认' : '' });
        }
      } else {
        models.push({ label: baseName, model: m.model || m.id, effort: '', tag: m.isDefault ? '默认' : '' });
      }
    }
    const selected = activeModel
      ? `${activeModel}${activeEffort ? ` (${effortLabels[activeEffort] || activeEffort})` : ''}`
      : (models[0]?.label || '');
    res.json({ ok: true, selected, models });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  }
});

app.post('/api/models/select', requireAuth, (req, res) => {
  const label = typeof req.body?.label === 'string' ? req.body.label.trim() : '';
  if (!label) return res.status(400).json({ ok: false, error: '缺少模型名称' });
  const m = label.match(/^(.+?)\s*\(([^)]+)\)$/);
  if (m) {
    currentModelOverride = m[1].trim();
    currentEffortOverride = m[2].trim().toLowerCase();
  } else {
    currentModelOverride = label;
    currentEffortOverride = '';
  }
  res.json({ ok: true, selected: label, model: currentModelOverride, effort: currentEffortOverride });
});

/* === Permissions === */
app.get('/api/permissions', requireAuth, (req, res) => {
  const presets = Object.values(PERM_PRESETS).map(({ id, title, desc }) => ({ id, title, desc }));
  res.json({ ok: true, preset: currentPermPreset, current: currentPermPreset, lockedWhileRunning: false, presets });
});

app.post('/api/permissions/select', requireAuth, (req, res) => {
  const raw = String(req.body?.preset || req.body?.id || '').trim();
  const matchedKey = Object.keys(PERM_PRESETS).find(k => k.toLowerCase() === raw.toLowerCase());
  if (!matchedKey) return res.status(400).json({ ok: false, error: '未知权限模式: ' + raw });
  currentPermPreset = matchedKey;
  res.json({ ok: true, selected: currentPermPreset, current: currentPermPreset, preset: PERM_PRESETS[currentPermPreset] });
});

/* === Approvals & User Input Questions === */
app.get('/api/approvals', requireAuth, (req, res) => {
  const list = Array.from(pendingApprovals.values());
  const first = list[0] || null;
  const pending = first ? {
    id: first.id,
    type: first.type || 'approval',
    title: first.title || 'Codex 请求确认审批',
    summary: first.summary,
    sessionId: first.threadId || '',
    sessionTitle: (first.threadId && threadTitleCache.get(first.threadId)) || '',
    allowCustom: Boolean(first.allowCustom),
    actions: first.buttons.map((b, idx) => ({
      label: b.label,
      kind: b.kind,
      actionType: b.actionType || 'codex-approval',
      index: idx
    })),
    hasSubmit: false
  } : null;
  res.json({ ok: true, pending, approvals: list });
});

function handleApprovalAction(req, res) {
  const label = String(req.body?.label || '').trim();
  const customText = String(req.body?.customText || '').trim();
  const approvalId = String(req.body?.id || '').trim();
  const target = approvalId ? pendingApprovals.get(approvalId) : Array.from(pendingApprovals.values())[0];
  if (!target) return res.status(404).json({ ok: false, error: '当前没有待审批或待回答请求' });

  try {
    if (target.method === 'item/tool/requestUserInput') {
      const answerText = customText || label;
      if (!answerText) return res.status(400).json({ ok: false, error: '请选择或输入回答' });
      const qid = target.questionId || 'q0';
      codexClient.respond(target.rpcId, { answers: { [qid]: { answers: [answerText] } } });
      pendingApprovals.delete(target.id);
      return res.json({ ok: true, clicked: answerText });
    }
    const btn = target.buttons.find(b => b.label === label) || target.buttons[0];
    if (target.method === 'item/permissions/requestApproval') {
      const result = btn.decision === 'decline'
        ? { permissions: {}, scope: 'turn' }
        : { permissions: target.rawParams?.permissions || {}, scope: btn.decision === 'acceptForSession' ? 'session' : 'turn' };
      codexClient.respond(target.rpcId, result);
    } else {
      codexClient.respond(target.rpcId, { decision: btn.decision });
    }
    pendingApprovals.delete(target.id);
    res.json({ ok: true, clicked: btn.label });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  }
}
app.post('/api/approvals/action', requireAuth, handleApprovalAction);
app.post('/api/approvals/click', requireAuth, handleApprovalAction);

/* === Projects, Folder Browser & New Session === */
app.get('/api/projects', requireAuth, async (req, res) => {
  try {
    const sessions = await listSessions();
    const seen = new Set();
    const projects = [];
    for (const s of sessions) {
      if (!s.workspacePath || seen.has(s.workspacePath)) continue;
      if (!existsSync(s.workspacePath)) continue;
      seen.add(s.workspacePath);
      projects.push({ id: s.workspacePath, name: basename(s.workspacePath), path: s.workspacePath, isOutside: false });
    }
    const defaultCodexDir = join(os.homedir(), 'Documents', 'Codex');
    if (existsSync(defaultCodexDir) && !seen.has(defaultCodexDir)) {
      projects.push({ id: defaultCodexDir, name: 'Codex 默认工作区', path: defaultCodexDir, isOutside: true });
    }
    projects.push({ id: os.homedir(), name: '主目录 (~)', path: os.homedir(), isOutside: true });
    res.json({ ok: true, projects: projects.slice(0, 20), homeDir: os.homedir() });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  }
});

app.get('/api/fs/dirs', requireAuth, (req, res) => {
  try {
    const home = os.homedir();
    const rawPath = typeof req.query.path === 'string' && req.query.path.trim() ? req.query.path.trim() : home;
    const expanded = rawPath === '~' || rawPath.startsWith('~/') ? join(home, rawPath.slice(1)) : rawPath;
    const current = resolve(expanded);
    if (!existsSync(current) || !statSync(current).isDirectory()) {
      return res.status(400).json({ ok: false, error: `目录不存在: ${current}` });
    }
    const showHidden = req.query.showHidden === '1';
    const entries = readdirSync(current, { withFileTypes: true });
    const dirs = [];
    for (const ent of entries) {
      if (!showHidden && ent.name.startsWith('.')) continue;
      const full = join(current, ent.name);
      let isDir = ent.isDirectory();
      if (!isDir && ent.isSymbolicLink()) {
        try { isDir = statSync(full).isDirectory(); } catch { isDir = false; }
      }
      if (!isDir) continue;
      let isGit = false;
      try { isGit = existsSync(join(full, '.git')); } catch {}
      dirs.push({ name: ent.name, path: full, isGit });
    }
    dirs.sort((a, b) => Number(b.isGit) - Number(a.isGit) || a.name.localeCompare(b.name, 'zh-CN'));
    const parent = dirname(current) !== current ? dirname(current) : null;
    const quickCandidates = [
      { label: '主目录', path: home },
      { label: 'Codex', path: join(home, 'Documents', 'Codex') },
      { label: '开发', path: join(home, '开发') },
      { label: '学习', path: join(home, '学习') },
      { label: '桌面', path: join(home, 'Desktop') },
      { label: '文档', path: join(home, 'Documents') },
      { label: 'Scratch', path: join(home, '.gemini', 'antigravity', 'scratch') }
    ];
    const quickDirs = quickCandidates.filter(c => {
      try { return existsSync(c.path) && statSync(c.path).isDirectory(); } catch { return false; }
    });
    res.json({ ok: true, current, parent, home, quickDirs, dirs: dirs.slice(0, 200) });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  }
});

app.post('/api/sessions/new', requireAuth, async (req, res) => {
  try {
    const projectId = typeof req.body?.projectId === 'string' ? req.body.projectId.trim() : '';
    const customPath = typeof req.body?.customPath === 'string' ? req.body.customPath.trim() : '';
    const prompt = typeof req.body?.prompt === 'string' ? req.body.prompt.trim() : '';
    const modelLabel = typeof req.body?.modelLabel === 'string' ? req.body.modelLabel.trim() : '';

    const cleanProjectId = projectId && projectId !== 'outside-of-project' && projectId !== '__custom__' ? projectId : '';
    let cwd = customPath || cleanProjectId || os.homedir();
    if (cwd === '~' || cwd.startsWith('~/')) cwd = join(os.homedir(), cwd.slice(1));
    cwd = resolve(cwd);
    if (!existsSync(cwd) || !statSync(cwd).isDirectory()) {
      return res.status(400).json({ ok: false, error: `目录不存在: ${cwd}` });
    }

    if (modelLabel) {
      const m = modelLabel.match(/^(.+?)\s*\(([^)]+)\)$/);
      if (m) {
        currentModelOverride = m[1].trim();
        currentEffortOverride = m[2].trim().toLowerCase();
      } else {
        currentModelOverride = modelLabel;
        currentEffortOverride = '';
      }
    }

    const preset = PERM_PRESETS[currentPermPreset] || PERM_PRESETS.Auto;
    const startParams = {
      cwd,
      approvalPolicy: preset.approvalPolicy,
      sandbox: preset.sandbox
    };
    if (currentModelOverride) startParams.model = currentModelOverride;

    const created = await codexClient.rpc('thread/start', startParams, 15000);
    const newId = created?.thread?.id || created?.id;
    if (!newId) throw new Error('未能获取到新会话 ID');
    loadedThreads.add(newId);
    threadCwdCache.set(newId, cwd);
    const threadPath = created?.thread?.path || '';
    if (threadPath) threadPathCache.set(newId, threadPath);
    const initTitle = prompt ? prompt.replace(/\s+/g, ' ').trim().slice(0, 60) : `新会话 (${basename(cwd) || 'Codex'})`;
    threadTitleCache.set(newId, initTitle);
    recentCreatedThreads.set(newId, {
      id: newId,
      title: initTitle,
      cwd,
      model: currentModelOverride || '',
      effort: currentEffortOverride || '',
      path: threadPath,
      mtime: Date.now()
    });

    let sentPrompt = false;
    if (prompt) {
      await sendTurnToCodex(newId, prompt);
      sentPrompt = true;
    }

    res.json({ ok: true, id: newId, sentPrompt });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  }
});

/* === Usage, System, Docs, Git, Upload, Notify === */
app.get('/api/usage', requireAuth, async (req, res) => {
  try {
    const id = typeof req.query.conversationId === 'string' ? req.query.conversationId : (typeof req.query.sessionId === 'string' ? req.query.sessionId : '');
    const filePath = id ? threadPathCache.get(id) : '';
    const parsed = filePath ? parseRolloutFile(filePath, id) : { tokenUsage: null, messages: [] };
    const t = parsed.tokenUsage || {};
    const total = Number(t.total_tokens || 0);
    const input = Number(t.input_tokens || 0);
    const output = Number(t.output_tokens || 0);
    const cached = Number(t.cached_input_tokens || 0);
    const cacheHitPercent = input > 0 ? Math.round((cached / input) * 100) : 0;
    const reqCount = (parsed.messages || []).filter(m => m.role === 'user').length;
    res.json({
      ok: true,
      quotas: [],
      usage: {
        session: { lastContextTokens: total || input, requests: reqCount, cacheHitPercent, lastTps: 0 },
        today: { totalTokens: total, outputTokens: output, cacheHitPercent, requests: reqCount },
        week: { totalTokens: total, outputTokens: output, cacheHitPercent, requests: reqCount }
      },
      system: getSystemStatus()
    });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  }
});

app.get('/api/system/status', requireAuth, (req, res) => {
  res.json({ ok: true, ...getSystemStatus() });
});

app.post('/api/system/caffeinate', requireAuth, (req, res) => {
  if (process.platform !== 'darwin') return res.status(400).json({ ok: false, error: '仅支持 macOS' });
  const enable = Boolean(req.body?.enabled ?? req.body?.enable);
  if (enable && (!caffeinateProc || caffeinateProc.killed)) {
    caffeinateProc = spawn('caffeinate', ['-dimsu'], { stdio: 'ignore' });
  } else if (!enable && caffeinateProc && !caffeinateProc.killed) {
    caffeinateProc.kill();
    caffeinateProc = null;
  }
  res.json({ ok: true, ...getSystemStatus() });
});

function detectFileKind(filePath) {
  const ext = extname(filePath).toLowerCase();
  if (ext === '.md' || ext === '.markdown') return 'markdown';
  if (['.png', '.jpg', '.jpeg', '.webp', '.gif', '.svg'].includes(ext)) return 'image';
  if (['.txt', '.json', '.toml', '.yaml', '.yml', '.js', '.mjs', '.ts', '.tsx', '.py', '.sh', '.css', '.html', '.go', '.rs', '.sql', '.log', '.env'].includes(ext)) return 'code';
  return 'binary';
}

app.get('/api/sessions/:id/docs', requireAuth, (req, res) => {
  const { id } = req.params;
  const cwd = threadCwdCache.get(id);
  const docs = [];
  if (cwd && existsSync(cwd)) {
    try {
      for (const name of readdirSync(cwd)) {
        if (name.startsWith('.')) continue;
        if (!/\.(md|txt|json|toml|yaml|yml|png|jpg|jpeg|webp)$/i.test(name)) continue;
        const full = join(cwd, name);
        const st = statSync(full);
        if (!st.isFile() || st.size > 2 * 1024 * 1024) continue;
        docs.push({ name, path: full, size: st.size, mtime: st.mtimeMs, kind: detectFileKind(full), isScratch: false });
      }
    } catch {}
  }
  docs.sort((a, b) => b.mtime - a.mtime);
  res.json({ ok: true, docs: docs.slice(0, 30) });
});

const BLOCKED_PATH_RE = /(\/\.ssh\/|\/\.gnupg\/|\/\.aws\/|\/\.kube\/|\/\.env(\.|$)|\.pem$|\.key$|\/config\.json$)/i;

function resolveAllowedLocalFile(rawPath) {
  if (!rawPath || typeof rawPath !== 'string') return null;
  let cleaned = rawPath.trim().replace(/#L\d+(-L?\d+)?$/i, '');
  if (cleaned.startsWith('file://')) {
    try {
      cleaned = fileURLToPath(cleaned);
    } catch {
      cleaned = decodeURIComponent(cleaned.replace(/^file:\/\/\//i, '').replace(/^file:\/\//i, ''));
      if (process.platform !== 'win32' && !cleaned.startsWith('/')) cleaned = '/' + cleaned;
    }
  } else {
    try { cleaned = decodeURIComponent(cleaned); } catch {}
    if (process.platform === 'win32' && /^\/[A-Za-z]:[\\/]/.test(cleaned)) {
      cleaned = cleaned.slice(1);
    }
  }
  cleaned = cleaned.replace(/(?<=[^\\/:]):\d+(?::\d+)?$/, '');

  const abs = resolve(cleaned);
  const normalized = abs.replace(/\\/g, '/');
  if (BLOCKED_PATH_RE.test(normalized)) return { forbidden: true };

  if (process.platform === 'win32') {
    if (!/^[A-Za-z]:\//.test(normalized)) return { forbidden: true };
    if (/^[A-Za-z]:\/(Windows|Program Files|Program Files \(x86\)|ProgramData)\//i.test(normalized)) return { forbidden: true };
  } else {
    const rel = relative(resolve(os.homedir()), abs);
    if (rel.startsWith('..') || isAbsolute(rel)) return { forbidden: true };
  }

  if (!existsSync(abs)) return null;
  const st = statSync(abs);
  if (!st.isFile()) return null;
  return { abs, st };
}

app.get('/api/file/raw', requireAuth, (req, res) => {
  const checked = resolveAllowedLocalFile(req.query.path);
  if (!checked) return res.status(404).send('Not found');
  if (checked.forbidden) return res.status(403).send('Forbidden');
  if (req.query.download === '1') {
    const fname = basename(checked.abs);
    const fallback = fname.replace(/[^\x20-\x7E]/g, '_').replace(/["\\]/g, '_');
    res.setHeader('Content-Type', 'application/octet-stream');
    res.setHeader('Content-Disposition', `attachment; filename="${fallback}"; filename*=UTF-8''${encodeURIComponent(fname)}`);
  }
  res.sendFile(checked.abs, { dotfiles: 'allow' });
});

app.get('/api/file', requireAuth, (req, res) => {
  const checked = resolveAllowedLocalFile(req.query.path);
  if (!checked) return res.status(404).json({ ok: false, error: '文件不存在' });
  if (checked.forbidden) return res.status(403).json({ ok: false, error: '路径超出允许范围' });
  const { abs: filePath, st } = checked;
  const kind = detectFileKind(filePath);
  if (kind === 'image' || kind === 'binary') {
    return res.json({ ok: true, name: basename(filePath), path: filePath, size: st.size, kind, truncated: false, content: '' });
  }
  const maxBytes = 200000;
  const raw = readFileSync(filePath, 'utf-8');
  res.json({ ok: true, name: basename(filePath), path: filePath, size: st.size, kind, truncated: raw.length > maxBytes, content: raw.slice(0, maxBytes) });
});

app.get('/api/sessions/:id/git', requireAuth, (req, res) => {
  const cwd = threadCwdCache.get(req.params.id);
  if (!cwd || !existsSync(cwd)) return res.json({ ok: true, isRepo: false, branch: '', files: [] });
  try {
    const branch = execFileSync('git', ['rev-parse', '--abbrev-ref', 'HEAD'], { cwd, encoding: 'utf-8', timeout: 2500 }).trim();
    const out = execFileSync('git', ['status', '--porcelain'], { cwd, encoding: 'utf-8', timeout: 2500 });
    const files = out.split('\n').filter(Boolean).map(line => ({
      status: line.slice(0, 2).trim() || 'M',
      path: line.slice(3).trim()
    }));
    res.json({ ok: true, isRepo: true, branch, files });
  } catch {
    res.json({ ok: true, isRepo: false, branch: '', files: [] });
  }
});

app.get('/api/sessions/:id/git/diff', requireAuth, (req, res) => {
  const cwd = threadCwdCache.get(req.params.id);
  const relFile = typeof req.query.file === 'string' ? req.query.file.trim() : '';
  if (!cwd || !relFile) return res.status(400).json({ ok: false, error: '参数无效' });
  try {
    let diff = execFileSync('git', ['diff', '--', relFile], { cwd, encoding: 'utf-8', timeout: 3000 });
    if (!diff.trim()) {
      const abs = resolve(cwd, relFile);
      if (abs.startsWith(resolve(cwd) + '/') && existsSync(abs) && statSync(abs).isFile()) {
        const content = readFileSync(abs, 'utf-8').slice(0, 65536);
        diff = `--- /dev/null\n+++ b/${relFile}\n` + content.split('\n').map(l => '+' + l).join('\n');
      }
    }
    res.json({ ok: true, file: relFile, diff: diff.slice(0, 200000) || '(无文本差异)' });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  }
});

app.post('/api/upload', requireAuth, (req, res) => {
  try {
    const dataUrl = String(req.body?.dataUrl || '');
    const m = dataUrl.match(/^data:image\/(png|jpeg|jpg|webp|gif);base64,(.+)$/i);
    if (!m) return res.status(400).json({ ok: false, error: '仅支持常见图片格式' });
    mkdirSync(uploadsDir, { recursive: true });
    const ext = m[1].toLowerCase() === 'jpeg' ? 'jpg' : m[1].toLowerCase();
    const fname = `img_${Date.now()}_${randomBytes(3).toString('hex')}.${ext}`;
    const full = join(uploadsDir, fname);
    writeFileSync(full, Buffer.from(m[2], 'base64'));
    res.json({ ok: true, path: full, name: fname });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  }
});

app.get('/api/notify/config', requireAuth, (req, res) => {
  res.json({ ok: true, ...getNotifyConfig() });
});

app.post('/api/notify/config', requireAuth, (req, res) => {
  userConfig.notify = {
    enabled: Boolean(req.body?.enabled),
    barkUrl: String(req.body?.barkUrl || '').trim(),
    webhookUrl: String(req.body?.webhookUrl || '').trim()
  };
  writeFileSync(configPath, JSON.stringify(userConfig, null, 2));
  res.json({ ok: true, ...getNotifyConfig() });
});

app.post('/api/notify/test', requireAuth, async (req, res) => {
  await sendPushNotification('Codex Pocket 测试通知', '手机端推送配置正常！');
  res.json({ ok: true });
});

app.use('/', requireAuth, express.static(join(__dirname, 'public')));

app.use((err, req, res, next) => {
  if (req.path.startsWith('/api/')) {
    return res.status(err?.status || 500).json({ ok: false, error: err?.message || '服务器内部错误' });
  }
  next(err);
});

http.createServer(app).listen(PORT, HOST, () => {
  console.log(`🚀 Codex Pocket running on ${HOST}:${PORT} (${CODEX_WS_URL ? `ws: ${CODEX_WS_URL}` : `binary: ${CODEX_BIN}`})`);
});
