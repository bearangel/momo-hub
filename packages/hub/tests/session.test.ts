// hub 远端会话转发层契约锁（协议 1.15.0；spec momo-studio
// docs/specs/2026-12-27-remote-session-hub-1.15-design.md §5 / §7）——
// 真 socket 多客户端（发起方 L + 执行方 W + 旁观者 X；peer 组用例四个成员）全真 wire 语义。夹具：
// L 组长建 lf 组、W 入组；L task.delegate 给 W；W 以 task.report 上报 running 并回填会话。锁定：
// 转发与对账（换 id + fromNodeId 置位〔客户端伪造值被覆盖〕+ 其余字段原样 + 应答逐字段透传 /
// 迟到·重复·伪造应答静默忽略）/ 授权（委派发起方 + 会话精确匹配 + 每次复核同组；不看委派状态、
// 不看组模式〔peer 组发起方放行、不锚组长〕；退组 / 组解散即收回）/ 调用方版本守卫与载荷形状
// 校验（零转发）/ 目标版本门（目标 1.14 → node_unsupported，零转发）/ WS 信封上限（关系锁 +
// 约 2.5 MiB 的大页完整到达 + 超 4 MiB 的帧断连）/ 离线与在途掉线即时结算 / 超时；
// 另有直接驱动 SessionRouter 的用例（请求方断开、日志这些没有线上可观测面）与一组源码形态锁。
import WebSocket from 'ws';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { openHubDatabase } from '../src/db';
import { ensureHubIdentity } from '../src/identity';
import { enrollNode } from '../src/auth';
import { createHubServer, HUB_WS_MAX_PAYLOAD_BYTES, type HubServer } from '../src/server';
import { NodeRegistry } from '../src/registry';
import { logger } from '../src/logger';
import {
  EVT, PROTOCOL_VERSION, RPC, SESSION_EVENTS_PAGE_BYTES_MAX, SESSION_EVENTS_PAGE_ENVELOPE_MAX, SESSION_EVENTS_PAGE_MAX,
  SESSION_EVENT_WIRE_MAX, SESSION_HEAD_BODY_MAX, SESSION_SEND_BODY_MAX, TASK_WIRE,
  encodeEnvelope, makeRequest, parseEnvelope,
  type Envelope, type RequestEnvelope, type ResponseEnvelope, type SessionEventWire, type SessionEventsRes,
  type SessionMessageHead, type DelegationStatus,
} from 'momo-hub-protocol';

const dataDir = mkdtempSync(join(tmpdir(), 'momo-hub-session-'));
const db = openHubDatabase(dataDir);
const identity = ensureHubIdentity(db);

let server: HubServer;
let wsUrl: string;

// ── 工具（peer-mode.test.ts / remote-view.test.ts 同款客户端骨架；url 可注入供第二个 hub 实例用）──

function connect(name: string, protoVer: string = PROTOCOL_VERSION, url: string = wsUrl) {
  return new Promise<{ ws: WebSocket; nodeId: string; inbox: Envelope[]; next(match: (e: Envelope) => boolean): Promise<Envelope> }>((resolve, reject) => {
    const cred = enrollNode(db, identity.enrollmentToken, name);
    if ('error' in cred) throw new Error('enroll 失败');
    const ws = new WebSocket(url, { headers: { authorization: `Bearer ${cred.deviceToken}` } });
    const inbox: Envelope[] = [];
    const waiters: Array<{ match: (e: Envelope) => boolean; resolve: (e: Envelope) => void }> = [];
    ws.on('message', (data) => {
      const e = parseEnvelope(String(data));
      if (!e) return;
      inbox.push(e);
      const i = waiters.findIndex((w) => w.match(e));
      if (i >= 0) waiters.splice(i, 1)[0]!.resolve(e);
    });
    ws.on('open', () => ws.send(encodeEnvelope(makeRequest(RPC.hello, { protoVer, nodeName: name }))));
    ws.on('error', reject);
    const next = (match: (e: Envelope) => boolean): Promise<Envelope> =>
      new Promise((res) => { const hit = inbox.find(match); if (hit) return res(hit); waiters.push({ match, resolve: res }); });
    void next((e) => e.kind === 'res' && e.method === RPC.hello).then((h) => {
      if (h.kind !== 'res' || !h.ok) reject(new Error('hello 失败'));
      else resolve({ ws, nodeId: cred.nodeId, inbox, next });
    });
  });
}

type Client = Awaited<ReturnType<typeof connect>>;

/** 发 RPC 并保留请求信封（转发矩阵需比对调用方原始 id 与转发新 id）。 */
function callRpcEnv(client: Client, method: string, payload: unknown): { env: RequestEnvelope; res: Promise<Envelope> } {
  const env = makeRequest(method, payload);
  client.ws.send(encodeEnvelope(env));
  return { env, res: client.next((e) => e.kind === 'res' && e.id === env.id) };
}

function callRpc(client: Client, method: string, payload: unknown): Promise<Envelope> {
  return callRpcEnv(client, method, payload).res;
}

function resPayload(e: Envelope): Record<string, unknown> {
  if (e.kind !== 'res') throw new Error('非 res 信封');
  return (e.payload ?? {}) as Record<string, unknown>;
}

/** 断言为 res 信封并收窄类型（Envelope 联合在 expect 之后不收窄）。 */
function asRes(e: Envelope): ResponseEnvelope {
  if (e.kind !== 'res') throw new Error('非 res 信封');
  return e;
}

/** 断言 RPC 成功（失败时把错误载荷带进断言信息）。 */
function expectOk(e: Envelope): void {
  expect(e.kind === 'res' && e.ok, JSON.stringify(e.payload)).toBe(true);
}

/** req 信封的载荷（转发给目标的请求）。 */
function reqPayload(e: Envelope): Record<string, unknown> {
  if (e.kind !== 'req') throw new Error('非 req 信封');
  return (e.payload ?? {}) as Record<string, unknown>;
}

function errOf(e: Envelope): { code: string; message: string; [k: string]: unknown } {
  if (e.kind !== 'res' || e.ok) throw new Error('预期错误响应');
  return e.payload as { code: string; message: string };
}

/** 目标节点发 task.report（res 信封 id=taskId——wire 约定）。 */
function report(client: Client, taskId: string, payload: Record<string, unknown>): void {
  client.ws.send(encodeEnvelope({ v: 1, kind: 'res', id: taskId, method: TASK_WIRE.report, ok: true, payload }));
}

const SESSION_METHODS: readonly string[] = Object.values(RPC.session);
const isSessionReq = (e: Envelope): boolean => e.kind === 'req' && SESSION_METHODS.includes(e.method);
const sessionReqs = (client: Client): Envelope[] => client.inbox.filter(isSessionReq);

/** 已消费的转发 req id（按目标连接计）：inbox 只增不减，同一方法多次转发时每个信封只交付一次。 */
const consumedFwdIds = new WeakMap<Client, Set<string>>();

/** 目标节点等待 hub 转发的 req 信封（session.* 原 method + 新 id）——只取尚未消费的那一条。 */
function awaitForwarded(target: Client, method: string): Promise<RequestEnvelope> {
  let consumed = consumedFwdIds.get(target);
  if (consumed === undefined) {
    consumed = new Set<string>();
    consumedFwdIds.set(target, consumed);
  }
  const taken = consumed;
  return (target.next((e) => e.kind === 'req' && e.method === method && !taken.has(e.id)) as Promise<RequestEnvelope>)
    .then((e) => { taken.add(e.id); return e; });
}

/** 发起 session.* 调用并等目标收到转发 req。若 hub 没转发就先应答了调用方（unknown_method /
 *  forbidden / bad_request / node_offline…），立刻以该应答内容失败——而不是挂到用例超时。 */
async function callAwaitForward(
  caller: Client,
  target: Client,
  method: string,
  payload: unknown,
): Promise<{ env: RequestEnvelope; fwd: RequestEnvelope; res: Promise<Envelope> }> {
  const { env, res } = callRpcEnv(caller, method, payload);
  const fwd = await Promise.race([
    awaitForwarded(target, method),
    res.then((r) => { throw new Error(`hub 未转发即应答调用方：${JSON.stringify(r.payload)}`); }),
  ]);
  return { env, fwd, res };
}

/** 目标节点按转发 req 的 id 回 res（wire 约定：id 关联）。 */
function replyTarget(target: Client, req: Envelope, ok: boolean, payload: unknown): void {
  if (req.kind !== 'req') throw new Error('非 req 信封');
  target.ws.send(encodeEnvelope({ v: 1, kind: 'res', id: req.id, method: req.method, ok, payload }));
}

/** 「请求泄漏到了目标」的哨兵错误。 */
const LEAKED_TO_TARGET = { code: 'internal', message: '【测试哨兵】请求被 hub 转发到了目标节点' };

/** 给目标节点装一个自动应答器：收到 session.* 转发请求就回哨兵错误；返回卸载函数。给「hub 本该在它那里
 *  拦下、不该转发」的用例段用——请求若被转发出去，调用方立刻拿到哨兵（断言当场红、带用例名），
 *  而不是挂到用例超时。 */
function autoRejectSessionReqs(target: Client): () => void {
  const onMessage = (data: WebSocket.RawData): void => {
    const e = parseEnvelope(String(data));
    if (e?.kind === 'req' && isSessionReq(e)) replyTarget(target, e, false, LEAKED_TO_TARGET);
  };
  target.ws.on('message', onMessage);
  return () => { target.ws.off('message', onMessage); };
}

const settle = (ms = 200): Promise<void> => new Promise((r) => setTimeout(r, ms));

// ── 夹具 ──────────────────────────────────────────────────────────────────────

/** lf 组夹具：L（组长）建组，W（执行方）与旁观者 X 凭同一邀请码入组。workerProtoVer 让 W 以指定
 *  协议版本 hello（目标版本门用例：connect 时报 1.14.0）。 */
async function setupLfGroup(
  pref: string, workerProtoVer: string = PROTOCOL_VERSION,
): Promise<{ l: Client; w: Client; x: Client; groupId: string }> {
  const l = await connect(`${pref}-leader`);
  const w = await connect(`${pref}-worker`, workerProtoVer);
  const x = await connect(`${pref}-bystander`);
  const created = await callRpc(l, RPC.group.create, { groupName: `远端会话-${pref}` });
  const groupId = resPayload(created).groupId as string;
  const invite = await callRpc(l, RPC.group.invite, { groupId });
  const inviteCode = resPayload(invite).inviteCode as string;
  await callRpc(w, RPC.group.join, { inviteCode });
  await callRpc(x, RPC.group.join, { inviteCode });
  return { l, w, x, groupId };
}

/** peer 组夹具（peer-mode.test.ts 同款装置）：A 建平行组（建组即带组长绑定承接空间），其余成员入组并各自
 *  绑定承接空间（peer 组的草稿只能委派给已绑定的节点）。clients = [组长 A, …按传入顺序的成员]。 */
async function setupPeerGroup(
  pref: string, members: string[],
): Promise<{ groupId: string; clients: Client[] }> {
  const a = await connect(`${pref}-leader`);
  const created = await callRpc(a, RPC.group.create, { groupName: `远端会话-${pref}`, mode: 'peer', bindWorkspaceName: `${pref}-空间` });
  const groupId = resPayload(created).groupId as string;
  const invite = await callRpc(a, RPC.group.invite, { groupId });
  const inviteCode = resPayload(invite).inviteCode as string;
  const clients: Client[] = [];
  for (const name of members) {
    const c = await connect(`${pref}-${name}`);
    await callRpc(c, RPC.group.join, { inviteCode });
    await callRpc(c, RPC.group.bind, { groupId, workspaceName: `${pref}-空间-${name}` });
    clients.push(c);
  }
  return { groupId, clients: [a, ...clients] };
}

/** L 委派给 W，W 上报 running 并回填会话；等到 L 收到该任务的进度拍（账本已落 session_id）。 */
async function delegateAndRun(
  l: Client, w: Client, groupId: string, pref: string,
): Promise<{ taskId: string; sessionId: string }> {
  const del = await callRpc(l, RPC.task.delegate, {
    groupId, targetNodeId: w.nodeId, workspaceName: `ws-${pref}`,
    task: { title: '远端会话任务', prompt: '请完成并自测' },
  });
  const taskId = resPayload(del).taskId as string;
  const sessionId = `sess-${pref}`;
  report(w, taskId, { status: 'running', sessionId, progress: { lastSeq: 1, excerpt: '开跑' } });
  await l.next((e) => e.kind === 'evt' && e.method === EVT.taskProgress
    && (e.payload as { taskId: string }).taskId === taskId);
  return { taskId, sessionId };
}

function ledgerRow(taskId: string): { status: DelegationStatus; session_id: string | null } | undefined {
  return db.prepare('SELECT status, session_id FROM delegations WHERE task_id = ?').get(taskId) as
    | { status: DelegationStatus; session_id: string | null }
    | undefined;
}

/** 一次完整的 events 往返（正向对照用）：调用方发 → 目标收转发 → 回 pageMaxSeq → 调用方原样收到。 */
async function eventsRoundTrip(caller: Client, target: Client, sessionId: string, pageMaxSeq: number): Promise<void> {
  const { fwd, res } = await callAwaitForward(caller, target, RPC.session.events, { targetNodeId: target.nodeId, sessionId, limit: 50 });
  replyTarget(target, fwd, true, { pageMaxSeq });
  expect(resPayload(await res)).toEqual({ pageMaxSeq });
}

const eventsReq = (w: Client, sessionId: string, extra: Record<string, unknown> = {}): Record<string, unknown> =>
  ({ targetNodeId: w.nodeId, sessionId, ...extra });

/** 序列化后的 UTF-8 字节数（§2 反目标：线上大小一律按序列化后的字节计）。 */
const wireBytes = (x: unknown): number => Buffer.byteLength(JSON.stringify(x), 'utf8');
const MIB = 1024 * 1024;

/** 「按构造合法」的满页（studio 侧 §6.1 四层防线各自不超上限）：事件载荷合计逼近 2 MiB，消息头正文把
 *  整页补到逼近 2.5 MiB 信封预算。填充用 ASCII（每字符 1 字节、JSON 不转义），字节可精确计算。 */
function buildBigPage(): { page: SessionEventsRes; eventBytes: number; envelopeBytes: number } {
  const N_EVENTS = 400;
  const N_MESSAGES = 20;
  const MARGIN = 64 * 1024;
  const mkEvent = (i: number, text: string): SessionEventWire => ({
    seq: i + 1, messageId: `m-big-${i % N_MESSAGES}`, eventType: 'text_delta',
    payload: { mirror: true, text }, createdAt: 1_700_000_000_000,
  });
  const mkHead = (i: number, body: string): SessionMessageHead => ({
    id: `m-big-${i}`, sender: 'assistant', senderSlug: 'dev', senderName: '开发', source: 'local',
    status: 'done', body, createdAt: 1_700_000_000_000,
  });
  // 事件段：每条文本长度 = （合计目标 − 每条固定开销 × 条数）÷ 条数
  const eventsTarget = SESSION_EVENTS_PAGE_BYTES_MAX - MARGIN;
  const eventOverhead = wireBytes(mkEvent(0, ''));
  const eventText = 'x'.repeat(Math.floor((eventsTarget - eventOverhead * N_EVENTS) / N_EVENTS));
  const events = Array.from({ length: N_EVENTS }, (_, i) => mkEvent(i, eventText));
  const eventBytes = events.reduce((sum, e) => sum + wireBytes(e), 0);
  // 消息头段：把整页补到信封预算
  const pageWith = (body: string): SessionEventsRes => ({
    events, messages: Array.from({ length: N_MESSAGES }, (_, i) => mkHead(i, body)),
    agents: [{ slug: 'dev', name: '开发', isLeader: true, modelName: 'm-a' }],
    hasMore: true, pageMaxSeq: N_EVENTS,
  });
  const pageOverhead = wireBytes(pageWith(''));
  const headBody = 'y'.repeat(Math.floor((SESSION_EVENTS_PAGE_ENVELOPE_MAX - MARGIN - pageOverhead) / N_MESSAGES));
  const page = pageWith(headBody);
  return { page, eventBytes, envelopeBytes: wireBytes(page) };
}

beforeAll(async () => {
  server = createHubServer({ db, identity, dataDir });
  const baseUrl = await server.listen(0, '127.0.0.1');
  wsUrl = baseUrl.replace(/^http/, 'ws') + '/ws';
});
afterAll(async () => {
  // close() 内置 close 处理器排空（离线钩子查库——晚到事件不得越过 db.close()）
  await server.close();
  db.close();
  rmSync(dataDir, { recursive: true, force: true });
});

// ────────────────────────────────────────────────────────────────────────────
// 转发与对账（§5.4）
// ────────────────────────────────────────────────────────────────────────────

describe('转发与对账', () => {
  it('发起方调 session.events：W 收到换过 id 的请求、载荷带 fromNodeId=L、其余字段原样；应答逐字段透传（含 pageMaxSeq）', async () => {
    const { l, w, x, groupId } = await setupLfGroup('fwd');
    const { sessionId } = await delegateAndRun(l, w, groupId, 'fwd');
    const req = { groupId, targetNodeId: w.nodeId, sessionId, afterSeq: 120, limit: 200 };
    const page: SessionEventsRes = {
      events: [{
        seq: 121, messageId: 'm-1', eventType: 'text_delta',
        payload: { mirror: true, text: '你好' }, createdAt: 1_700_000_000_000,
      }],
      messages: [{
        id: 'm-1', sender: 'assistant', senderSlug: 'dev', senderName: '开发', source: 'local',
        status: 'streaming', body: '你好', createdAt: 1_700_000_000_000,
      }],
      agents: [{ slug: 'dev', name: '开发', isLeader: true, modelName: 'm-a' }],
      hasMore: true,
      pageMaxSeq: 320,
    };

    const { env, fwd, res } = await callAwaitForward(l, w, RPC.session.events, req);

    // 转发信封：原 method + 新 id（与调用方原始 id 不同）
    expect(fwd.kind).toBe('req');
    expect(fwd.v).toBe(1);
    expect(fwd.method).toBe(RPC.session.events);
    expect(fwd.id).not.toBe(env.id);
    // 载荷：fromNodeId 由 hub 置位为调用方；其余字段原样
    const fp = reqPayload(fwd);
    expect(fp.fromNodeId).toBe(l.nodeId);
    expect(fp.sessionId).toBe(sessionId);
    expect(fp.afterSeq).toBe(120);
    expect(fp.limit).toBe(200);
    expect(fp.targetNodeId).toBe(w.nodeId);
    expect(fwd.payload).toEqual({ ...req, fromNodeId: l.nodeId });

    // 应答逐字段透传（含 pageMaxSeq），回给调用方原始请求 id
    replyTarget(w, fwd, true, page);
    const r = asRes(await res);
    expect(r.ok).toBe(true);
    expect(r.id).toBe(env.id);
    expect(r.method).toBe(RPC.session.events);
    expect(r.payload).toEqual(page);
    expect((r.payload as SessionEventsRes).pageMaxSeq).toBe(320);

    // 定向：旁观者 X 与发起方自己都不收转发 req
    await settle();
    expect(sessionReqs(x)).toHaveLength(0);
    expect(sessionReqs(l)).toHaveLength(0);
    l.ws.close(); w.ws.close(); x.ws.close();
  });

  it('send / stop 同链路：换 id + fromNodeId + 应答原样；目标错误原码原文透传（hub 不校验应答）', async () => {
    const { l, w, x, groupId } = await setupLfGroup('ctl');
    const { sessionId } = await delegateAndRun(l, w, groupId, 'ctl');

    // session.send
    const sendReq = {
      targetNodeId: w.nodeId, sessionId, body: '继续，把测试补上',
      clientMessageId: '11111111-2222-4333-8444-555555555555',
    };
    const s = await callAwaitForward(l, w, RPC.session.send, sendReq);
    expect(s.fwd.method).toBe(RPC.session.send);
    expect(s.fwd.id).not.toBe(s.env.id);
    expect(s.fwd.payload).toEqual({ ...sendReq, fromNodeId: l.nodeId });
    replyTarget(w, s.fwd, true, { accepted: true, mode: 'steer' });
    expect(resPayload(await s.res)).toEqual({ accepted: true, mode: 'steer' });

    // session.stop
    const stopReq = { targetNodeId: w.nodeId, sessionId };
    const t = await callAwaitForward(l, w, RPC.session.stop, stopReq);
    expect(t.fwd.method).toBe(RPC.session.stop);
    expect(t.fwd.id).not.toBe(t.env.id); // 与调用方原始 id 不同
    expect(t.fwd.id).not.toBe(s.fwd.id); // 与上一条转发的 id 不同
    expect(t.fwd.payload).toEqual({ ...stopReq, fromNodeId: l.nodeId });
    replyTarget(w, t.fwd, true, { ok: true });
    expect(resPayload(await t.res)).toEqual({ ok: true });

    // 目标节点的错误：原码原文透传（会话在目标节点已不存在 / 不受理）
    const e = await callAwaitForward(l, w, RPC.session.send, sendReq);
    const targetErr = { code: 'not_found', message: '会话不存在或不受理远端会话消息' };
    replyTarget(w, e.fwd, false, targetErr);
    const er = asRes(await e.res);
    expect(er.ok).toBe(false);
    expect(er.id).toBe(e.env.id);
    expect(er.payload).toEqual(targetErr);
    l.ws.close(); w.ws.close(); x.ws.close();
  });

  it('迟到 / 重复 / 伪造来源的 res 被静默忽略（W 回两次，L 只收到一次应答，hub 不抛）', async () => {
    const { l, w, x, groupId } = await setupLfGroup('dup');
    const { sessionId } = await delegateAndRun(l, w, groupId, 'dup');
    const { env, fwd, res } = await callAwaitForward(l, w, RPC.session.events, eventsReq(w, sessionId, { limit: 50 }));

    // 伪造来源：旁观者 X 持转发 id 回 res——不得被结算
    x.ws.send(encodeEnvelope({ v: 1, kind: 'res', id: fwd.id, method: RPC.session.events, ok: true, payload: { hax: true } }));
    await settle();
    expect(l.inbox.filter((e) => e.kind === 'res' && e.id === env.id)).toHaveLength(0);

    // 目标的真实应答：结算
    replyTarget(w, fwd, true, { pageMaxSeq: 1 });
    expect(resPayload(await res)).toEqual({ pageMaxSeq: 1 });

    // 重复：W 对同一转发 id 再回一次——静默忽略，L 恒一份
    replyTarget(w, fwd, true, { pageMaxSeq: 2 });
    await settle();
    expect(l.inbox.filter((e) => e.kind === 'res' && e.id === env.id)).toHaveLength(1);

    // hub 不抛：同一会话再次调用照常转发与应答（hub 进程内的消息处理器抛错会直接炸掉本测试进程）
    await eventsRoundTrip(l, w, sessionId, 3);
    l.ws.close(); w.ws.close(); x.ws.close();
  });
});

// ────────────────────────────────────────────────────────────────────────────
// 授权（§5.2：会话精确 + 每次复核同组）
// ────────────────────────────────────────────────────────────────────────────

describe('授权（委派发起方 + 会话精确匹配 + 每次复核同组）', () => {
  it('旁观者 X 调同一会话 → forbidden，W 没收到请求；账本里没有的会话 → forbidden；targetNodeId 与账本不符 → forbidden', async () => {
    const { l, w, x, groupId } = await setupLfGroup('authz');
    const { sessionId } = await delegateAndRun(l, w, groupId, 'authz');
    // 正向对照：发起方本人照常转发（证明下方拒绝来自授权而非链路不通）
    await eventsRoundTrip(l, w, sessionId, 1);
    const reqsBefore = sessionReqs(w).length;

    // 旁观者 X（同组成员、非发起方）调同一会话
    const byX = await callRpc(x, RPC.session.events, eventsReq(w, sessionId, { limit: 50 }));
    expect(errOf(byX).code).toBe('forbidden');
    // 账本里没有的会话（发起方自己调也拒）
    const ghost = await callRpc(l, RPC.session.events, eventsReq(w, 'sess-ghost', { limit: 50 }));
    expect(errOf(ghost).code).toBe('forbidden');
    // targetNodeId 与账本不符：指到在线的旁观者 X（若越过授权会真的转发出去）
    const wrongTarget = await callRpc(l, RPC.session.events, eventsReq(x, sessionId, { limit: 50 }));
    expect(errOf(wrongTarget).code).toBe('forbidden');
    // 同码同文——不区分「会话不存在 / 不是你的 / 目标不对」，不泄露会话是否存在
    expect(errOf(ghost).message).toBe(errOf(byX).message);
    expect(errOf(wrongTarget).message).toBe(errOf(byX).message);
    expect(errOf(byX).message).toBe('仅该会话所属委派的发起方可访问');

    // 拒绝发生在转发之前：W、X 都没再收到任何 session.* 请求
    await settle();
    expect(sessionReqs(w)).toHaveLength(reqsBefore);
    expect(sessionReqs(x)).toHaveLength(0);
    l.ws.close(); w.ws.close(); x.ws.close();
  });

  it('会话精确：同组另一发起方读不到别人的会话，各自的会话照常放行（发起方已不是现任组长也照常）', async () => {
    const { l, w, x, groupId } = await setupLfGroup('precise');
    // L（时任组长）委派给 W
    const lSession = await delegateAndRun(l, w, groupId, 'precise-l');
    // 组长转给 X 后 X 也委派给 W——同一目标节点、同一组，另一条会话
    expectOk(await callRpc(l, RPC.group.transfer, { groupId, toNodeId: x.nodeId }));
    const xSession = await delegateAndRun(x, w, groupId, 'precise-x');
    expect(ledgerRow(lSession.taskId)?.session_id).toBe(lSession.sessionId);
    expect(ledgerRow(xSession.taskId)?.session_id).toBe(xSession.sessionId);

    // 交叉访问一律拒（同码同文）
    const cross = await callRpc(x, RPC.session.events, eventsReq(w, lSession.sessionId, { limit: 50 }));
    expect(errOf(cross).code).toBe('forbidden');
    const crossBack = await callRpc(l, RPC.session.events, eventsReq(w, xSession.sessionId, { limit: 50 }));
    expect(errOf(crossBack).code).toBe('forbidden');
    expect(errOf(crossBack).message).toBe(errOf(cross).message);

    await settle();
    expect(sessionReqs(w)).toHaveLength(0);
    // 各自的会话照常：授权锚是「委派发起方」而非「现任组长」——L 已不是组长，仍是自己那条委派的发起方
    await eventsRoundTrip(x, w, xSession.sessionId, 11);
    await eventsRoundTrip(l, w, lSession.sessionId, 22);
    l.ws.close(); w.ws.close(); x.ws.close();
  });

  it('终态委派（W report done）的会话照常放行', async () => {
    const { l, w, x, groupId } = await setupLfGroup('done');
    const { taskId, sessionId } = await delegateAndRun(l, w, groupId, 'done');
    report(w, taskId, { status: 'done' });
    await l.next((e) => e.kind === 'evt' && e.method === EVT.taskCompleted
      && (e.payload as { taskId: string }).taskId === taskId);
    expect(ledgerRow(taskId)?.status).toBe('done');

    // 授权不看委派状态：任务结束后读得到（events）、也接得上话（send）
    await eventsRoundTrip(l, w, sessionId, 9);
    const s = await callAwaitForward(l, w, RPC.session.send, {
      targetNodeId: w.nodeId, sessionId, body: '任务结束了，接着聊', clientMessageId: 'c-after-done',
    });
    expect(reqPayload(s.fwd).fromNodeId).toBe(l.nodeId);
    replyTarget(w, s.fwd, true, { accepted: true, mode: 'turn' });
    expect(resPayload(await s.res)).toEqual({ accepted: true, mode: 'turn' });
    l.ws.close(); w.ws.close(); x.ws.close();
  });

  it('退组即收回：W 退组后 L 调 → forbidden；L 退组后调 → forbidden；组解散后 → forbidden', async () => {
    const eventsCall = async (l: Client, w: Client, sessionId: string) =>
      errOf(await callRpc(l, RPC.session.events, eventsReq(w, sessionId, { limit: 50 })));

    // ① 执行方 W 退组
    const a = await setupLfGroup('leave-w');
    const aRun = await delegateAndRun(a.l, a.w, a.groupId, 'leave-w');
    await eventsRoundTrip(a.l, a.w, aRun.sessionId, 1); // 对照：退组前照常
    expectOk(await callRpc(a.w, RPC.group.leave, { groupId: a.groupId }));
    const aDenied = await eventsCall(a.l, a.w, aRun.sessionId);
    expect(aDenied.code).toBe('forbidden'); // W 仍在线——是授权收回，不是 node_offline
    expect(aDenied.message).toBe('仅该会话所属委派的发起方可访问');
    // 账本行留作历史（session_id 仍在），不等于授权留作历史
    expect(ledgerRow(aRun.taskId)?.session_id).toBe(aRun.sessionId);
    // 重新入组即恢复（复核的是当下的成员关系）
    const aInvite = await callRpc(a.l, RPC.group.invite, { groupId: a.groupId });
    expectOk(await callRpc(a.w, RPC.group.join, { inviteCode: resPayload(aInvite).inviteCode as string }));
    await eventsRoundTrip(a.l, a.w, aRun.sessionId, 2);

    // ② 发起方 L 退组（多成员时组长须先转移组长身份再退组）
    const b = await setupLfGroup('leave-l');
    const bRun = await delegateAndRun(b.l, b.w, b.groupId, 'leave-l');
    await eventsRoundTrip(b.l, b.w, bRun.sessionId, 1); // 对照：退组前照常
    expectOk(await callRpc(b.l, RPC.group.transfer, { groupId: b.groupId, toNodeId: b.w.nodeId }));
    expectOk(await callRpc(b.l, RPC.group.leave, { groupId: b.groupId }));
    const bDenied = await eventsCall(b.l, b.w, bRun.sessionId);
    expect(bDenied.code).toBe('forbidden');
    expect(bDenied.message).toBe('仅该会话所属委派的发起方可访问');
    await settle();
    expect(sessionReqs(b.w)).toHaveLength(1); // 只有对照那一轮

    // ③ 组解散（成员陆续退组后，唯一成员退组 = 解散）：账本行连同 session_id 都还在，访问照样收回
    const c = await setupLfGroup('dissolve');
    const cRun = await delegateAndRun(c.l, c.w, c.groupId, 'dissolve');
    await eventsRoundTrip(c.l, c.w, cRun.sessionId, 1); // 对照：解散前照常
    expectOk(await callRpc(c.w, RPC.group.leave, { groupId: c.groupId }));
    expectOk(await callRpc(c.x, RPC.group.leave, { groupId: c.groupId }));
    expectOk(await callRpc(c.l, RPC.group.leave, { groupId: c.groupId })); // L 成唯一成员——退组 = 解散
    expect(resPayload(await callRpc(c.l, RPC.group.list, {})).groups).toHaveLength(0);
    expect(ledgerRow(cRun.taskId)?.session_id).toBe(cRun.sessionId);
    const cDenied = await eventsCall(c.l, c.w, cRun.sessionId);
    expect(cDenied.code).toBe('forbidden');
    expect(cDenied.message).toBe('仅该会话所属委派的发起方可访问');
    await settle();
    expect(sessionReqs(c.w)).toHaveLength(1); // 只有对照那一轮

    a.l.ws.close(); a.w.ws.close(); a.x.ws.close();
    b.l.ws.close(); b.w.ws.close(); b.x.ws.close();
    c.l.ws.close(); c.w.ws.close(); c.x.ws.close();
  });

  it('两源互不串（1.16.0 归属表）：归属行登记的会话与委派账本里的会话各走各的授权——账本发起方进不了归属会话、归属所有者进不了委派会话', async () => {
    const { l, w, x, groupId } = await setupLfGroup('twosrc');
    const { sessionId } = await delegateAndRun(l, w, groupId, 'twosrc');
    // 归属行直插：会话 sess-twosrc-owner 归 W（owner）与 X（target）——与委派账本里的会话互不相干
    db.prepare(`INSERT INTO session_owners (session_id, group_id, workspace_name, owner_node_id, target_node_id, created_at)
      VALUES ('sess-twosrc-owner', ?, 'ws-twosrc', ?, ?, ?)`).run(groupId, w.nodeId, x.nodeId, Date.now());

    // 正向对照：账本源照常（L 对委派会话）、归属源照常（W 对自己登记的会话）——上方拒绝不是链路问题
    await eventsRoundTrip(l, w, sessionId, 1);
    await eventsRoundTrip(w, x, 'sess-twosrc-owner', 1);

    // 负向①：W 是归属行的所有者——这不给它委派会话的访问权（委派会话仍只认账本发起方 L）
    const wOnDeleg = errOf(await callRpc(w, RPC.session.events, eventsReq(w, sessionId, { limit: 50 })));
    expect(wOnDeleg.code).toBe('forbidden');
    // 负向②：L 是委派发起方——这不给它归属会话的访问权（归属会话仍只认登记的发起方 W）
    const lOnOwned = errOf(await callRpc(l, RPC.session.events, eventsReq(x, 'sess-twosrc-owner', { limit: 50 })));
    expect(lOnOwned.code).toBe('forbidden');
    expect(lOnOwned.message).toBe(wOnDeleg.message); // 同码同文
    await settle();
    expect(sessionReqs(w)).toHaveLength(1); // 只有对照的那一轮（L→W 的账本源往返；第二轮 W 是调用方）
    expect(sessionReqs(x)).toHaveLength(1); // 归属源往返转发给了 X
    l.ws.close(); w.ws.close(); x.ws.close();
  });
});

// ────────────────────────────────────────────────────────────────────────────
// 守卫与载荷形状校验（§5.1 分发守卫 / §5.2 bad_request）
// ────────────────────────────────────────────────────────────────────────────

describe('守卫与载荷形状校验', () => {
  it('调用方协议 1.14.0 → 三老方法 unsupported_method{requiredMinor:15}；四新方法 unsupported_method{requiredMinor:16}（handler 已登记，门槛先于 handler）', async () => {
    // 1.14 节点建组、委派照常（基线方法）——只在调 session.* 时被分发守卫挡下
    const old = await connect('old-caller', '1.14.0');
    const w = await connect('old-target');
    const created = await callRpc(old, RPC.group.create, { groupName: '旧节点调用方' });
    const groupId = resPayload(created).groupId as string;
    const invite = await callRpc(old, RPC.group.invite, { groupId });
    await callRpc(w, RPC.group.join, { inviteCode: resPayload(invite).inviteCode as string });
    const del = await callRpc(old, RPC.task.delegate, {
      groupId, targetNodeId: w.nodeId, workspaceName: 'ws-old',
      task: { title: 't', prompt: 'p' },
    });
    const taskId = resPayload(del).taskId as string;
    report(w, taskId, { status: 'running', sessionId: 'sess-old', progress: { lastSeq: 1, excerpt: '开跑' } });
    await old.next((e) => e.kind === 'evt' && e.method === EVT.taskProgress
      && (e.payload as { taskId: string }).taskId === taskId);

    // 门槛按方法现读：三老方法（1.15）与四新方法（1.16）各自登记的 requiredMinor——
    // handler 已全部登记（1.16.0 起 open / intervene / interventions / answer 进分发表），
    // 分发先查表后过门槛，七方法都落 unsupported_method 可读降级（载荷带 method/requiredMinor）
    for (const method of SESSION_METHODS) {
      const r = await callRpc(old, method, method === RPC.session.send
        ? { targetNodeId: w.nodeId, sessionId: 'sess-old', body: 'hi', clientMessageId: 'c1' }
        : { targetNodeId: w.nodeId, sessionId: 'sess-old', limit: 50 });
      const e = errOf(r);
      const legacy = method === RPC.session.send || method === RPC.session.stop || method === RPC.session.events;
      expect(e.code, method).toBe('unsupported_method');
      expect(e.method, method).toBe(method);
      expect(e.requiredMinor, method).toBe(legacy ? 15 : 16);
    }
    // 对照：同一 1.14 节点调基线方法照常——守卫只对新方法生效
    expectOk(await callRpc(old, RPC.task.list, { groupId }));
    await settle();
    expect(sessionReqs(w)).toHaveLength(0);
    old.ws.close(); w.ws.close();
  });

  it('形状校验：limit 0 / 501、afterSeq -1、body 超 32 KiB、缺 sessionId、clientMessageId 缺失 / 超长（129）→ bad_request，W 没收到请求', async () => {
    const { l, w, x, groupId } = await setupLfGroup('shape');
    const { sessionId } = await delegateAndRun(l, w, groupId, 'shape');
    const base = { targetNodeId: w.nodeId, sessionId };
    const events = RPC.session.events;
    const send = RPC.session.send;
    const bads: Array<{ name: string; method: string; payload: unknown }> = [
      { name: 'limit 0', method: events, payload: { ...base, limit: 0 } },
      { name: `limit ${SESSION_EVENTS_PAGE_MAX + 1}`, method: events, payload: { ...base, limit: SESSION_EVENTS_PAGE_MAX + 1 } },
      { name: 'limit 缺失', method: events, payload: { ...base } },
      { name: 'limit 非整数', method: events, payload: { ...base, limit: 10.5 } },
      { name: 'limit 字符串', method: events, payload: { ...base, limit: '50' } },
      { name: 'afterSeq -1', method: events, payload: { ...base, afterSeq: -1, limit: 50 } },
      { name: 'afterSeq 非整数', method: events, payload: { ...base, afterSeq: 1.5, limit: 50 } },
      { name: 'body 超 32 KiB', method: send, payload: { ...base, body: 'x'.repeat(SESSION_SEND_BODY_MAX + 1), clientMessageId: 'c1' } },
      // 字符数不超、UTF-8 字节超——按字节计，不按字符计
      { name: 'body 字符数不超但 UTF-8 字节超', method: send, payload: { ...base, body: '汉'.repeat(SESSION_SEND_BODY_MAX / 3 + 1), clientMessageId: 'c1' } },
      { name: 'body 非字符串', method: send, payload: { ...base, body: 123, clientMessageId: 'c1' } },
      { name: '缺 clientMessageId', method: send, payload: { ...base, body: 'hi' } },
      { name: 'clientMessageId 空串', method: send, payload: { ...base, body: 'hi', clientMessageId: '' } },
      { name: 'clientMessageId 超长（129）', method: send, payload: { ...base, body: 'hi', clientMessageId: 'c'.repeat(129) } },
      { name: 'clientMessageId 非字符串', method: send, payload: { ...base, body: 'hi', clientMessageId: 123 } },
      { name: '缺 sessionId', method: events, payload: { targetNodeId: w.nodeId, limit: 50 } },
      { name: 'sessionId 空串', method: events, payload: { ...base, sessionId: '', limit: 50 } },
      { name: 'sessionId 超长（129）', method: events, payload: { ...base, sessionId: 's'.repeat(129), limit: 50 } },
      { name: '缺 targetNodeId', method: events, payload: { sessionId, limit: 50 } },
      { name: 'targetNodeId 超长（65）', method: events, payload: { ...base, targetNodeId: 'n'.repeat(65), limit: 50 } },
      { name: '载荷缺省', method: events, payload: undefined },
      { name: '载荷为 null', method: events, payload: null },
      { name: '载荷为数组', method: events, payload: [sessionId] },
    ];
    const stopAutoReject = autoRejectSessionReqs(w);
    for (const b of bads) {
      const r = await callRpc(l, b.method, b.payload);
      expect(errOf(r).code, `用例：${b.name}`).toBe('bad_request');
    }
    stopAutoReject();
    await settle();
    expect(sessionReqs(w)).toHaveLength(0);

    // 边界对照：恰好等于上限的值照常进转发路径（字节恰 32 KiB 的 body / limit 500 / afterSeq 0 / 128 位 clientMessageId）
    const okSend = await callAwaitForward(l, w, send, { ...base, body: 'x'.repeat(SESSION_SEND_BODY_MAX), clientMessageId: 'c'.repeat(128) });
    expect(okSend.fwd.payload).toEqual({ ...base, body: 'x'.repeat(SESSION_SEND_BODY_MAX), clientMessageId: 'c'.repeat(128), fromNodeId: l.nodeId });
    replyTarget(w, okSend.fwd, true, { accepted: true, mode: 'turn' });
    expect(resPayload(await okSend.res)).toEqual({ accepted: true, mode: 'turn' });
    const okEvents = await callAwaitForward(l, w, events, {
      ...base, limit: SESSION_EVENTS_PAGE_MAX, afterSeq: 0,
    });
    expect(okEvents.fwd.payload).toEqual({ ...base, limit: SESSION_EVENTS_PAGE_MAX, afterSeq: 0, fromNodeId: l.nodeId });
    replyTarget(w, okEvents.fwd, true, { pageMaxSeq: 1 });
    expect(resPayload(await okEvents.res)).toEqual({ pageMaxSeq: 1 });

    // 128 位 sessionId（账本回填的上界）：合法登记后照常放行——上界拦的是超长，不是长值
    const long = await delegateAndRun(l, w, groupId, 'x'.repeat(123));
    expect(long.sessionId).toHaveLength(128);
    await eventsRoundTrip(l, w, long.sessionId, 2);
    l.ws.close(); w.ws.close(); x.ws.close();
  });
});

// ────────────────────────────────────────────────────────────────────────────
// 目标版本门（§5.3：转发前按目标连接的 peerProtoVer 复核 minor ≥ 15；与分发守卫对「调用方」
// 版本回的 unsupported_method 是两个码、两道闸）
// ────────────────────────────────────────────────────────────────────────────

describe('目标版本门', () => {
  it('W 协议 1.14.0（connect 时报旧版本）→ L 收到 node_unsupported（message 含 1.14.0 与 1.15），W 没收到请求', async () => {
    // W 以 1.14.0 hello：建组 / 入组 / 接委派 / 上报 running 回填会话都是 1.14 已有的能力，照常成立
    const { l, w, x, groupId } = await setupLfGroup('tgt-old', '1.14.0');
    const { taskId, sessionId } = await delegateAndRun(l, w, groupId, 'tgt-old');
    expect(ledgerRow(taskId)?.session_id).toBe(sessionId); // 授权能过——拦在后面的只能是版本门

    const reqs = [
      [RPC.session.events, eventsReq(w, sessionId, { limit: 50 })],
      [RPC.session.send, { targetNodeId: w.nodeId, sessionId, body: 'hi', clientMessageId: 'c-old' }],
      [RPC.session.stop, { targetNodeId: w.nodeId, sessionId }],
    ] as const;
    // W 像 1.14 节点那样对不认识的 session.* 回错误（哨兵）：hub 若越过了版本门，L 立刻拿到哨兵而不是 node_unsupported
    const stopAutoReject = autoRejectSessionReqs(w);
    for (const [method, payload] of reqs) {
      const e = errOf(await callRpc(l, method, payload));
      expect(e.code, `${method}：hub 不应转发，应直接回 node_unsupported`).toBe('node_unsupported');
      expect(e.message, method).toContain('1.14.0'); // 目标节点的版本
      expect(e.message, method).toContain('1.15'); // 所需版本
    }
    stopAutoReject();
    // 拒绝发生在转发之前：W 没收到任何 session.* 请求
    await settle();
    expect(sessionReqs(w)).toHaveLength(0);

    // 对照：同一个 L、同一组里换成 1.15 的执行方 → 照常转发（证明上面的拒绝来自目标版本门，不是链路）
    const w2 = await connect('tgt-new-worker');
    const invite = await callRpc(l, RPC.group.invite, { groupId });
    await callRpc(w2, RPC.group.join, { inviteCode: resPayload(invite).inviteCode as string });
    const fresh = await delegateAndRun(l, w2, groupId, 'tgt-new');
    await eventsRoundTrip(l, w2, fresh.sessionId, 1);

    l.ws.close(); w.ws.close(); x.ws.close(); w2.ws.close();
  });
});

// ────────────────────────────────────────────────────────────────────────────
// 请求方置位（§4.3：fromNodeId 只有 hub 写，覆盖客户端携带的同名键）
// ────────────────────────────────────────────────────────────────────────────

describe('fromNodeId 由 hub 权威置位', () => {
  it('L 伪造 payload.fromNodeId=X → W 收到的 fromNodeId 仍是 L', async () => {
    const { l, w, x, groupId } = await setupLfGroup('forge');
    const { sessionId } = await delegateAndRun(l, w, groupId, 'forge');
    // 伪造键放在载荷末尾：客户端自己的值若没被覆盖，W 会原样收到 X
    const forged = { fromNodeId: x.nodeId };
    const cases = [
      [RPC.session.events, { targetNodeId: w.nodeId, sessionId, limit: 50, ...forged }, { pageMaxSeq: 1 }],
      [RPC.session.send, { targetNodeId: w.nodeId, sessionId, body: 'hi', clientMessageId: 'c-forge', ...forged }, { accepted: true, mode: 'turn' }],
      [RPC.session.stop, { targetNodeId: w.nodeId, sessionId, ...forged }, { ok: true }],
    ] as const;
    for (const [method, payload, reply] of cases) {
      const { fwd, res } = await callAwaitForward(l, w, method, payload);
      const fp = reqPayload(fwd);
      expect(fp.fromNodeId, method).toBe(l.nodeId);
      expect(fp.fromNodeId, method).not.toBe(x.nodeId);
      // 其余字段原样、伪造值不残留：转发载荷 = 客户端载荷把 fromNodeId 换成 L
      expect(fwd.payload, method).toEqual({ ...payload, fromNodeId: l.nodeId });
      replyTarget(w, fwd, true, reply);
      expect(resPayload(await res), method).toEqual(reply);
    }
    // X 没有以请求方身份留下任何痕迹：它既没发出请求，也没收到转发
    await settle();
    expect(sessionReqs(x)).toHaveLength(0);
    l.ws.close(); w.ws.close(); x.ws.close();
  });
});

// ────────────────────────────────────────────────────────────────────────────
// WS 信封上限（§5.5：1 MiB → 4 MiB 给 session.events 事件页让路；之上仍拦）
// ────────────────────────────────────────────────────────────────────────────

describe('WS 信封上限', () => {
  it('WS 上限关系锁：HUB_WS_MAX_PAYLOAD_BYTES − (SESSION_EVENT_WIRE_MAX + SESSION_HEAD_BODY_MAX) ≥ 1 MiB', () => {
    // 关系锁（改一个不改另一个会红）：只剩一条事件的例外页 = 单条事件 2 MiB + 消息头正文 512 KiB，
    // 上限减去它至少还得剩 1 MiB 给成员清单与信封零头（§5.5 上界证明）
    expect(HUB_WS_MAX_PAYLOAD_BYTES - (SESSION_EVENT_WIRE_MAX + SESSION_HEAD_BODY_MAX)).toBeGreaterThanOrEqual(MIB);
    expect(HUB_WS_MAX_PAYLOAD_BYTES).toBe(4 * 1024 * 1024);
    // 多事件页：整页信封 ≤ 2.5 MiB，装得下
    expect(HUB_WS_MAX_PAYLOAD_BYTES).toBeGreaterThan(SESSION_EVENTS_PAGE_ENVELOPE_MAX);
  });

  it('大页：W 应答约 2.5 MiB 的 session.events 载荷 → L 完整收到（逐字节长度一致）', async () => {
    const { page, eventBytes, envelopeBytes } = buildBigPage();
    // 这一页按构造合法（studio 侧 §6.1 四层防线各自不超上限）……
    expect(page.events.length).toBeLessThanOrEqual(SESSION_EVENTS_PAGE_MAX);
    expect(eventBytes).toBeLessThanOrEqual(SESSION_EVENTS_PAGE_BYTES_MAX);
    expect(Math.max(...page.events.map((e) => wireBytes(e)))).toBeLessThanOrEqual(SESSION_EVENT_WIRE_MAX);
    expect(Math.max(...page.messages.map((m) => wireBytes(m.body)))).toBeLessThanOrEqual(SESSION_HEAD_BODY_MAX);
    expect(envelopeBytes).toBeLessThanOrEqual(SESSION_EVENTS_PAGE_ENVELOPE_MAX);
    // ……且远超旧上限 1 MiB：旧上限下这一帧到不了 hub
    expect(envelopeBytes).toBeGreaterThan(2 * MIB);

    const { l, w, x, groupId } = await setupLfGroup('bigpage');
    const { sessionId } = await delegateAndRun(l, w, groupId, 'bigpage');
    // L 侧的原始帧（逐字节比对用——connect 的 inbox 只留解析后的信封）
    const rawFrames: string[] = [];
    l.ws.on('message', (data) => { rawFrames.push(String(data)); });

    const { env, fwd, res } = await callAwaitForward(l, w, RPC.session.events, eventsReq(w, sessionId, { limit: SESSION_EVENTS_PAGE_MAX }));
    const reply: ResponseEnvelope<SessionEventsRes> = { v: 1, kind: 'res', id: fwd.id, method: RPC.session.events, ok: true, payload: page };
    const raw = encodeEnvelope(reply);
    const sentBytes = Buffer.byteLength(raw, 'utf8');
    expect(sentBytes).toBeGreaterThan(2 * MIB);

    // 两种结局赛跑：L 收到应答 / W 的连接被 hub 断开（超限帧的 ws 行为）
    const wClosed = new Promise<number | undefined>((resolve) => w.ws.once('close', (code) => resolve(code)));
    w.ws.send(raw);
    const outcome = await Promise.race([
      res.then((r) => ({ kind: 'res' as const, r })),
      wClosed.then((code) => ({ kind: 'w-closed' as const, code })),
    ]);
    if (outcome.kind === 'w-closed') {
      throw new Error(`W 的连接被 hub 断开（close code ${outcome.code}）——约 2.5 MiB 的应答帧没过 WS 上限`);
    }
    const r = outcome.r;
    expect(r.kind === 'res' && r.ok, JSON.stringify(r.payload)).toBe(true);
    // 应答原样：整页逐字段相同、pageMaxSeq 不丢
    expect(r.payload).toEqual(page);
    expect((r.payload as SessionEventsRes).pageMaxSeq).toBe(page.pageMaxSeq);
    // 逐字节：L 侧的原始帧 = 应答原样装进回给调用方原始请求 id 的信封（与 W 发出的帧只差请求 id——
    // hub 把转发 id 换回调用方的原始 id，两个 id 等长 → 帧等长）；W 的连接没有被断
    const rawFrame = rawFrames.find((f) => f.includes(`"id":"${env.id}"`));
    expect(rawFrame, 'L 侧应捕获到该应答的原始帧')
      .toBe(`{"v":1,"kind":"res","id":"${env.id}","method":"${RPC.session.events}","ok":true,"payload":${JSON.stringify(page)}}`);
    expect(Buffer.byteLength(rawFrame!, 'utf8')).toBe(sentBytes - Buffer.byteLength(fwd.id) + Buffer.byteLength(env.id));
    expect(wireBytes(r.payload)).toBe(envelopeBytes);
    expect(w.ws.readyState).toBe(WebSocket.OPEN);
    l.ws.close(); w.ws.close(); x.ws.close();
  });

  it('超过 4 MiB 的帧 → 发送方的连接被断（ws maxPayload 行为，记录为事实——上限没有随 4 MiB 一起被摘掉）', async () => {
    const { l, w, x } = await setupLfGroup('oversize');
    // W 发一条整帧 > HUB_WS_MAX_PAYLOAD_BYTES 的 res（id 与任何挂起项无关）
    const oversize = encodeEnvelope({
      v: 1, kind: 'res', id: randomUUID(), method: RPC.session.events, ok: true, payload: { filler: 'x'.repeat(HUB_WS_MAX_PAYLOAD_BYTES) },
    });
    expect(Buffer.byteLength(oversize, 'utf8')).toBeGreaterThan(HUB_WS_MAX_PAYLOAD_BYTES);
    const wClosed = new Promise<number | undefined>((resolve) => w.ws.once('close', (code) => resolve(code)));
    w.ws.send(oversize);
    // hub 侧 ws 对超限帧以 1009 判错——先发关闭帧，再由 @fastify/websocket 的错误处理器 terminate 连接。
    // 关闭帧是否赶在销毁前到达客户端取决于时序（实测两种都出现：整文件跑 1009、单跑 1006），
    // 要记的事实是「发送方的连接被断」——两个码都算
    expect([1006, 1009]).toContain(await wClosed);
    // hub 按普通断连处理：广播 W 离线；其余连接与 hub 本身不受影响
    await l.next((e) => e.kind === 'evt' && e.method === EVT.nodeOffline && (e.payload as { nodeId: string }).nodeId === w.nodeId);
    const still = await callRpc(l, RPC.group.list, {});
    expect(still.kind === 'res' && still.ok).toBe(true);
    l.ws.close(); x.ws.close();
  });
});

// ────────────────────────────────────────────────────────────────────────────
// peer 组（§5.2「不看组模式」：授权锚是委派发起方，不锚组长——peer 组没有组长特权）
// ────────────────────────────────────────────────────────────────────────────

describe('peer 组', () => {
  it('peer 组：成员间草稿委派、W report running 回填会话后，发起方调 session.events 成功；组长之外的成员调 → forbidden', async () => {
    // A 组长（建组即绑定）、B / C / D 成员入组并绑定承接空间
    const { groupId, clients } = await setupPeerGroup('peer-sess', ['b', 'c', 'd']);
    const [a, b, c, d] = clients as [Client, Client, Client, Client];
    // 成员间草稿委派：B（非组长）→ C（非组长，已绑定）；C 上报 running 回填会话
    const del = await callRpc(b, RPC.task.delegate, {
      groupId, targetNodeId: c.nodeId, workspaceName: 'peer-sess-空间',
      task: { title: '平行组草稿', prompt: 'p', draft: true },
    });
    const taskId = resPayload(del).taskId as string;
    const sessionId = 'sess-peer';
    report(c, taskId, { status: 'running', sessionId, progress: { lastSeq: 1, excerpt: '开跑' } });
    await b.next((e) => e.kind === 'evt' && e.method === EVT.taskProgress
      && (e.payload as { taskId: string }).taskId === taskId);
    expect(ledgerRow(taskId)?.session_id).toBe(sessionId);

    // 发起方 B（非组长）调 → 转发给 C、fromNodeId=B、应答原样
    const { fwd, res } = await callAwaitForward(b, c, RPC.session.events, eventsReq(c, sessionId, { limit: 50 }));
    expect(reqPayload(fwd).fromNodeId).toBe(b.nodeId);
    replyTarget(c, fwd, true, { pageMaxSeq: 5 });
    expect(resPayload(await res)).toEqual({ pageMaxSeq: 5 });

    // 组长之外的成员 D（非发起方）调 → forbidden；组长 A 自己（非发起方）调 → forbidden——授权锚是
    // 委派发起方，不是组长；同码同文
    const reqsBefore = sessionReqs(c).length;
    const byD = await callRpc(d, RPC.session.events, eventsReq(c, sessionId, { limit: 50 }));
    expect(errOf(byD).code).toBe('forbidden');
    const byLeader = await callRpc(a, RPC.session.events, eventsReq(c, sessionId, { limit: 50 }));
    expect(errOf(byLeader).code).toBe('forbidden');
    expect(errOf(byLeader).message).toBe(errOf(byD).message);
    expect(errOf(byLeader).message).toBe('仅该会话所属委派的发起方可访问');
    // 拒绝发生在转发之前：C 没再收到请求，A / D 没收到任何 session.* 请求
    await settle();
    expect(sessionReqs(c)).toHaveLength(reqsBefore);
    expect(sessionReqs(a)).toHaveLength(0);
    expect(sessionReqs(d)).toHaveLength(0);
    a.ws.close(); b.ws.close(); c.ws.close(); d.ws.close();
  });
});

// ────────────────────────────────────────────────────────────────────────────
// 离线与超时（§5.4）
// ────────────────────────────────────────────────────────────────────────────

describe('离线与超时', () => {
  it('W 离线 → node_offline；W 在途掉线 → 立即 node_offline（不占超时窗）', async () => {
    // ① 目标已离线：授权不看委派状态（离线把委派迁到 interrupted，账本的 session_id 仍在），
    //    三方法都在 sendTo 判离线处即刻回 node_offline
    const a = await setupLfGroup('off-idle');
    const aRun = await delegateAndRun(a.l, a.w, a.groupId, 'off-idle');
    a.w.ws.close();
    await a.l.next((e) => e.kind === 'evt' && e.method === EVT.nodeOffline
      && (e.payload as { nodeId: string }).nodeId === a.w.nodeId);
    expect(ledgerRow(aRun.taskId)?.status).toBe('interrupted');
    for (const [method, payload] of [
      [RPC.session.events, eventsReq(a.w, aRun.sessionId, { limit: 50 })],
      [RPC.session.send, { targetNodeId: a.w.nodeId, sessionId: aRun.sessionId, body: 'hi', clientMessageId: 'c1' }],
      [RPC.session.stop, { targetNodeId: a.w.nodeId, sessionId: aRun.sessionId }],
    ] as const) {
      const r = await callRpc(a.l, method, payload);
      expect(errOf(r).code, method).toBe('node_offline');
    }

    // ② 目标在途掉线：请求已转发、W 不答即断开 → 立即 node_offline。缺省超时 30 秒远大于用例
    //    上限 15 秒——若走了超时路径只会以 internal 收尾并拖到用例超时，node_offline 即「没占超时窗」
    const b = await setupLfGroup('off-inflight');
    const bRun = await delegateAndRun(b.l, b.w, b.groupId, 'off-inflight');
    const { env, res } = await callAwaitForward(b.l, b.w, RPC.session.events, eventsReq(b.w, bRun.sessionId, { limit: 50 })); // 转发已达 W——故意不答
    b.w.ws.terminate();
    const r = await res;
    expect(r.kind === 'res' && r.id === env.id).toBe(true);
    expect(errOf(r).code).toBe('node_offline');
    expect(errOf(r).message).toContain('离线');

    // ③ 请求方在途掉线不炸 hub：L 断开 → 挂起项结算、结果丢弃；W 的迟到应答与 hub 后续链路照常
    const c = await setupLfGroup('off-caller');
    const cRun = await delegateAndRun(c.l, c.w, c.groupId, 'off-caller');
    const { fwd } = await callAwaitForward(c.l, c.w, RPC.session.events, eventsReq(c.w, cRun.sessionId, { limit: 50 }));
    c.l.ws.terminate();
    await c.w.next((e) => e.kind === 'evt' && e.method === EVT.nodeOffline
      && (e.payload as { nodeId: string }).nodeId === c.l.nodeId);
    replyTarget(c.w, fwd, true, { late: true }); // 无处投递——hub 不得因向死 socket 回 res 而炸
    await settle();
    const still = await callRpc(c.w, RPC.group.list, {});
    expect(still.kind === 'res' && still.ok).toBe(true);

    a.l.ws.close(); a.x.ws.close();
    b.l.ws.close(); b.x.ws.close();
    c.w.ws.close(); c.x.ws.close();
  });

  // 整分支终审修复波 H2：session.ts 头注释第 4 条声明的行为此前没有用例——请求方断开时挂起项
  // 结算并丢弃结果，「res 写向的是已断开的那条 socket，不泄漏给同 nodeId 重连后的另一条连接」。
  // 真 socket 多客户端夹具：L 的在途请求已转发到 W（不答）→ L 断开 → 以同名重连（enrollNode 对
  // 已存在的节点名复用 nodeId）→ W 的迟到应答到达 hub → 新连接什么也收不到；对照：新连接自己
  // 发起的一次往返照常收到（证明「收不到」不是连接坏了）。
  it('调用方以同 nodeId 重连：旧连接的在途应答到达 → 新连接收不到（不泄漏给同 nodeId 的另一条连接）；新连接自己的往返照常', async () => {
    const g = await setupLfGroup('recon');
    const run = await delegateAndRun(g.l, g.w, g.groupId, 'recon');
    const oldL = g.l;
    // 旧连接：请求已转发到 W——故意不答，然后断开
    const { env, fwd } = await callAwaitForward(oldL, g.w, RPC.session.events, eventsReq(g.w, run.sessionId, { limit: 50 }));
    oldL.ws.terminate();
    // 等 hub 处理完这次断开（广播 node.offline 之前挂起项已结算、结果写向已断开的那条 socket）
    await g.w.next((e) => e.kind === 'evt' && e.method === EVT.nodeOffline
      && (e.payload as { nodeId: string }).nodeId === oldL.nodeId);

    // 以同名重连 → 同 nodeId（夹具前提）
    const newL = await connect('recon-leader');
    expect(newL.nodeId).toBe(oldL.nodeId);
    // 类型守卫：只收 res 信封（Envelope 联合上没有 id——仓的 typecheck 不扫 tests/，这里自己收窄）
    const sessionRes = (c: Client): ResponseEnvelope[] =>
      c.inbox.filter((e): e is ResponseEnvelope => e.kind === 'res' && SESSION_METHODS.includes(e.method));
    expect(sessionRes(newL)).toHaveLength(0);

    // 旧连接的在途应答此时到达：挂起项已不在表上 → 静默忽略，新连接什么也收不到
    replyTarget(g.w, fwd, true, { pageMaxSeq: 999, late: true });
    await settle();
    expect(sessionRes(newL)).toHaveLength(0);
    expect(newL.inbox.filter((e) => e.kind === 'res' && e.id === env.id)).toHaveLength(0);

    // 对照：新连接自己发起的一次往返照常收到——且收到的是这一次的应答（不是旧连接那条）
    await eventsRoundTrip(newL, g.w, run.sessionId, 7);
    expect(sessionRes(newL)).toHaveLength(1);
    expect(sessionRes(newL)[0]!.id).not.toBe(env.id);

    newL.ws.close(); g.w.ws.close(); g.x.ws.close();
  });

  it('超时：W 不应答 → L 收到 internal「目标节点响应超时」（forwardTimeoutMs 调小）', async () => {
    // 第二个 hub 实例：sessionForwardTimeoutMs 注入同时覆盖 events（缺省 30s）与 send / stop（缺省 15s）。
    // 注入 400ms 而不是更小：转发要走 hub → W 的真实 socket 往返、W 收到才算「已转发」，重负载下
    // 这一段可能超过一两百毫秒——定时器先到会让 callAwaitForward 误判成「hub 未转发即应答」（假红）。
    const server2 = createHubServer({ db, identity, dataDir, sessionForwardTimeoutMs: 400 });
    const wsUrl2 = (await server2.listen(0, '127.0.0.1')).replace(/^http/, 'ws') + '/ws';
    try {
      const l = await connect('timeout-leader', PROTOCOL_VERSION, wsUrl2);
      const w = await connect('timeout-worker', PROTOCOL_VERSION, wsUrl2);
      const created = await callRpc(l, RPC.group.create, { groupName: '超时组' });
      const groupId = resPayload(created).groupId as string;
      const invite = await callRpc(l, RPC.group.invite, { groupId });
      await callRpc(w, RPC.group.join, { inviteCode: resPayload(invite).inviteCode as string });
      const del = await callRpc(l, RPC.task.delegate, {
        groupId, targetNodeId: w.nodeId, workspaceName: 'ws-timeout',
        task: { title: 't', prompt: 'p' },
      });
      const taskId = resPayload(del).taskId as string;
      report(w, taskId, { status: 'running', sessionId: 'sess-timeout', progress: { lastSeq: 1, excerpt: '开跑' } });
      await l.next((e) => e.kind === 'evt' && e.method === EVT.taskProgress
        && (e.payload as { taskId: string }).taskId === taskId);

      for (const [method, payload] of [
        [RPC.session.events, { targetNodeId: w.nodeId, sessionId: 'sess-timeout', limit: 50 }],
        [RPC.session.send, { targetNodeId: w.nodeId, sessionId: 'sess-timeout', body: 'hi', clientMessageId: 'c1' }],
      ] as const) {
        const { env, fwd, res } = await callAwaitForward(l, w, method, payload); // 已转发——故意不答
        const r = await res;
        expect(r.kind === 'res' && r.id === env.id, method).toBe(true);
        const e = errOf(r);
        expect(e.code, method).toBe('internal');
        expect(e.message, method).toBe('目标节点响应超时');
        // 迟到的应答：挂起项已结算——静默忽略，L 不会收到第二份
        replyTarget(w, fwd, true, { late: true });
        await settle();
        expect(l.inbox.filter((e2) => e2.kind === 'res' && e2.id === env.id), method).toHaveLength(1);
      }
      // 超时结算后挂起表已清：hub 后续链路照常
      await eventsRoundTrip(l, w, 'sess-timeout', 7);
      l.ws.close(); w.ws.close();
    } finally {
      await server2.close();
    }
  });
});

// ────────────────────────────────────────────────────────────────────────────
// 挂起项结算（直接驱动 SessionRouter）——「请求方断开 → 结算并丢弃结果」没有线上可观测面
// （结果写向已断开的那条 socket），只能直接驱动路由器锁定；账本行是真库（SQL 直插）。
// ────────────────────────────────────────────────────────────────────────────

describe('挂起项结算（直接驱动 SessionRouter，真库 + 桩 socket）', () => {
  /** 目标节点的桩连接：记录 hub 发出的信封、按「已送达」回调（sendTo → 'sent'）。
   *  peerProtoVer 是这条连接 hello 时上报的协议版本（目标版本门 / 日志用例让目标报 1.14.0）。 */
  function stubTarget(nodeId: string, peerProtoVer: string = PROTOCOL_VERSION): { registry: NodeRegistry; sent: RequestEnvelope[] } {
    const sent: RequestEnvelope[] = [];
    const ws = {
      send: (raw: string, cb?: (err?: Error) => void) => { sent.push(parseEnvelope(raw) as RequestEnvelope); cb?.(undefined); },
    } as unknown as WebSocket;
    const registry = new NodeRegistry();
    registry.add({ nodeId, nodeName: 'stub-target', ws, alive: true, peerProtoVer });
    return { registry, sent };
  }

  /** 账本直插：组 + 双方成员 + 一条回填了会话的委派（by 委派给 target）。 */
  function seedDelegation(byNodeId: string, targetNodeId: string, sessionId: string): void {
    const now = Date.now();
    const groupId = randomUUID();
    db.prepare('INSERT INTO groups (id, name, leader_node_id, created_at) VALUES (?, ?, ?, ?)').run(groupId, `单测组-${groupId}`, byNodeId, now);
    db.prepare('INSERT INTO group_members (group_id, node_id, joined_at) VALUES (?, ?, ?)').run(groupId, byNodeId, now);
    db.prepare('INSERT INTO group_members (group_id, node_id, joined_at) VALUES (?, ?, ?)').run(groupId, targetNodeId, now);
    db.prepare(`INSERT INTO delegations
      (task_id, group_id, workspace_name, target_node_id, by_node_id, title, status, session_id, created_at, updated_at)
      VALUES (?, ?, 'ws', ?, ?, 't', 'running', ?, ?, ?)`)
      .run(randomUUID(), groupId, targetNodeId, byNodeId, sessionId, now, now);
  }

  it('目标断开 / 请求方断开都即时以 node_offline 结算；无关节点断开不影响；来源非目标的 res 不结算、目标的 res 原样结算', async () => {
    const { SessionRouter } = await import('../src/session');
    const caller = 'unit-caller';
    const target = 'unit-target';
    const sessionId = 'sess-unit';
    seedDelegation(caller, target, sessionId);
    const { registry, sent } = stubTarget(target);
    const router = new SessionRouter(db, registry);
    const ctx = { db, registry, nodeId: caller };
    const stopReq = { targetNodeId: target, sessionId };

    // 请求方断开：挂起项即时结算（不等超时），结果无处投递
    const p1 = router.handleSession(ctx, RPC.session.stop, stopReq);
    router.onNodeOffline(caller);
    expect(await p1).toEqual({ ok: false, error: { code: 'node_offline', message: '请求方已断开' } });

    // 目标断开：node_offline
    const p2 = router.handleSession(ctx, RPC.session.stop, stopReq);
    router.onNodeOffline(target);
    expect(await p2).toEqual({ ok: false, error: { code: 'node_offline', message: '目标节点在处理期间离线' } });

    // 无关节点断开：不影响在途项
    const p3 = router.handleSession(ctx, RPC.session.send, { ...stopReq, body: 'hi', clientMessageId: 'c1' });
    router.onNodeOffline('unit-bystander');
    const fwd = sent[sent.length - 1]!;
    expect(fwd.kind).toBe('req');
    // 来源非该转发目标的 res → 不结算（仍挂起）
    router.acceptSessionRes('unit-bystander', { v: 1, kind: 'res', id: fwd.id, method: RPC.session.send, ok: true, payload: { hax: true } });
    expect(await Promise.race([p3.then(() => 'settled'), settle(50).then(() => 'pending')])).toBe('pending');
    // 目标的 res → 原样结算（错误载荷原码原文）
    router.acceptSessionRes(target, { v: 1, kind: 'res', id: fwd.id, method: RPC.session.send, ok: false, payload: { code: 'not_found', message: '会话不存在' } });
    expect(await p3).toEqual({ ok: false, error: { code: 'not_found', message: '会话不存在' } });
    // 结算后的重复 res → 静默忽略（不抛）
    router.acceptSessionRes(target, { v: 1, kind: 'res', id: fwd.id, method: RPC.session.send, ok: true, payload: { dup: true } });
    // 未知 id 的 res → 静默忽略
    router.acceptSessionRes(target, { v: 1, kind: 'res', id: randomUUID(), method: RPC.session.send, ok: true, payload: null });
  });

  it('同一会话两条在途、应答乱序到达，各回各家（按转发 id 对账，不按会话、不按到达顺序）', async () => {
    const { SessionRouter } = await import('../src/session');
    const caller = 'unit-order-caller';
    const target = 'unit-order-target';
    const sessionId = 'sess-order';
    seedDelegation(caller, target, sessionId);
    const { registry, sent } = stubTarget(target);
    const router = new SessionRouter(db, registry);
    const ctx = { db, registry, nodeId: caller };

    // 同一会话、同一目标的两条在途：一条 events、一条 send（方法不同，对账只认转发 id）
    const p1 = router.handleSession(ctx, RPC.session.events, { targetNodeId: target, sessionId, afterSeq: 0, limit: 10 });
    const p2 = router.handleSession(ctx, RPC.session.send, { targetNodeId: target, sessionId, body: 'hi', clientMessageId: 'c-order' });
    expect(sent).toHaveLength(2);
    const [f1, f2] = sent as [RequestEnvelope, RequestEnvelope];
    expect(f1.method).toBe(RPC.session.events);
    expect(f2.method).toBe(RPC.session.send);
    expect(f1.id).not.toBe(f2.id);
    // 目标还没应答：两条都挂起
    expect(await Promise.race([p1.then(() => 'settled'), settle(30).then(() => 'pending')])).toBe('pending');
    expect(await Promise.race([p2.then(() => 'settled'), settle(30).then(() => 'pending')])).toBe('pending');

    // 乱序：先回第二条（send），再回第一条（events，带错误）——每条应筘认领的是自己那条转发
    router.acceptSessionRes(target, { v: 1, kind: 'res', id: f2.id, method: RPC.session.send, ok: true, payload: { accepted: true, mode: 'turn' } });
    expect(await p2).toEqual({ ok: true, payload: { accepted: true, mode: 'turn' } });
    // 第一条此刻仍挂起（send 的应答没有被误记到 events 上）
    expect(await Promise.race([p1.then(() => 'settled'), settle(30).then(() => 'pending')])).toBe('pending');
    router.acceptSessionRes(target, { v: 1, kind: 'res', id: f1.id, method: RPC.session.events, ok: false, payload: { code: 'not_found', message: '会话不存在' } });
    expect(await p1).toEqual({ ok: false, error: { code: 'not_found', message: '会话不存在' } });

    // 两条都结算完：同一 id 再回一次 → 静默忽略（不抛、不改写已结算的结果）
    router.acceptSessionRes(target, { v: 1, kind: 'res', id: f2.id, method: RPC.session.send, ok: true, payload: { accepted: true, mode: 'steer' } });
    router.acceptSessionRes(target, { v: 1, kind: 'res', id: f1.id, method: RPC.session.events, ok: true, payload: { pageMaxSeq: 99 } });
    expect(await p2).toEqual({ ok: true, payload: { accepted: true, mode: 'turn' } });
    expect(await p1).toEqual({ ok: false, error: { code: 'not_found', message: '会话不存在' } });
  });

  it('注册表里没有目标 → 即时 node_offline「目标节点不在线」（不占超时窗）；forwardTimeoutMs 注入同时覆盖 events 与 send 两类超时', async () => {
    const { SessionRouter } = await import('../src/session');
    const caller = 'unit-caller-2';
    const target = 'unit-target-2';
    seedDelegation(caller, target, 'sess-unit-2');
    const ctx = (registry: NodeRegistry) => ({ db, registry, nodeId: caller });
    const eventsReq = { targetNodeId: target, sessionId: 'sess-unit-2', limit: 10 };
    const sendReq = { targetNodeId: target, sessionId: 'sess-unit-2', body: 'hi', clientMessageId: 'c1' };

    const empty = new NodeRegistry();
    const noTarget = new SessionRouter(db, empty);
    const offline = { ok: false, error: { code: 'node_offline', message: '目标节点不在线' } };
    expect(await noTarget.handleSession(ctx(empty), RPC.session.events, eventsReq)).toEqual(offline);
    expect(await noTarget.handleSession(ctx(empty), RPC.session.send, sendReq)).toEqual(offline);

    const { registry } = stubTarget(target);
    const fast = new SessionRouter(db, registry, { forwardTimeoutMs: 20 });
    const timedOut = { ok: false, error: { code: 'internal', message: '目标节点响应超时' } };
    expect(await fast.handleSession(ctx(registry), RPC.session.events, eventsReq)).toEqual(timedOut);
    expect(await fast.handleSession(ctx(registry), RPC.session.send, sendReq)).toEqual(timedOut);
    expect(await fast.handleSession(ctx(registry), RPC.session.stop, { targetNodeId: target, sessionId: 'sess-unit-2' })).toEqual(timedOut);
  });

  it('日志不带正文：授权失败 / 超时 / 离线结算三条 warn 的参数序列化后不含 body 与事件载荷原文（spy logger.warn）', async () => {
    const { SessionRouter } = await import('../src/session');
    // 两个哨兵：正文与事件载荷各一个（全局唯一——日志参数里出现即泄漏）
    const bodySecret = `BODY-SECRET-${randomUUID()}`;
    const payloadSecret = `PAYLOAD-SECRET-${randomUUID()}`;
    const warn = vi.spyOn(logger, 'warn').mockImplementation(() => {});
    try {
      const caller = 'log-caller';
      const bystander = 'log-bystander';
      const target = 'log-target';
      const sessionId = 'sess-log';
      seedDelegation(caller, target, sessionId);
      const ctx = (nodeId: string, reg: NodeRegistry) => ({ db, registry: reg, nodeId });
      const { registry, sent } = stubTarget(target);
      const sendReq = { targetNodeId: target, sessionId, body: bodySecret, clientMessageId: 'c-log' };
      const eventsReq = { targetNodeId: target, sessionId, limit: 50 };

      // ① 授权失败：旁观者带着正文调 send → forbidden
      const router = new SessionRouter(db, registry);
      expect(await router.handleSession(ctx(bystander, registry), RPC.session.send, sendReq))
        .toEqual({ ok: false, error: { code: 'forbidden', message: '仅该会话所属委派的发起方可访问' } });

      // ② 超时：发起方带着正文调 send，目标不应答 → internal；随后目标迟到的事件页（带事件载荷）静默丢弃
      const fast = new SessionRouter(db, registry, { forwardTimeoutMs: 20 });
      expect(await fast.handleSession(ctx(caller, registry), RPC.session.send, sendReq))
        .toEqual({ ok: false, error: { code: 'internal', message: '目标节点响应超时' } });
      fast.acceptSessionRes(target, {
        v: 1, kind: 'res', id: randomUUID(), method: RPC.session.events, ok: true,
        payload: { events: [{ payload: { text: payloadSecret } }], pageMaxSeq: 1 },
      });

      // ③ 离线结算三处：目标在途断开 / 请求方在途断开 / 目标不在线（sendTo → 'offline'）
      const p1 = router.handleSession(ctx(caller, registry), RPC.session.events, eventsReq);
      router.onNodeOffline(target);
      expect(await p1).toEqual({ ok: false, error: { code: 'node_offline', message: '目标节点在处理期间离线' } });
      const p2 = router.handleSession(ctx(caller, registry), RPC.session.events, eventsReq);
      router.onNodeOffline(caller);
      expect(await p2).toEqual({ ok: false, error: { code: 'node_offline', message: '请求方已断开' } });
      const empty = new NodeRegistry();
      expect(await new SessionRouter(db, empty).handleSession(ctx(caller, empty), RPC.session.send, sendReq))
        .toEqual({ ok: false, error: { code: 'node_offline', message: '目标节点不在线' } });

      // 正文确实走过了路由器（转发给目标的载荷里有它）——「日志里没有」才是有意义的结论
      expect(JSON.stringify(sent.map((e) => e.payload))).toContain(bodySecret);

      // 三类 warn 共五条都发生了；每条的字段恰是 §5.6 的四个——method / callerNodeId / targetNodeId / sessionId
      const sessionWarns = warn.mock.calls.filter(([msg]) => typeof msg === 'string' && msg.startsWith('会话'));
      const messages = sessionWarns.map(([msg]) => msg as string);
      expect(messages.filter((m) => m.includes('会话访问被拒'))).toHaveLength(1);
      expect(messages.filter((m) => m.includes('会话转发超时'))).toHaveLength(1);
      expect(messages.filter((m) => m.includes('会话转发离线结算'))).toHaveLength(3);
      for (const [msg, meta] of sessionWarns) {
        expect(Object.keys(meta as Record<string, unknown>).sort(), String(msg))
          .toEqual(['callerNodeId', 'method', 'sessionId', 'targetNodeId']);
      }
      // 参数序列化后不含正文与事件载荷原文（查全部 warn 调用，不只会话相关的）
      for (const call of warn.mock.calls) {
        expect(JSON.stringify(call)).not.toContain(bodySecret);
        expect(JSON.stringify(call)).not.toContain(payloadSecret);
      }
    } finally {
      warn.mockRestore();
    }
  });

  it('目标协议过旧的 warn 带四个字段加 targetProtoVer（= 目标 hello 上报的版本）、不带载荷（§5.6 四条 warn 里的第四条；请求没有转发出去）', async () => {
    const { SessionRouter } = await import('../src/session');
    const bodySecret = `BODY-SECRET-${randomUUID()}`;
    const warn = vi.spyOn(logger, 'warn').mockImplementation(() => {});
    try {
      const caller = 'log-ver-caller';
      const target = 'log-ver-target';
      const sessionId = 'sess-log-ver';
      seedDelegation(caller, target, sessionId);
      const { registry, sent } = stubTarget(target, '1.14.0');
      // 转发超时调小：版本门若失效（请求被转发出去、桩目标不应答），本条几毫秒内红，而不是等 15 秒的缺省超时
      const out = await new SessionRouter(db, registry, { forwardTimeoutMs: 20 }).handleSession({ db, registry, nodeId: caller }, RPC.session.send, {
        targetNodeId: target, sessionId, body: bodySecret, clientMessageId: 'c-log-ver',
      });
      expect(out).toMatchObject({ ok: false, error: { code: 'node_unsupported' } });
      expect((out as { error: { message: string } }).error.message).toContain('1.14.0');
      expect(sent).toHaveLength(0); // 没转发——正文没出 hub
      const gateWarns = warn.mock.calls.filter(([msg]) => typeof msg === 'string' && msg.includes('协议过旧'));
      expect(gateWarns).toHaveLength(1);
      const gateMeta = gateWarns[0]![1] as Record<string, unknown>;
      // 字段集恰是 §5.6 的四个 + targetProtoVer（目标连接 hello 上报的协议版本，非敏感）
      expect(Object.keys(gateMeta).sort())
        .toEqual(['callerNodeId', 'method', 'sessionId', 'targetNodeId', 'targetProtoVer']);
      expect(gateMeta.targetProtoVer).toBe('1.14.0');
      expect(JSON.stringify(warn.mock.calls)).not.toContain(bodySecret);
    } finally {
      warn.mockRestore();
    }
  });
});

// ────────────────────────────────────────────────────────────────────────────
// 模块导出面
// ────────────────────────────────────────────────────────────────────────────

describe('isSessionRpcMethod（上行 res 分流判定）', () => {
  it('恰认 session.* 七方法；前缀相近或别域方法不认', async () => {
    const { isSessionRpcMethod } = await import('../src/session');
    for (const m of SESSION_METHODS) expect(isSessionRpcMethod(m), m).toBe(true);
    // 'session.open' 等四方法自 1.16.0 起是真实 session 方法（正向由 SESSION_METHODS 覆盖），
    // 负向保留前缀相近与别域方法
    for (const m of ['session', 'session.', 'session.sendx', 'session.interveneX', 'xsession.send', RPC.view.subscribe, RPC.task.answer, TASK_WIRE.report, '']) {
      expect(isSessionRpcMethod(m), m).toBe(false);
    }
  });
});

// ────────────────────────────────────────────────────────────────────────────
// SessionRouter 源码形态锁：行为等价的重构没有线上可观测面，按源码形态锁定。
// 读的是 src/session.ts，锁只看代码（先去注释——注释里提到某个调用不算数）。
// ────────────────────────────────────────────────────────────────────────────

const sessionCode: string = readFileSync(join(__dirname, '../src/session.ts'), 'utf8')
  .replace(/\/\*[\s\S]*?\*\//g, '')
  .replace(/\/\/.*$/gm, '');

describe('SessionRouter 源码形态锁', () => {
  it('挂起项结算只有一个出口：摘表（pendingById.delete）与回结算（.settle）在源码里各只出现一次——超时回调不得自己摘表 + 回结算另开出口', () => {
    expect([...sessionCode.matchAll(/pendingById\.delete\(/g)], 'pendingById.delete( 的调用点').toHaveLength(1);
    expect([...sessionCode.matchAll(/\.settle\(/g)], '.settle( 的调用点').toHaveLength(1);
  });
});
