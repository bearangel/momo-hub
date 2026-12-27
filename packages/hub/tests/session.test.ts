// hub 远端会话转发层契约锁（协议 1.15.0；spec momo-studio
// docs/specs/2026-12-27-remote-session-hub-1.15-design.md §5 / §7）——
// 真 socket 三客户端（发起方 L + 执行方 W + 旁观者 X）全真 wire 语义。夹具：L 组长建 lf 组、
// W 入组；L task.delegate 给 W；W 以 task.report 上报 running 并回填会话。锁定：
// 转发与对账（换 id + fromNodeId 置位 + 其余字段原样 + 应答逐字段透传 / 迟到·重复·伪造
// 应答静默忽略）/ 授权（委派发起方 + 会话精确匹配 + 每次复核同组；不看委派状态；退组 / 组解散
// 即收回）/ 调用方版本守卫与载荷形状校验（零转发）/ 离线与在途掉线即时结算 / 超时；
// 末尾另有一组直接驱动 SessionRouter 的结算用例（请求方断开那条没有线上可观测面）。
// 「伪造 fromNodeId 被覆盖」与「peer 组发起方放行」两条用例归后续任务（Task 3）增补。
import WebSocket from 'ws';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { openHubDatabase } from '../src/db';
import { ensureHubIdentity } from '../src/identity';
import { enrollNode } from '../src/auth';
import { createHubServer, type HubServer } from '../src/server';
import { NodeRegistry } from '../src/registry';
import {
  EVT, PROTOCOL_VERSION, RPC, SESSION_EVENTS_PAGE_MAX, SESSION_SEND_BODY_MAX, TASK_WIRE,
  encodeEnvelope, makeRequest, parseEnvelope,
  type Envelope, type RequestEnvelope, type ResponseEnvelope, type SessionEventsRes, type DelegationStatus,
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

const settle = (ms = 200): Promise<void> => new Promise((r) => setTimeout(r, ms));

// ── 夹具 ──────────────────────────────────────────────────────────────────────

/** lf 组夹具：L（组长）建组，W（执行方）与旁观者 X 凭同一邀请码入组。 */
async function setupLfGroup(pref: string): Promise<{ l: Client; w: Client; x: Client; groupId: string }> {
  const l = await connect(`${pref}-leader`);
  const w = await connect(`${pref}-worker`);
  const x = await connect(`${pref}-bystander`);
  const created = await callRpc(l, RPC.group.create, { groupName: `远端会话-${pref}` });
  const groupId = resPayload(created).groupId as string;
  const invite = await callRpc(l, RPC.group.invite, { groupId });
  const inviteCode = resPayload(invite).inviteCode as string;
  await callRpc(w, RPC.group.join, { inviteCode });
  await callRpc(x, RPC.group.join, { inviteCode });
  return { l, w, x, groupId };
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
});

// ────────────────────────────────────────────────────────────────────────────
// 守卫与载荷形状校验（§5.1 分发守卫 / §5.2 bad_request）
// ────────────────────────────────────────────────────────────────────────────

describe('守卫与载荷形状校验', () => {
  it('调用方协议 1.14.0 → 分发守卫 unsupported_method{requiredMinor:15}', async () => {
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

    for (const method of SESSION_METHODS) {
      const r = await callRpc(old, method, method === RPC.session.send
        ? { targetNodeId: w.nodeId, sessionId: 'sess-old', body: 'hi', clientMessageId: 'c1' }
        : { targetNodeId: w.nodeId, sessionId: 'sess-old', limit: 50 });
      const e = errOf(r);
      expect(e.code, method).toBe('unsupported_method');
      expect(e.method, method).toBe(method);
      expect(e.requiredMinor, method).toBe(15);
    }
    // 对照：同一 1.14 节点调基线方法照常——守卫只对新方法生效
    expectOk(await callRpc(old, RPC.task.list, { groupId }));
    await settle();
    expect(sessionReqs(w)).toHaveLength(0);
    old.ws.close(); w.ws.close();
  });

  it('形状校验：limit 0 / 501、afterSeq -1、body 超 32 KiB、缺 sessionId、clientMessageId 缺失 → bad_request，W 没收到请求', async () => {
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
      { name: '缺 sessionId', method: events, payload: { targetNodeId: w.nodeId, limit: 50 } },
      { name: 'sessionId 空串', method: events, payload: { ...base, sessionId: '', limit: 50 } },
      { name: 'sessionId 超长（129）', method: events, payload: { ...base, sessionId: 's'.repeat(129), limit: 50 } },
      { name: '缺 targetNodeId', method: events, payload: { sessionId, limit: 50 } },
      { name: 'targetNodeId 超长（65）', method: events, payload: { ...base, targetNodeId: 'n'.repeat(65), limit: 50 } },
      { name: '载荷缺省', method: events, payload: undefined },
      { name: '载荷为 null', method: events, payload: null },
      { name: '载荷为数组', method: events, payload: [sessionId] },
    ];
    for (const b of bads) {
      const r = await callRpc(l, b.method, b.payload);
      expect(errOf(r).code, `用例：${b.name}`).toBe('bad_request');
    }
    await settle();
    expect(sessionReqs(w)).toHaveLength(0);

    // 边界对照：恰好等于上限的值照常进转发路径（字节恰 32 KiB 的 body / limit 500 / afterSeq 0）
    const okSend = await callAwaitForward(l, w, send, { ...base, body: 'x'.repeat(SESSION_SEND_BODY_MAX), clientMessageId: 'c-ok' });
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
  /** 目标节点的桩连接：记录 hub 发出的信封、按「已送达」回调（sendTo → 'sent'）。 */
  function stubTarget(nodeId: string): { registry: NodeRegistry; sent: RequestEnvelope[] } {
    const sent: RequestEnvelope[] = [];
    const ws = {
      send: (raw: string, cb?: (err?: Error) => void) => { sent.push(parseEnvelope(raw) as RequestEnvelope); cb?.(undefined); },
    } as unknown as WebSocket;
    const registry = new NodeRegistry();
    registry.add({ nodeId, nodeName: 'stub-target', ws, alive: true, peerProtoVer: PROTOCOL_VERSION });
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
});

// ────────────────────────────────────────────────────────────────────────────
// 模块导出面
// ────────────────────────────────────────────────────────────────────────────

describe('isSessionRpcMethod（上行 res 分流判定）', () => {
  it('恰认 session.* 三方法；前缀相近或别域方法不认', async () => {
    const { isSessionRpcMethod } = await import('../src/session');
    for (const m of SESSION_METHODS) expect(isSessionRpcMethod(m), m).toBe(true);
    for (const m of ['session', 'session.', 'session.open', 'session.sendx', 'xsession.send', RPC.view.subscribe, RPC.task.answer, TASK_WIRE.report, '']) {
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
  it('挂起项结算只有一个出口：摘表与回结算各只出现一次，且都落在 settlePending 里——超时回调不得自己摘表 + 回结算绕过它', () => {
    expect([...sessionCode.matchAll(/pendingById\.delete\(/g)], 'pendingById.delete( 的调用点').toHaveLength(1);
    expect([...sessionCode.matchAll(/\.settle\(/g)], '.settle( 的调用点').toHaveLength(1);
    const body = /private settlePending\(p: PendingSession, outcome: RpcOutcome\): void \{([^}]*)\}/.exec(sessionCode);
    expect(body, 'settlePending 方法体应可定位').not.toBeNull();
    expect(body![1]).toContain('pendingById.delete(');
    expect(body![1]).toContain('.settle(');
  });

  it('isSessionRpcMethod 站在每条上行 res 的必经路径上：判定查模块级 Set，函数体内不做每次调用的数组分配', () => {
    const fn = /export function isSessionRpcMethod\(method: string\): boolean \{([^}]*)\}/.exec(sessionCode);
    expect(fn, 'isSessionRpcMethod 应可定位').not.toBeNull();
    expect(fn![1]).toMatch(/[A-Z_]+\.has\(method\)/);
    expect(fn![1]).not.toMatch(/Object\.(values|keys|entries)\(/);
    expect(fn![1]).not.toContain('.includes(');
    // 那个 Set 是模块级常量（加载时建一次），不是函数里现建的
    expect(sessionCode).toMatch(/^const [A-Z_]+(?::[^=\n]+)? = new Set\(/m);
  });
});
