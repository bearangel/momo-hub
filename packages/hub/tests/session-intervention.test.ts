// session.intervene / interventions / answer hub 侧行为锁（1.16.0 远端会话步 2 请求转发，
// spec momo-studio docs/specs/2026-12-30-remote-session-step2-step3-design.md §3/§4.2）——
// 真 socket 多客户端（组长 L + 执行方 W + 旁观者 X）全真 wire 语义。锁定：
// 干预三方法的本地处理（不转发、不挂起）/ 两源授权（账本源：委派会话执行节点上报；
// 归属源：直接新建会话）与方向矩阵（组长调 intervene 拒、组员调 interventions 可、
// 第三方拒、ownerNodeId 与登记不符拒）/ 幂等三态（pending 重投事件照发、answered 重投
// 带答案回、跨会话 conflict）/ answer first-wins（0 行 → stale）与事件
// session.interventionAnswered（在线 delivered:true、离线 delivered:false 行仍落账）/
// InterventionAnswer.scope 白名单透传（workspace/forever 进 answer_json 与事件、
// bogus 静默丢弃不报错）/ 所有者离线重连对账（session.interventions 列出 pending）/
// hub 重启后两张表仍在 / 终审修复波：所有者侧版本门（1.15 所有者 → node_unsupported
// 零落行零事件、离线不拦）、干预锚多行取行确定（ORDER BY created_at, anchor_id）、
// 事件投递有界等待（sendTo 永不回调 → 应答 1.5 秒内返回）、forbidden 留日志、
// 归属源执行节点退组收回所有者的 interventions。
import WebSocket from 'ws';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { randomUUID } from 'node:crypto';
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { openHubDatabase } from '../src/db';
import { ensureHubIdentity } from '../src/identity';
import { enrollNode } from '../src/auth';
import { createHubServer, type HubServer } from '../src/server';
import { SessionRouter } from '../src/session';
import type { NodeRegistry } from '../src/registry';
import { logger } from '../src/logger';
import {
  EVT, PROTOCOL_VERSION, RPC, TASK_WIRE, encodeEnvelope, makeRequest, parseEnvelope,
  type Envelope, type InterventionRequest,
} from 'momo-hub-protocol';

const dataDir = mkdtempSync(join(tmpdir(), 'momo-hub-session-iv-'));
const db = openHubDatabase(dataDir);
const identity = ensureHubIdentity(db);

let server: HubServer;
let wsUrl: string;

// ── 工具（session.test.ts 同款客户端骨架）──

function connect(name: string, protoVer: string = PROTOCOL_VERSION) {
  return new Promise<{ ws: WebSocket; nodeId: string; inbox: Envelope[]; next(match: (e: Envelope) => boolean): Promise<Envelope> }>((resolve, reject) => {
    const cred = enrollNode(db, identity.enrollmentToken, name);
    if ('error' in cred) throw new Error('enroll 失败');
    const ws = new WebSocket(wsUrl, { headers: { authorization: `Bearer ${cred.deviceToken}` } });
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

function callRpc(client: Client, method: string, payload: unknown): Promise<Envelope> {
  const env = makeRequest(method, payload);
  client.ws.send(encodeEnvelope(env));
  return client.next((e) => e.kind === 'res' && e.id === env.id);
}

function resPayload(e: Envelope): Record<string, unknown> {
  if (e.kind !== 'res') throw new Error('非 res 信封');
  return (e.payload ?? {}) as Record<string, unknown>;
}

function expectOk(e: Envelope): void {
  expect(e.kind === 'res' && e.ok, JSON.stringify(e.payload)).toBe(true);
}

function errOf(e: Envelope): { code: string; message: string } {
  if (e.kind !== 'res' || e.ok) throw new Error('预期错误响应');
  return e.payload as { code: string; message: string };
}

/** 目标节点发 task.report（res 信封 id=taskId——wire 约定，delegateAndRun 用）。 */
function report(client: Client, taskId: string, payload: Record<string, unknown>): void {
  client.ws.send(encodeEnvelope({ v: 1, kind: 'res', id: taskId, method: TASK_WIRE.report, ok: true, payload }));
}

const settle = (ms = 200): Promise<void> => new Promise((r) => setTimeout(r, ms));

/** 观察第 n 条匹配事件（next / inbox.find 恒取第一条——「重投又发了一条」的观察必须按序数取，
 *  否则读到的是首投那条、用例空转；inbox 只增不减，按序数取稳定。轮询等齐条数，2 秒超时）。 */
async function eventAt(client: Client, method: string, nth: number): Promise<Envelope> {
  const deadline = Date.now() + 2000;
  for (;;) {
    const hits = client.inbox.filter((e) => e.kind === 'evt' && e.method === method);
    if (hits.length >= nth) return hits[nth - 1]!;
    if (Date.now() > deadline) throw new Error(`等第 ${nth} 条 ${method} 事件超时（实到 ${hits.length} 条）`);
    await settle(20);
  }
}

// ── 夹具 ──

/** lf 组夹具（session.test.ts setupLfGroup 同款）：L（组长）建组，W 与旁观者 X 凭同一邀请码入组。
 *  leaderProtoVer：L 的 hello 协议版本（默认 1.16.0；所有者侧版本门用例传 1.15.0 造旧所有者）。 */
async function setupLfGroup(pref: string, leaderProtoVer: string = PROTOCOL_VERSION): Promise<{ l: Client; w: Client; x: Client; groupId: string }> {
  const l = await connect(`${pref}-leader`, leaderProtoVer);
  const w = await connect(`${pref}-worker`);
  const x = await connect(`${pref}-bystander`);
  const created = await callRpc(l, RPC.group.create, { groupName: `请求转发-${pref}` });
  const groupId = resPayload(created).groupId as string;
  const invite = await callRpc(l, RPC.group.invite, { groupId });
  const inviteCode = resPayload(invite).inviteCode as string;
  await callRpc(w, RPC.group.join, { inviteCode });
  await callRpc(x, RPC.group.join, { inviteCode });
  return { l, w, x, groupId };
}

/** L 委派给 W，W 上报 running 并回填会话（session.test.ts delegateAndRun 同款）——账本源授权的会话。 */
async function delegateAndRun(l: Client, w: Client, groupId: string, pref: string): Promise<{ taskId: string; sessionId: string }> {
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

/** 已消费的 open 转发 req id：同一目标连接可能收到多次转发（同一用例 open 两个会话），
 *  inbox 只增不减——每个信封只交付一次（session.test.ts awaitForwarded 同款）。 */
const consumedOpenIds = new WeakMap<Client, Set<string>>();

/** 直接新建远端会话（真 session.open 全链）：L 发起 → W 应答 → 归属行落库。 */
async function openDirectSession(l: Client, w: Client, groupId: string, pref: string): Promise<string> {
  let consumed = consumedOpenIds.get(w);
  if (consumed === undefined) {
    consumed = new Set<string>();
    consumedOpenIds.set(w, consumed);
  }
  const env = makeRequest(RPC.session.open, { groupId, targetNodeId: w.nodeId, workspaceName: `ws-${pref}`, target: { agentSlug: 'dev' } });
  l.ws.send(encodeEnvelope(env));
  const res = l.next((e) => e.kind === 'res' && e.id === env.id);
  const fwd = await w.next((e) => e.kind === 'req' && e.method === RPC.session.open && !consumed.has(e.id));
  if (fwd.kind !== 'req') throw new Error('非 req 信封'); // 先收窄再取 id（Envelope 联合上没有 id）
  consumed.add(fwd.id);
  w.ws.send(encodeEnvelope({ v: 1, kind: 'res', id: fwd.id, method: RPC.session.open, ok: true, payload: { session: { sessionId: `sess-${pref}`, title: '新会话', agents: [] } } }));
  expectOk(await res);
  return `sess-${pref}`;
}

/** 归属行直插（不走 open 全链的用例用；同一张真表、同一形状）。 */
function seedOwnerRow(sessionId: string, groupId: string, ownerNodeId: string, targetNodeId: string): void {
  db.prepare(`INSERT INTO session_owners (session_id, group_id, workspace_name, owner_node_id, target_node_id, created_at)
    VALUES (?, ?, 'ws-seed', ?, ?, ?)`).run(sessionId, groupId, ownerNodeId, targetNodeId, Date.now());
}

/** 干预请求构造（runNo 恒 1——会话没有 run，hub 只透传不消费；id 用 uuid 保唯一）。 */
function mkIntervention(over: Partial<InterventionRequest> = {}): InterventionRequest {
  return {
    interventionId: over.interventionId ?? randomUUID(),
    runNo: 1,
    kind: 'tool_gate',
    title: '写入授权',
    prompt: 'agent 想写 ~/.zshrc',
    ...over,
  };
}

function ivRow(id: string): { status: string; answer_json: string | null; answered_by: string | null; answered_at: number | null } | undefined {
  return db.prepare('SELECT status, answer_json, answered_by, answered_at FROM session_interventions WHERE id = ?').get(id) as
    | { status: string; answer_json: string | null; answered_by: string | null; answered_at: number | null }
    | undefined;
}

beforeAll(async () => {
  server = createHubServer({ db, identity, dataDir });
  const baseUrl = await server.listen(0, '127.0.0.1');
  wsUrl = baseUrl.replace(/^http/, 'ws') + '/ws';
});
afterAll(async () => {
  await server.close();
  db.close();
  rmSync(dataDir, { recursive: true, force: true });
});

// ────────────────────────────────────────────────────────────────────────────
// 上报与事件（归属源：直接新建会话）
// ────────────────────────────────────────────────────────────────────────────

describe('session.intervene 上报与事件', () => {
  it('组员上报 → session_interventions 落 pending（payload_json 含 runNo/title/prompt）；组长在线收到 session.intervention { sessionId, intervention }，应答 { accepted:true, delivered:true }', async () => {
    const { l, w, x, groupId } = await setupLfGroup('iv-fwd');
    const sessionId = await openDirectSession(l, w, groupId, 'iv-fwd');
    const intervention = mkIntervention();

    const r = await callRpc(w, RPC.session.intervene, { groupId, ownerNodeId: l.nodeId, sessionId, intervention });
    expect(resPayload(r)).toEqual({ accepted: true, delivered: true });

    // 事件定向给所有者（组长），载荷 { sessionId, intervention }
    const evt = await l.next((e) => e.kind === 'evt' && e.method === EVT.sessionIntervention);
    expect(evt.payload).toEqual({ sessionId, intervention });
    // 定向：旁观者与执行节点自己都不收
    await settle();
    expect(x.inbox.filter((e) => e.kind === 'evt' && e.method === EVT.sessionIntervention)).toHaveLength(0);
    expect(w.inbox.filter((e) => e.kind === 'evt' && e.method === EVT.sessionIntervention)).toHaveLength(0);

    // 行：pending、payload_json 内容序列化（runNo 无专属列——会话键恒 1，投影时还原）
    const row = ivRow(intervention.interventionId);
    expect(row).toMatchObject({ status: 'pending', answer_json: null, answered_by: null, answered_at: null });
    const content = JSON.parse((db.prepare('SELECT payload_json AS p FROM session_interventions WHERE id = ?').get(intervention.interventionId) as { p: string }).p);
    expect(content).toEqual({ runNo: 1, title: intervention.title, prompt: intervention.prompt });
    l.ws.close(); w.ws.close(); x.ws.close();
  });

  it('组长离线 → 应答 { accepted:true, delivered:false }、行仍 pending；组长重连后 session.interventions 列出它（重连对账）', async () => {
    const { l, w, x, groupId } = await setupLfGroup('iv-offline');
    const sessionId = await openDirectSession(l, w, groupId, 'iv-offline');
    l.ws.close();
    await w.next((e) => e.kind === 'evt' && e.method === EVT.nodeOffline && (e.payload as { nodeId: string }).nodeId === l.nodeId);

    const intervention = mkIntervention();
    const r = await callRpc(w, RPC.session.intervene, { groupId, ownerNodeId: l.nodeId, sessionId, intervention });
    expect(resPayload(r)).toEqual({ accepted: true, delivered: false });
    expect(ivRow(intervention.interventionId)?.status).toBe('pending');

    // 重连（同名 → 同 nodeId）后对账：pending 行按 created_at 升序、投影还原 InterventionRequest 全字段
    const l2 = await connect('iv-offline-leader');
    expect(l2.nodeId).toBe(l.nodeId);
    const list = resPayload(await callRpc(l2, RPC.session.interventions, { groupId, sessionId })) as { interventions: Array<Record<string, unknown>> };
    expect(list.interventions).toHaveLength(1);
    expect(list.interventions[0]).toMatchObject({
      interventionId: intervention.interventionId,
      runNo: 1,
      kind: 'tool_gate',
      title: intervention.title,
      prompt: intervention.prompt,
      status: 'pending',
    });
    expect(list.interventions[0]).not.toHaveProperty('answer');
    l2.ws.close(); w.ws.close(); x.ws.close();
  });

  it('同 id 重投（仍 pending）→ accepted:true 且事件再次送达（行仍单条）；答过之后重投 → { accepted:false, disposition:"answered", answer }；同 id 另一会话 → conflict', async () => {
    const { l, w, groupId } = await setupLfGroup('iv-idem');
    const sessionId = await openDirectSession(l, w, groupId, 'iv-idem');
    const intervention = mkIntervention();

    // 首投 + 幂等重投：事件两次、行一条
    expectOk(await callRpc(w, RPC.session.intervene, { groupId, ownerNodeId: l.nodeId, sessionId, intervention }));
    await l.next((e) => e.kind === 'evt' && e.method === EVT.sessionIntervention);
    const again = resPayload(await callRpc(w, RPC.session.intervene, { groupId, ownerNodeId: l.nodeId, sessionId, intervention }));
    expect(again).toEqual({ accepted: true, delivered: true });
    const evt2 = await eventAt(l, EVT.sessionIntervention, 2); // 第二条事件（find 会把首投那条再读一遍）
    expect((evt2.payload as { intervention: { interventionId: string } }).intervention.interventionId).toBe(intervention.interventionId);
    const count = (db.prepare('SELECT COUNT(*) AS n FROM session_interventions WHERE id = ?').get(intervention.interventionId) as { n: number }).n;
    expect(count).toBe(1);

    // 组长代答后重投 → accepted:false + disposition/answer/answeredBy（不走错误码）
    expect(resPayload(await callRpc(l, RPC.session.answer, {
      groupId, targetNodeId: w.nodeId, sessionId, interventionId: intervention.interventionId,
      answer: { decision: 'deny' },
    })).disposition).toBe('answered');
    await w.next((e) => e.kind === 'evt' && e.method === EVT.sessionInterventionAnswered);
    const re = resPayload(await callRpc(w, RPC.session.intervene, { groupId, ownerNodeId: l.nodeId, sessionId, intervention }));
    expect(re).toEqual({ accepted: false, delivered: false, disposition: 'answered', answer: { decision: 'deny' }, answeredBy: l.nodeId });

    // 同 id 另一会话 → conflict（跨会话复用；归属行直插第二会话，W 同为其执行节点）
    seedOwnerRow('sess-iv-idem-b', groupId, l.nodeId, w.nodeId);
    const conflict = errOf(await callRpc(w, RPC.session.intervene, { groupId, ownerNodeId: l.nodeId, sessionId: 'sess-iv-idem-b', intervention }));
    expect(conflict.code).toBe('conflict');
    l.ws.close(); w.ws.close();
  });

  it('幂等重投发的是库里的行：重投载荷换了措辞，所有者收到的仍是首投内容（与 session.interventions 投影一致）', async () => {
    const { l, w, groupId } = await setupLfGroup('iv-resend');
    const sessionId = await openDirectSession(l, w, groupId, 'iv-resend');
    const intervention = mkIntervention(); // title「写入授权」/ prompt 原文
    expectOk(await callRpc(w, RPC.session.intervene, { groupId, ownerNodeId: l.nodeId, sessionId, intervention }));
    await l.next((e) => e.kind === 'evt' && e.method === EVT.sessionIntervention);

    // 重投：同 id、合法形状，title / prompt 换成别的说法——事件载荷必须是库里那一行
    const again = resPayload(await callRpc(w, RPC.session.intervene, {
      groupId, ownerNodeId: l.nodeId, sessionId,
      intervention: { ...intervention, title: '换了个说法', prompt: '重投时的措辞' },
    }));
    expect(again).toEqual({ accepted: true, delivered: true });
    const evt = await eventAt(l, EVT.sessionIntervention, 2); // 第二条事件——next/inbox.find 恒返回首投那条，按序数取才观察得到重投
    expect(evt.payload).toEqual({ sessionId, intervention }); // 首投内容，不是重投载荷
    const list = resPayload(await callRpc(l, RPC.session.interventions, { groupId, sessionId })) as { interventions: Array<Record<string, unknown>> };
    expect(list.interventions).toHaveLength(1);
    expect(list.interventions[0]!.title).toBe(intervention.title);
    expect(list.interventions[0]!.prompt).toBe(intervention.prompt);
    l.ws.close(); w.ws.close();
  });

  it('非 answered 的终态行重投 → intervention_stale（与任务干预路径同名；行不动、事件不发）', async () => {
    const { l, w, groupId } = await setupLfGroup('iv-stale');
    const sessionId = await openDirectSession(l, w, groupId, 'iv-stale');
    const intervention = mkIntervention();
    expectOk(await callRpc(w, RPC.session.intervene, { groupId, ownerNodeId: l.nodeId, sessionId, intervention }));
    await l.next((e) => e.kind === 'evt' && e.method === EVT.sessionIntervention);
    db.prepare("UPDATE session_interventions SET status = 'cancelled', updated_at = ? WHERE id = ?").run(Date.now(), intervention.interventionId);

    const r = await callRpc(w, RPC.session.intervene, { groupId, ownerNodeId: l.nodeId, sessionId, intervention });
    const e = errOf(r);
    expect(e.code).toBe('intervention_stale');
    expect(e.message).toContain('cancelled');
    await settle();
    expect(l.inbox.filter((evt) => evt.kind === 'evt' && evt.method === EVT.sessionIntervention)).toHaveLength(1); // 无新事件
    expect(ivRow(intervention.interventionId)?.status).toBe('cancelled'); // 行不动
    l.ws.close(); w.ws.close();
  });
});

// ────────────────────────────────────────────────────────────────────────────
// 所有者侧版本门 + forbidden 日志（终审修复波 I1 / M5）
// ────────────────────────────────────────────────────────────────────────────

describe('session.intervene 所有者侧版本门（混合版本窗口）', () => {
  it('所有者以 1.15.0 在线 → node_unsupported（message 带对端版本与所需版本 1.16）、零落行零事件——1.15 所有者读不懂 session.intervention，照常落行会把请求静默吞掉；正向对照：所有者 1.16.0 的组照常受理', async () => {
    // 归属行直插：1.15 的所有者自己发不了 session.open（调用方门槛 unsupported_method），
    // 混合版本窗口里的真实形态就是「1.16 执行节点 + 1.15 所有者 + 既有会话」
    const { l, w, x, groupId } = await setupLfGroup('iv-oldowner', '1.15.0');
    seedOwnerRow('sess-iv-oldowner', groupId, l.nodeId, w.nodeId);
    const intervention = mkIntervention();

    const e = errOf(await callRpc(w, RPC.session.intervene, { groupId, ownerNodeId: l.nodeId, sessionId: 'sess-iv-oldowner', intervention }));
    expect(e.code).toBe('node_unsupported');
    expect(e.message).toContain('1.15.0');
    expect(e.message).toContain('1.16');
    // 零落行、零事件：请求没有进入任何落账路径
    expect(ivRow(intervention.interventionId)).toBeUndefined();
    await settle();
    expect(l.inbox.filter((ev) => ev.kind === 'evt' && ev.method === EVT.sessionIntervention)).toHaveLength(0);

    // 正向对照：所有者 1.16.0 的新组照常受理（拒绝只来自版本门，不是链路问题）
    const ok = await setupLfGroup('iv-newowner');
    const sessionIdOk = await openDirectSession(ok.l, ok.w, ok.groupId, 'iv-newowner');
    const r = resPayload(await callRpc(ok.w, RPC.session.intervene, { groupId: ok.groupId, ownerNodeId: ok.l.nodeId, sessionId: sessionIdOk, intervention: mkIntervention() }));
    expect(r).toEqual({ accepted: true, delivered: true });
    await ok.l.next((ev) => ev.kind === 'evt' && ev.method === EVT.sessionIntervention);
    l.ws.close(); w.ws.close(); x.ws.close();
    ok.l.ws.close(); ok.w.ws.close(); ok.x.ws.close();
  });

  it('所有者离线不拦版本门：所有者断开后上报照常落 pending 行（等重连对账——离线语义优先，与 task 干预的离线容忍一致）', async () => {
    const { l, w, x, groupId } = await setupLfGroup('iv-oldowner-off', '1.15.0');
    seedOwnerRow('sess-iv-oldowner-off', groupId, l.nodeId, w.nodeId);
    l.ws.close();
    await w.next((e) => e.kind === 'evt' && e.method === EVT.nodeOffline && (e.payload as { nodeId: string }).nodeId === l.nodeId);
    const intervention = mkIntervention();
    const r = resPayload(await callRpc(w, RPC.session.intervene, { groupId, ownerNodeId: l.nodeId, sessionId: 'sess-iv-oldowner-off', intervention }));
    expect(r).toEqual({ accepted: true, delivered: false });
    expect(ivRow(intervention.interventionId)?.status).toBe('pending');
    w.ws.close(); x.ws.close();
  });
});

describe('干预三方法 forbidden 留日志（M5）', () => {
  it('三个方法的拒绝各一条 warn，字段恰为 method / callerNodeId / sessionId，消息与 meta 都不带载荷（与 send/stop/events 的拒绝日志同口径）', async () => {
    const warn = vi.spyOn(logger, 'warn').mockImplementation(() => {});
    try {
      const { l, w, x, groupId } = await setupLfGroup('iv-log');
      const sessionId = await openDirectSession(l, w, groupId, 'iv-log');
      const intervention = mkIntervention();
      // 旁观者 x 对三个方法各调一次 → 各自的 forbidden warn
      await callRpc(x, RPC.session.intervene, { groupId, ownerNodeId: l.nodeId, sessionId, intervention });
      await callRpc(x, RPC.session.interventions, { groupId, sessionId });
      await callRpc(x, RPC.session.answer, { groupId, targetNodeId: w.nodeId, sessionId, interventionId: intervention.interventionId, answer: { decision: 'approve' } });
      await settle();

      const denied = warn.mock.calls.filter(([msg]) => typeof msg === 'string' && msg.startsWith('会话干预'));
      expect(denied.map(([msg]) => msg)).toEqual([
        '会话干预被拒：调用方不是该远端会话的执行节点，或 ownerNodeId 与登记的所有者不符',
        '会话干预清单被拒：调用方不是该远端会话的发起方或执行节点，或任一方已退组',
        '会话干预代答被拒：调用方不是该远端会话的登记所有者，或任一方已退组',
      ]);
      for (const [msg, meta] of denied) {
        expect(Object.keys(meta as Record<string, unknown>).sort(), String(msg)).toEqual(['callerNodeId', 'method', 'sessionId']);
        expect(JSON.stringify([msg, meta]), '载荷不出现在日志参数里').not.toContain(intervention.interventionId);
        expect(JSON.stringify([msg, meta])).not.toContain(intervention.title);
      }
      l.ws.close(); w.ws.close(); x.ws.close();
    } finally {
      warn.mockRestore();
    }
  });
});

// ────────────────────────────────────────────────────────────────────────────
// 代答（first-wins + 事件 + scope 白名单）
// ────────────────────────────────────────────────────────────────────────────

describe('session.answer 代答', () => {
  it('组长代答 → 行 answered（answer_json/answered_by/answered_at 落列）、first-wins 第二次 stale；组员收到 session.interventionAnswered { sessionId, interventionId, answer, answeredBy }，应答 { disposition:"answered", delivered:true }', async () => {
    const { l, w, groupId } = await setupLfGroup('ans-fwd');
    const sessionId = await openDirectSession(l, w, groupId, 'ans-fwd');
    const intervention = mkIntervention();
    expectOk(await callRpc(w, RPC.session.intervene, { groupId, ownerNodeId: l.nodeId, sessionId, intervention }));
    await l.next((e) => e.kind === 'evt' && e.method === EVT.sessionIntervention);

    const r = resPayload(await callRpc(l, RPC.session.answer, {
      groupId, targetNodeId: w.nodeId, sessionId, interventionId: intervention.interventionId,
      answer: { decision: 'approve' },
    }));
    expect(r).toEqual({ disposition: 'answered', delivered: true });
    const evt = await w.next((e) => e.kind === 'evt' && e.method === EVT.sessionInterventionAnswered);
    expect(evt.payload).toEqual({ sessionId, interventionId: intervention.interventionId, answer: { decision: 'approve' }, answeredBy: l.nodeId });

    expect(ivRow(intervention.interventionId)).toMatchObject({
      status: 'answered', answer_json: JSON.stringify({ decision: 'approve' }), answered_by: l.nodeId,
    });
    expect(ivRow(intervention.interventionId)?.answered_at).toBeTypeOf('number');

    // first-wins：第二次代答 stale（0 行更新）、不重发事件
    const eventsBefore = w.inbox.filter((e) => e.kind === 'evt' && e.method === EVT.sessionInterventionAnswered).length;
    const stale = resPayload(await callRpc(l, RPC.session.answer, {
      groupId, targetNodeId: w.nodeId, sessionId, interventionId: intervention.interventionId,
      answer: { decision: 'deny' },
    }));
    expect(stale).toEqual({ disposition: 'stale', delivered: false });
    await settle();
    expect(w.inbox.filter((e) => e.kind === 'evt' && e.method === EVT.sessionInterventionAnswered)).toHaveLength(eventsBefore);
    // 库层 first-wins：先答者保留（deny 没有覆盖 approve）
    expect(JSON.parse(ivRow(intervention.interventionId)!.answer_json!)).toEqual({ decision: 'approve' });
    l.ws.close(); w.ws.close();
  });

  it('组员离线 → { disposition:"answered", delivered:false }、行已落账（重连经 session.intervene 幂等路径取答案）', async () => {
    const { l, w, groupId } = await setupLfGroup('ans-off');
    const sessionId = await openDirectSession(l, w, groupId, 'ans-off');
    const intervention = mkIntervention();
    expectOk(await callRpc(w, RPC.session.intervene, { groupId, ownerNodeId: l.nodeId, sessionId, intervention }));
    await l.next((e) => e.kind === 'evt' && e.method === EVT.sessionIntervention);
    w.ws.close();
    await l.next((e) => e.kind === 'evt' && e.method === EVT.nodeOffline && (e.payload as { nodeId: string }).nodeId === w.nodeId);

    const r = resPayload(await callRpc(l, RPC.session.answer, {
      groupId, targetNodeId: w.nodeId, sessionId, interventionId: intervention.interventionId,
      answer: { decision: 'approve' },
    }));
    expect(r).toEqual({ disposition: 'answered', delivered: false });
    expect(ivRow(intervention.interventionId)?.status).toBe('answered');
    l.ws.close();
  });

  it('重连取答案带答复者（D5，双节点真机验收）：执行节点对已答行重投 session.intervene → 应答带 answer + answeredBy，answeredBy 与实时事件 session.interventionAnswered 的是同一个答复者——否则子节点只能把补答记成 remote:hub', async () => {
    const { l, w, groupId } = await setupLfGroup('ans-d5');
    const sessionId = await openDirectSession(l, w, groupId, 'ans-d5');
    const intervention = mkIntervention();
    expectOk(await callRpc(w, RPC.session.intervene, { groupId, ownerNodeId: l.nodeId, sessionId, intervention }));
    await l.next((e) => e.kind === 'evt' && e.method === EVT.sessionIntervention);

    // 实时路径：代答事件带 answeredBy
    const ans = resPayload(await callRpc(l, RPC.session.answer, {
      groupId, targetNodeId: w.nodeId, sessionId, interventionId: intervention.interventionId,
      answer: { decision: 'approve' },
    }));
    expect(ans).toEqual({ disposition: 'answered', delivered: true });
    const evt = await w.next((e) => e.kind === 'evt' && e.method === EVT.sessionInterventionAnswered);
    const eventAnsweredBy = (evt.payload as { answeredBy: string }).answeredBy;
    expect(eventAnsweredBy).toBe(l.nodeId);

    // 补答路径：执行节点重连后对已答行重投 → 答案与**同一个**答复者一并带回
    const re = resPayload(await callRpc(w, RPC.session.intervene, { groupId, ownerNodeId: l.nodeId, sessionId, intervention }));
    expect(re).toEqual({ accepted: false, delivered: false, disposition: 'answered', answer: { decision: 'approve' }, answeredBy: eventAnsweredBy });
    l.ws.close(); w.ws.close();
  });

  it('answer 跨会话指认 → stale（UPDATE 带 session_id 条件：同 id 挂在另一会话时本会话的代答改写不到它）', async () => {
    const { l, w, groupId } = await setupLfGroup('ans-cross');
    await openDirectSession(l, w, groupId, 'ans-cross-a');
    const sessionB = await openDirectSession(l, w, groupId, 'ans-cross-b');
    // 待决干预挂在会话 B
    const intervention = mkIntervention();
    expectOk(await callRpc(w, RPC.session.intervene, { groupId, ownerNodeId: l.nodeId, sessionId: sessionB, intervention }));
    await l.next((e) => e.kind === 'evt' && e.method === EVT.sessionIntervention
      && (e.payload as { sessionId: string }).sessionId === sessionB);

    // 对会话 A 指认同一 interventionId → stale（0 行更新），B 的行不动、事件不发
    const stale = resPayload(await callRpc(l, RPC.session.answer, {
      groupId, targetNodeId: w.nodeId, sessionId: 'sess-ans-cross-a', interventionId: intervention.interventionId,
      answer: { decision: 'deny' },
    }));
    expect(stale).toEqual({ disposition: 'stale', delivered: false });
    await settle();
    expect(w.inbox.filter((e) => e.kind === 'evt' && e.method === EVT.sessionInterventionAnswered)).toHaveLength(0);
    expect(ivRow(intervention.interventionId)?.status).toBe('pending');

    // 对照：对会话 B 正确指认 → answered + 事件
    const ok = resPayload(await callRpc(l, RPC.session.answer, {
      groupId, targetNodeId: w.nodeId, sessionId: sessionB, interventionId: intervention.interventionId,
      answer: { decision: 'approve' },
    }));
    expect(ok).toEqual({ disposition: 'answered', delivered: true });
    const evt = await w.next((e) => e.kind === 'evt' && e.method === EVT.sessionInterventionAnswered);
    expect((evt.payload as { sessionId: string }).sessionId).toBe(sessionB);
    l.ws.close(); w.ws.close();
  });

  it('scope 白名单：workspace / forever 原样进 answer_json 与事件；bogus 静默丢弃（answer_json 无 scope 键、不报错）', async () => {
    const { l, w, groupId } = await setupLfGroup('ans-scope');
    const sessionId = await openDirectSession(l, w, groupId, 'ans-scope');
    const ids = [randomUUID(), randomUUID(), randomUUID()];
    for (const id of ids) {
      expectOk(await callRpc(w, RPC.session.intervene, { groupId, ownerNodeId: l.nodeId, sessionId, intervention: mkIntervention({ interventionId: id }) }));
      await l.next((e) => e.kind === 'evt' && e.method === EVT.sessionIntervention);
    }

    // workspace：原样落 answer_json 与事件
    const r1 = resPayload(await callRpc(l, RPC.session.answer, {
      groupId, targetNodeId: w.nodeId, sessionId, interventionId: ids[0]!,
      answer: { decision: 'approve', scope: 'workspace' },
    }));
    expect(r1.disposition).toBe('answered');
    const e1 = await w.next((e) => e.kind === 'evt' && e.method === EVT.sessionInterventionAnswered
      && (e.payload as { interventionId: string }).interventionId === ids[0]);
    expect((e1.payload as { answer: Record<string, unknown> }).answer).toEqual({ decision: 'approve', scope: 'workspace' });
    expect(JSON.parse(ivRow(ids[0]!)!.answer_json!)).toEqual({ decision: 'approve', scope: 'workspace' });

    // forever：同
    await callRpc(l, RPC.session.answer, { groupId, targetNodeId: w.nodeId, sessionId, interventionId: ids[1]!, answer: { decision: 'deny', scope: 'forever' } });
    const e2 = await w.next((e) => e.kind === 'evt' && e.method === EVT.sessionInterventionAnswered
      && (e.payload as { interventionId: string }).interventionId === ids[1]);
    expect((e2.payload as { answer: Record<string, unknown> }).answer).toEqual({ decision: 'deny', scope: 'forever' });
    expect(JSON.parse(ivRow(ids[1]!)!.answer_json!)).toEqual({ decision: 'deny', scope: 'forever' });

    // bogus：字段丢弃、其余保留、不报错（disposition 仍 answered）
    const r3 = resPayload(await callRpc(l, RPC.session.answer, {
      groupId, targetNodeId: w.nodeId, sessionId, interventionId: ids[2]!,
      answer: { decision: 'approve', scope: 'bogus' },
    }));
    expect(r3.disposition).toBe('answered');
    const e3 = await w.next((e) => e.kind === 'evt' && e.method === EVT.sessionInterventionAnswered
      && (e.payload as { interventionId: string }).interventionId === ids[2]);
    expect((e3.payload as { answer: Record<string, unknown> }).answer).toEqual({ decision: 'approve' }); // 无 scope 键
    expect(JSON.parse(ivRow(ids[2]!)!.answer_json!)).toEqual({ decision: 'approve' });
    l.ws.close(); w.ws.close();
  });
});

// ────────────────────────────────────────────────────────────────────────────
// 授权方向矩阵（两源共用；归属源 + 账本源）
// ────────────────────────────────────────────────────────────────────────────

describe('干预三方法授权方向', () => {
  it('组长调 intervene → forbidden（方向相反：只认执行节点）；组员调 interventions 可以；第三方 → forbidden；ownerNodeId 与归属行不符 → forbidden（同码同文）', async () => {
    const { l, w, x, groupId } = await setupLfGroup('iv-auth');
    const sessionId = await openDirectSession(l, w, groupId, 'iv-auth');
    const intervention = mkIntervention();

    // 组长（所有者）调 intervene → forbidden
    const byOwner = errOf(await callRpc(l, RPC.session.intervene, { groupId, ownerNodeId: l.nodeId, sessionId, intervention }));
    expect(byOwner.code).toBe('forbidden');
    // 第三方调三个方法 → forbidden
    const byX1 = errOf(await callRpc(x, RPC.session.intervene, { groupId, ownerNodeId: l.nodeId, sessionId, intervention }));
    const byX2 = errOf(await callRpc(x, RPC.session.interventions, { groupId, sessionId }));
    const byX3 = errOf(await callRpc(x, RPC.session.answer, { groupId, targetNodeId: w.nodeId, sessionId, interventionId: intervention.interventionId, answer: { decision: 'approve' } }));
    expect(byX1.code).toBe('forbidden');
    expect(byX2.code).toBe('forbidden');
    expect(byX3.code).toBe('forbidden');
    // ownerNodeId 与归属行不符（指到第三方）→ forbidden
    const wrongOwner = errOf(await callRpc(w, RPC.session.intervene, { groupId, ownerNodeId: x.nodeId, sessionId, intervention }));
    expect(wrongOwner.code).toBe('forbidden');
    // 同码同文——不泄露「不是执行节点 / owner 指错 / 不是你」的差异
    expect(wrongOwner.message).toBe(byOwner.message);
    expect(byX1.message).toBe(byOwner.message);
    // 账本里没有的会话（发起方自己调也拒，同码同文）
    const ghost = errOf(await callRpc(l, RPC.session.interventions, { groupId, sessionId: 'sess-ghost' }));
    expect(ghost.code).toBe('forbidden');
    expect(ghost.message).toBe(byX2.message);

    // 组员（执行节点）调 interventions 可以——列当前 pending（行为对照：上方拒绝不是链路问题）
    expectOk(await callRpc(w, RPC.session.intervene, { groupId, ownerNodeId: l.nodeId, sessionId, intervention }));
    await l.next((e) => e.kind === 'evt' && e.method === EVT.sessionIntervention);
    const list = resPayload(await callRpc(w, RPC.session.interventions, { groupId, sessionId })) as { interventions: Array<Record<string, unknown>> };
    expect(list.interventions.map((r) => r.interventionId)).toEqual([intervention.interventionId]);
    l.ws.close(); w.ws.close(); x.ws.close();
  });

  it('answer 只认所有者：执行节点代答 → forbidden；ghost 组 not_found 不出现在干预面（会话不存在同码 forbidden）', async () => {
    const { l, w, groupId } = await setupLfGroup('ans-auth');
    const sessionId = await openDirectSession(l, w, groupId, 'ans-auth');
    const intervention = mkIntervention();
    expectOk(await callRpc(w, RPC.session.intervene, { groupId, ownerNodeId: l.nodeId, sessionId, intervention }));
    await l.next((e) => e.kind === 'evt' && e.method === EVT.sessionIntervention);
    const byExec = errOf(await callRpc(w, RPC.session.answer, {
      groupId, targetNodeId: l.nodeId, sessionId, interventionId: intervention.interventionId, answer: { decision: 'approve' },
    }));
    expect(byExec.code).toBe('forbidden');
    l.ws.close(); w.ws.close();
  });

  it('委派会话（账本源）：组员 session.intervene { ownerNodeId: 组长 } 过授权、事件照发——任务结束后接着聊的委派会话同享请求转发', async () => {
    const { l, w, x, groupId } = await setupLfGroup('iv-ledger');
    const { sessionId } = await delegateAndRun(l, w, groupId, 'iv-ledger');
    const intervention = mkIntervention();
    const r = resPayload(await callRpc(w, RPC.session.intervene, { groupId, ownerNodeId: l.nodeId, sessionId, intervention }));
    expect(r).toEqual({ accepted: true, delivered: true });
    const evt = await l.next((e) => e.kind === 'evt' && e.method === EVT.sessionIntervention);
    expect(evt.payload).toEqual({ sessionId, intervention });
    expect(ivRow(intervention.interventionId)?.status).toBe('pending');
    // 组长代答（账本源的同方向）照常
    const ans = resPayload(await callRpc(l, RPC.session.answer, {
      groupId, targetNodeId: w.nodeId, sessionId, interventionId: intervention.interventionId, answer: { decision: 'approve' },
    }));
    expect(ans).toEqual({ disposition: 'answered', delivered: true });
    await w.next((e) => e.kind === 'evt' && e.method === EVT.sessionInterventionAnswered);
    // 委派发起方（账本 by_node_id）拉取 interventions 照常；第三方仍拒
    const list = resPayload(await callRpc(l, RPC.session.interventions, { groupId, sessionId })) as { interventions: Array<Record<string, unknown>> };
    expect(list.interventions).toHaveLength(0); // 已 answered——只列 pending
    l.ws.close(); w.ws.close(); x.ws.close();
  });

  it('干预锚退组收回：组长（所有者）退组后 session.interventions / session.answer → forbidden；执行节点退组后 session.intervene → forbidden（锚的四个 group_members EXISTS 是决定分支——归属行留作历史 ≠ 授权留作历史）', async () => {
    // ① 所有者 L 退组（transfer 后 leave）：退组前 interventions / answer 正向对照
    const a = await setupLfGroup('ancleave-l');
    const sessionIdA = await openDirectSession(a.l, a.w, a.groupId, 'ancleave-l');
    const ivA = mkIntervention();
    expectOk(await callRpc(a.w, RPC.session.intervene, { groupId: a.groupId, ownerNodeId: a.l.nodeId, sessionId: sessionIdA, intervention: ivA }));
    await a.l.next((e) => e.kind === 'evt' && e.method === EVT.sessionIntervention);
    const listOk = resPayload(await callRpc(a.l, RPC.session.interventions, { groupId: a.groupId, sessionId: sessionIdA })) as { interventions: unknown[] };
    expect(listOk.interventions).toHaveLength(1);
    expect(resPayload(await callRpc(a.l, RPC.session.answer, {
      groupId: a.groupId, targetNodeId: a.w.nodeId, sessionId: sessionIdA, interventionId: ivA.interventionId, answer: { decision: 'approve' },
    })).disposition).toBe('answered');
    await a.w.next((e) => e.kind === 'evt' && e.method === EVT.sessionInterventionAnswered);
    expectOk(await callRpc(a.l, RPC.group.transfer, { groupId: a.groupId, toNodeId: a.w.nodeId }));
    expectOk(await callRpc(a.l, RPC.group.leave, { groupId: a.groupId }));
    expect(errOf(await callRpc(a.l, RPC.session.interventions, { groupId: a.groupId, sessionId: sessionIdA })).code).toBe('forbidden');
    expect(errOf(await callRpc(a.l, RPC.session.answer, {
      groupId: a.groupId, targetNodeId: a.w.nodeId, sessionId: sessionIdA, interventionId: ivA.interventionId, answer: { decision: 'approve' },
    })).code).toBe('forbidden');

    // ② 执行节点 W 退组（非组长直接退）：退组前 intervene 正向对照
    const b = await setupLfGroup('ancleave-w');
    const sessionIdB = await openDirectSession(b.l, b.w, b.groupId, 'ancleave-w');
    const ivB = mkIntervention();
    expectOk(await callRpc(b.w, RPC.session.intervene, { groupId: b.groupId, ownerNodeId: b.l.nodeId, sessionId: sessionIdB, intervention: ivB }));
    await b.l.next((e) => e.kind === 'evt' && e.method === EVT.sessionIntervention);
    expectOk(await callRpc(b.w, RPC.group.leave, { groupId: b.groupId }));
    const denied = errOf(await callRpc(b.w, RPC.session.intervene, { groupId: b.groupId, ownerNodeId: b.l.nodeId, sessionId: sessionIdB, intervention: ivB }));
    expect(denied.code).toBe('forbidden');
    expect(denied.message).toBe('仅该远端会话的执行节点可上报人工请求');
    a.l.ws.close(); a.w.ws.close(); a.x.ws.close();
    b.l.ws.close(); b.w.ws.close(); b.x.ws.close();
  });

  it('干预锚退组收回（账本源）：执行节点退组后 session.intervene → forbidden（账本支 target-EXISTS 是决定分支——发起方仍在组，仅执行节点退出）', async () => {
    // 两个端点分开设组：同组里两端先后退组会让两个 EXISTS 同时失效、变异分不出是谁在挡——
    // 每条只退一个端点，保证被变异的那个 EXISTS 是锚不命中的唯一原因。
    const g = await setupLfGroup('ancleave-ledger-w');
    const { sessionId } = await delegateAndRun(g.l, g.w, g.groupId, 'ancleave-ledger-w');
    const iv = mkIntervention();
    expectOk(await callRpc(g.w, RPC.session.intervene, { groupId: g.groupId, ownerNodeId: g.l.nodeId, sessionId, intervention: iv }));
    await g.l.next((e) => e.kind === 'evt' && e.method === EVT.sessionIntervention);
    expectOk(await callRpc(g.w, RPC.group.leave, { groupId: g.groupId }));
    const denied = errOf(await callRpc(g.w, RPC.session.intervene, { groupId: g.groupId, ownerNodeId: g.l.nodeId, sessionId, intervention: iv }));
    expect(denied.code).toBe('forbidden');
    expect(denied.message).toBe('仅该远端会话的执行节点可上报人工请求');
    g.l.ws.close(); g.w.ws.close(); g.x.ws.close();
  });

  it('干预锚退组收回（账本源）：发起方退组后 session.interventions → forbidden（账本支 by-EXISTS 是决定分支——执行节点仍在组，仅发起方退出）', async () => {
    const g = await setupLfGroup('ancleave-ledger-l');
    const { sessionId } = await delegateAndRun(g.l, g.w, g.groupId, 'ancleave-ledger-l');
    const iv = mkIntervention();
    expectOk(await callRpc(g.w, RPC.session.intervene, { groupId: g.groupId, ownerNodeId: g.l.nodeId, sessionId, intervention: iv }));
    await g.l.next((e) => e.kind === 'evt' && e.method === EVT.sessionIntervention);
    const listOk = resPayload(await callRpc(g.l, RPC.session.interventions, { groupId: g.groupId, sessionId })) as { interventions: unknown[] };
    expect(listOk.interventions).toHaveLength(1); // 对照：双方在组时照常
    expectOk(await callRpc(g.l, RPC.group.transfer, { groupId: g.groupId, toNodeId: g.w.nodeId })); // 多成员组长须先转移
    expectOk(await callRpc(g.l, RPC.group.leave, { groupId: g.groupId }));
    expect(errOf(await callRpc(g.l, RPC.session.interventions, { groupId: g.groupId, sessionId })).code).toBe('forbidden');
    g.l.ws.close(); g.w.ws.close(); g.x.ws.close();
  });

  it('干预锚退组收回（归属源）：执行节点（目标）退组后，所有者的 session.interventions → forbidden（归属支 target-EXISTS 是决定分支——归属源此前只锁过执行节点自己被拒的一端）', async () => {
    const g = await setupLfGroup('ancleave-own-t');
    const sessionId = await openDirectSession(g.l, g.w, g.groupId, 'ancleave-own-t');
    const iv = mkIntervention();
    expectOk(await callRpc(g.w, RPC.session.intervene, { groupId: g.groupId, ownerNodeId: g.l.nodeId, sessionId, intervention: iv }));
    await g.l.next((e) => e.kind === 'evt' && e.method === EVT.sessionIntervention);
    const listOk = resPayload(await callRpc(g.l, RPC.session.interventions, { groupId: g.groupId, sessionId })) as { interventions: unknown[] };
    expect(listOk.interventions).toHaveLength(1); // 对照：双方在组时照常
    expectOk(await callRpc(g.w, RPC.group.leave, { groupId: g.groupId })); // 执行节点非组长，直接退
    expect(errOf(await callRpc(g.l, RPC.session.interventions, { groupId: g.groupId, sessionId })).code).toBe('forbidden');
    g.l.ws.close(); g.w.ws.close(); g.x.ws.close();
  });

  it('干预锚同会话多行取行确定（M1）：归属行先建（created_at 更早）→ 按归属锚判方向放行 W 上报——同 sessionId 再挂一条 by=W/target=X 的委派账本行（created_at 更晚），没有 ORDER BY 时 UNION 的账本支先行会把方向判成 X 而误拒', async () => {
    const g = await setupLfGroup('anchor-order');
    const sessionId = await openDirectSession(g.l, g.w, g.groupId, 'anchor-order'); // 归属锚：owner=L / target=W（先建、created_at 更早）
    // 同 sessionId 直插一条委派账本行：两端都含 W（by=W 满足「调用方是两端之一」），但方向不同——
    // 该锚的 target 是 X，W 上报会被拒。两行都合法，选哪行就是行为。
    const now = Date.now();
    db.prepare(`INSERT INTO delegations
      (task_id, group_id, workspace_name, target_node_id, by_node_id, title, status, session_id, created_at, updated_at)
      VALUES (?, ?, 'ws-anchor-order', ?, ?, '锚排序锁', 'running', ?, ?, ?)`)
      .run(`task-anchor-order-${now}`, g.groupId, g.x.nodeId, g.w.nodeId, sessionId, now + 60_000, now + 60_000);

    const iv = mkIntervention();
    const r = resPayload(await callRpc(g.w, RPC.session.intervene, { groupId: g.groupId, ownerNodeId: g.l.nodeId, sessionId, intervention: iv }));
    expect(r).toEqual({ accepted: true, delivered: true }); // 取 created_at 更早的归属锚：target=W → 放行
    await g.l.next((e) => e.kind === 'evt' && e.method === EVT.sessionIntervention);
    g.l.ws.close(); g.w.ws.close(); g.x.ws.close();
  });
});

// ────────────────────────────────────────────────────────────────────────────
// 载荷校验与持久性
// ────────────────────────────────────────────────────────────────────────────

describe('载荷校验与重启持久性', () => {
  it('sessionId / ownerNodeId / intervention 形状非法 → bad_request 零落行；空答复 answer → bad_request', async () => {
    const { l, w, groupId } = await setupLfGroup('iv-shape');
    const sessionId = await openDirectSession(l, w, groupId, 'iv-shape');
    const before = (db.prepare('SELECT COUNT(*) AS n FROM session_interventions').get() as { n: number }).n;
    const bads: Array<{ name: string; method: string; payload: unknown }> = [
      { name: 'sessionId 空串', method: RPC.session.intervene, payload: { groupId, ownerNodeId: l.nodeId, sessionId: '', intervention: mkIntervention() } },
      { name: 'ownerNodeId 缺失', method: RPC.session.intervene, payload: { groupId, sessionId, intervention: mkIntervention() } },
      { name: 'intervention 缺失', method: RPC.session.intervene, payload: { groupId, ownerNodeId: l.nodeId, sessionId } },
      { name: 'intervention.kind 非法', method: RPC.session.intervene, payload: { groupId, ownerNodeId: l.nodeId, sessionId, intervention: { ...mkIntervention(), kind: 'acceptance' } } },
      { name: 'intervention.runNo 0', method: RPC.session.intervene, payload: { groupId, ownerNodeId: l.nodeId, sessionId, intervention: mkIntervention({ runNo: 0 }) } },
      { name: 'interventions sessionId 缺失', method: RPC.session.interventions, payload: { groupId } },
      { name: 'answer 空答复', method: RPC.session.answer, payload: { groupId, targetNodeId: w.nodeId, sessionId, interventionId: randomUUID(), answer: {} } },
      { name: 'answer.scope-only 空答复', method: RPC.session.answer, payload: { groupId, targetNodeId: w.nodeId, sessionId, interventionId: randomUUID(), answer: { scope: 'workspace' } } },
      { name: 'answer.interventionId 缺失', method: RPC.session.answer, payload: { groupId, targetNodeId: w.nodeId, sessionId, answer: { decision: 'approve' } } },
      { name: 'answer 载荷缺省', method: RPC.session.answer, payload: { groupId, targetNodeId: w.nodeId, sessionId, interventionId: randomUUID() } },
    ];
    for (const b of bads) {
      const r = await callRpc(l, b.method, b.payload);
      expect(errOf(r).code, `用例：${b.name}`).toBe('bad_request');
    }
    expect((db.prepare('SELECT COUNT(*) AS n FROM session_interventions').get() as { n: number }).n).toBe(before);
    l.ws.close(); w.ws.close();
  });

  it('hub 重启（同一 dataDir 二次打开）后 session_owners / session_interventions 仍在', async () => {
    const owners = (db.prepare('SELECT COUNT(*) AS n FROM session_owners').get() as { n: number }).n;
    const ivs = (db.prepare('SELECT COUNT(*) AS n FROM session_interventions').get() as { n: number }).n;
    expect(owners).toBeGreaterThan(0); // 前面用例经真 open 全链落过行
    expect(ivs).toBeGreaterThan(0);
    const db2 = openHubDatabase(dataDir); // 迁移幂等：重开不重复执行、不丢数据（delegations.test.ts 同款）
    expect((db2.prepare('SELECT COUNT(*) AS n FROM session_owners').get() as { n: number }).n).toBe(owners);
    expect((db2.prepare('SELECT COUNT(*) AS n FROM session_interventions').get() as { n: number }).n).toBe(ivs);
    db2.close();
  });
});

// ────────────────────────────────────────────────────────────────────────────
// 事件投递的有界等待（M3，直接驱动 SessionRouter + 假 registry）：
// sendTo 的回调要对端 socket 冲刷才回——所有者正慢速接收时，intervene / answer 的 RPC
// 应答会被拖过客户端超时。锁：sendTo 永不回调时应答仍在 1.5 秒有界返回（超时按已发送报）。
// ────────────────────────────────────────────────────────────────────────────

describe('事件投递有界等待（sendWithDeadline）', () => {
  it('sendTo 永不回调 → intervene / answer 的应答仍在 1.5 秒内有界返回，载荷按已发送报（accepted/disposition 照常、delivered:true）；行照落（pending / answered）', async () => {
    const { l, w, groupId } = await setupLfGroup('iv-slow');
    const sessionId = await openDirectSession(l, w, groupId, 'iv-slow');

    // 假 registry：sendTo 永不回调（对端慢速接收的极端形态）；get 返回 undefined = 所有者
    // 离线（版本门跳过——离线语义优先，正好覆盖「先落行再投递」的完整路径）
    const stub = {
      get: () => undefined,
      sendTo: () => new Promise<never>(() => {}),
    } as unknown as NodeRegistry;
    const router = new SessionRouter(db, stub);

    vi.useFakeTimers();
    try {
      const pendingIv = router.handleSession({ db, registry: stub, nodeId: w.nodeId }, RPC.session.intervene, {
        groupId, ownerNodeId: l.nodeId, sessionId, intervention: mkIntervention(),
      });
      await vi.advanceTimersByTimeAsync(1500); // 恰好到 1.5 秒 deadline——它不响的话下面的 await 会挂到用例超时
      expect(await pendingIv).toEqual({ ok: true, payload: { accepted: true, delivered: true } });

      // answer 走同一个 helper：先真落一条 pending 行，所有者代答 → 有界返回
      db.prepare(`INSERT INTO session_interventions
        (id, session_id, kind, status, payload_json, answer_json, answered_by, answered_at, created_at, updated_at)
        VALUES ('iv-slow-answer', ?, 'question', 'pending', ?, NULL, NULL, NULL, ?, ?)`)
        .run(sessionId, JSON.stringify({ runNo: 1, title: '等待授权', prompt: '请批准' }), Date.now(), Date.now());
      const pendingAns = router.handleSession({ db, registry: stub, nodeId: l.nodeId }, RPC.session.answer, {
        groupId, targetNodeId: w.nodeId, sessionId, interventionId: 'iv-slow-answer', answer: { decision: 'approve' },
      });
      await vi.advanceTimersByTimeAsync(1500);
      expect(await pendingAns).toEqual({ ok: true, payload: { disposition: 'answered', delivered: true } });
      expect(ivRow('iv-slow-answer')?.status).toBe('answered');
    } finally {
      vi.useRealTimers();
    }
    l.ws.close(); w.ws.close();
  });
});
