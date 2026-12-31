// hub 委派账本与 task.* RPC 契约锁（M2d spec §3.1/§3.2/§4/§6 + T9 + MC1/MC5；
// M3.1 waiting 态与 task.answer 远程代答，spec 2026-10-28 §3.1/§3.2）——
// 真 socket 双客户端（leader + 目标节点）全真 wire 语义：
// canTransition 状态机全迁移矩阵（合法 23 对 + 非法 41 对 = 8×8 全覆盖，Review Focus #3）/ delegate 全链
// （task.assigned 六字段定向 + 账本 pending）/ 离线拒派（裁定①）/ cancel 三态
// + 终态 conflict（裁定②）/ task.report 状态机 wire 矩阵（合法迁移 + 全非法拒
// ——账本不动、连接不炸）/ interrupted 自动迁移（断连）与续传（MC5）/ declined
// 与 local_session_lost 附因 / task.list 过滤 / leader+同组守卫矩阵 / 上报
// 健壮性（未知 id / 伪造来源 / 异形载荷 / ok=false）/ 审计日志 / waiting 触发
// 三规则（kind 迁移 / 同类拍 / 无 kind 解除）/ task.answer 全错误码 + 双校验 +
// 幂等 + worker 门槛 + 转发超时 + task.answered 事件形状。
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import WebSocket from 'ws';
import { openHubDatabase } from '../src/db';
import { ensureHubIdentity } from '../src/identity';
import { enrollNode } from '../src/auth';
import { createHubServer, type HubServer } from '../src/server';
import { canTransition, DELEGATION_STATUSES } from '../src/delegations';
import { logger } from '../src/logger';
import {
  EVT, PROTOCOL_VERSION, RPC, TASK_WIRE, encodeEnvelope, makeRequest, parseEnvelope,
  type DelegationStatus, type Envelope, type RequestEnvelope,
} from 'momo-hub-protocol';

const dataDir = mkdtempSync(join(tmpdir(), 'momo-hub-dele-'));
const db = openHubDatabase(dataDir);
const identity = ensureHubIdentity(db);

let server: HubServer;
let wsUrl: string;

beforeAll(async () => {
  server = createHubServer({ db, identity, dataDir });
  const baseUrl = await server.listen(0, '127.0.0.1');
  wsUrl = baseUrl.replace(/^http/, 'ws') + '/ws';
});
afterAll(async () => {
  // close() 内置 close 处理器排空（M2d 起 onNodeOffline 查库——晚到事件不得越界）
  await server.close();
  db.close();
});

// ── 工具（mirror.test.ts 同款客户端骨架）────────────────────────────────────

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
    // protoVer 可注入（M3.1：模拟 1.2 低版本 worker 过 hello——node_unsupported 用例）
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

function errOf(e: Envelope): { code: string; message: string } {
  if (e.kind !== 'res' || e.ok) throw new Error('预期错误响应');
  return e.payload as { code: string; message: string };
}

/** 建组：leader（创建者）+ target（凭码入组）+ outsider（组外）。 */
async function setupGroup(pref: string): Promise<{ leader: Client; target: Client; outsider: Client; groupId: string }> {
  const leader = await connect(`${pref}-leader`);
  const target = await connect(`${pref}-target`);
  const outsider = await connect(`${pref}-outsider`);
  const created = await callRpc(leader, RPC.group.create, { groupName: `Team-${pref}` });
  const { groupId } = resPayload(created) as { groupId: string };
  const invited = await callRpc(leader, RPC.group.invite, { groupId });
  const { inviteCode } = resPayload(invited) as { inviteCode: string };
  await callRpc(target, RPC.group.join, { inviteCode });
  await leader.next((e) => e.kind === 'evt' && e.method === EVT.groupChanged
    && (e.payload as { nodeId: string; kind: string }).nodeId === target.nodeId);
  return { leader, target, outsider, groupId };
}

interface LedgerRow {
  task_id: string; group_id: string; workspace_name: string; target_node_id: string;
  by_node_id: string; title: string; status: DelegationStatus;
  session_id: string | null; created_at: number; updated_at: number;
  answered_by: string | null; answer_decision: string | null;
  answer_message: string | null; answered_at: number | null;
}

function ledgerRow(taskId: string): LedgerRow | undefined {
  return db.prepare('SELECT * FROM delegations WHERE task_id = ?').get(taskId) as LedgerRow | undefined;
}

function delegateReq(groupId: string, targetNodeId: string, opts: { workspaceName?: string; title?: string; prompt?: string; agentSlug?: string; permissionTier?: unknown; dependsOn?: unknown; team?: unknown } = {}): Record<string, unknown> {
  const task: Record<string, unknown> = { title: opts.title ?? '修登录 bug', prompt: opts.prompt ?? '请修复登录失败问题' };
  if (opts.agentSlug !== undefined) task.agentSlug = opts.agentSlug;
  if (opts.permissionTier !== undefined) task.permissionTier = opts.permissionTier;
  if (opts.dependsOn !== undefined) task.dependsOn = opts.dependsOn;
  if (opts.team !== undefined) task.team = opts.team;
  return { groupId, targetNodeId, workspaceName: opts.workspaceName ?? 'ws-t', task };
}

async function delegateOk(leader: Client, req: Record<string, unknown>): Promise<string> {
  const res = await callRpc(leader, RPC.task.delegate, req);
  if (!(res.kind === 'res' && res.ok)) throw new Error(`delegate 失败：${JSON.stringify(res.payload)}`);
  return (resPayload(res) as { taskId: string }).taskId;
}

/** 目标节点发 task.report（res 信封 id=taskId——wire 约定）。 */
function report(ws: WebSocket, taskId: string, payload: Record<string, unknown>, ok = true): void {
  ws.send(encodeEnvelope({ v: 1, kind: 'res', id: taskId, method: TASK_WIRE.report, ok, payload }));
}

const settle = (ms = 200): Promise<void> => new Promise((r) => setTimeout(r, ms));

/** 委派驱入 waiting（M3.1 触发规则：running 后带 kind='waiting-input' 上报）。 */
async function driveToWaiting(leader: Client, target: Client, groupId: string, pref: string): Promise<string> {
  const taskId = await delegateOk(leader, delegateReq(groupId, target.nodeId, { workspaceName: `ws-${pref}` }));
  report(target.ws, taskId, { status: 'running', sessionId: `sess-${pref}`, progress: { lastSeq: 1, excerpt: '开跑' } });
  await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskProgress
    && (e.payload as { taskId: string }).taskId === taskId && (e.payload as { lastSeq: number }).lastSeq === 1);
  report(target.ws, taskId, { status: 'running', progress: { lastSeq: 2, excerpt: '等待授权', kind: 'waiting-input' } });
  await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskProgress
    && (e.payload as { taskId: string }).taskId === taskId && (e.payload as { lastSeq: number }).lastSeq === 2);
  expect(ledgerRow(taskId)?.status).toBe('waiting');
  return taskId;
}

/** worker（target）应答 hub 转发的 task.answer req：先锁转发载荷形状，再按 id 回 res。
 *  excludeIds：同任务多次转发时排除已消费的信封（inbox 只增不减，须显式去重——
 *  remote-view awaitForwarded 同款）。 */
async function workerAnswer(
  target: Client,
  expectPayload: Record<string, unknown>,
  reply: { ok: boolean; payload: unknown },
  excludeIds: string[] = [],
): Promise<void> {
  const fwd = await target.next(
    (e) => e.kind === 'req' && e.method === RPC.task.answer && !excludeIds.includes(e.id)) as RequestEnvelope;
  excludeIds.push(fwd.id);
  expect(fwd.payload).toEqual(expectPayload);
  target.ws.send(encodeEnvelope({
    v: 1, kind: 'res', id: fwd.id, method: RPC.task.answer, ok: reply.ok, payload: reply.payload,
  }));
}

// ────────────────────────────────────────────────────────────────────────────
// 状态机纯函数矩阵（Review Focus #3——8×8=64 对全覆盖，M3.1 增 waiting 行列，
// 1.11.0 增 submitted 行列）
// ────────────────────────────────────────────────────────────────────────────

describe('canTransition 全迁移矩阵', () => {
  const LEGAL: Array<[DelegationStatus, DelegationStatus]> = [
    ['pending', 'running'], ['pending', 'failed'], ['pending', 'cancelled'], ['pending', 'interrupted'],
    ['running', 'waiting'], ['running', 'submitted'],
    ['running', 'done'], ['running', 'failed'], ['running', 'cancelled'], ['running', 'interrupted'],
    ['waiting', 'running'], ['waiting', 'submitted'], ['waiting', 'done'], ['waiting', 'failed'], ['waiting', 'cancelled'], ['waiting', 'interrupted'],
    ['submitted', 'done'], ['submitted', 'running'], ['submitted', 'cancelled'], ['submitted', 'failed'],
    ['interrupted', 'running'], ['interrupted', 'failed'], ['interrupted', 'cancelled'],
  ];

  it('23 个合法对放行（1.11.0 增 running/waiting→submitted 与 submitted 四出边——spec §8.1）', () => {
    for (const [from, to] of LEGAL) {
      expect(canTransition(from, to), `${from}→${to}`).toBe(true);
    }
    expect(LEGAL).toHaveLength(23);
  });

  it('41 个非法对全拒（含自迁移、终态出场与 submitted 的非法组合——8×8 全覆盖）', () => {
    for (const from of DELEGATION_STATUSES) {
      for (const to of DELEGATION_STATUSES) {
        const legal = LEGAL.some(([f, t]) => f === from && t === to);
        if (legal) continue;
        expect(canTransition(from, to), `${from}→${to}`).toBe(false);
      }
    }
  });
});

// ────────────────────────────────────────────────────────────────────────────
// task.delegate 全链
// ────────────────────────────────────────────────────────────────────────────

describe('task.delegate 全链', () => {
  it('受理返 {taskId}；task.assigned 定向目标（六字段精确）；账本 pending 落档全字段', async () => {
    const { leader, target, outsider, groupId } = await setupGroup('del');
    const res = await callRpc(leader, RPC.task.delegate,
      delegateReq(groupId, target.nodeId, { workspaceName: 'ws-del', agentSlug: 'coder-pro' }));
    expect(res.kind === 'res' && res.ok).toBe(true);
    const taskId = (resPayload(res) as { taskId: string }).taskId;
    expect(taskId).toMatch(/^[0-9a-f-]{36}$/);

    const assigned = await target.next((e) => e.kind === 'evt' && e.method === EVT.taskAssigned);
    expect(assigned.payload).toEqual({
      taskId,
      workspaceName: 'ws-del',
      task: { title: '修登录 bug', prompt: '请修复登录失败问题', agentSlug: 'coder-pro' },
      byNode: leader.nodeId,
      groupId,
    });
    // 定向：leader/outsider 不收 task.assigned
    await settle();
    expect(leader.inbox.filter((e) => e.kind === 'evt' && e.method === EVT.taskAssigned)).toHaveLength(0);
    expect(outsider.inbox.filter((e) => e.kind === 'evt' && e.method === EVT.taskAssigned)).toHaveLength(0);

    const row = ledgerRow(taskId);
    expect(row).toMatchObject({
      group_id: groupId, workspace_name: 'ws-del', target_node_id: target.nodeId,
      by_node_id: leader.nodeId, title: '修登录 bug', status: 'pending', session_id: null,
    });
    leader.ws.close(); target.ws.close(); outsider.ws.close();
  });

  it('无 agentSlug → assigned 载荷不含该键（wire 精确性）', async () => {
    const { leader, target, groupId } = await setupGroup('delns');
    await delegateOk(leader, delegateReq(groupId, target.nodeId, { workspaceName: 'ws-ns' }));
    const assigned = await target.next((e) => e.kind === 'evt' && e.method === EVT.taskAssigned);
    expect((assigned.payload as { task: Record<string, unknown> }).task).toEqual({
      title: '修登录 bug', prompt: '请修复登录失败问题',
    });
    leader.ws.close(); target.ws.close();
  });

  // ── permissionTier 透传（M2.1 T10b：HITL 权限档位随任务书定向到目标节点）──

  it('permissionTier 合法三值（readonly/sandbox/confirm）均透传——assigned 载荷 task 含原值', async () => {
    const { leader, target, groupId } = await setupGroup('deltier');
    for (const tier of ['readonly', 'sandbox', 'confirm'] as const) {
      const res = await callRpc(leader, RPC.task.delegate,
        delegateReq(groupId, target.nodeId, { workspaceName: `ws-tier-${tier}`, permissionTier: tier }));
      expect(res.kind === 'res' && res.ok, `档位 ${tier} 应受理`).toBe(true);
      const assigned = await target.next((e) => e.kind === 'evt' && e.method === EVT.taskAssigned
        && (e.payload as { workspaceName: string }).workspaceName === `ws-tier-${tier}`);
      expect((assigned.payload as { task: Record<string, unknown> }).task).toEqual({
        title: '修登录 bug', prompt: '请修复登录失败问题', permissionTier: tier,
      });
    }
    leader.ws.close(); target.ws.close();
  });

  it('permissionTier 非法值丢弃不抛（未知容忍，先例 modelBinding）：assigned 载荷不含该键，title/prompt/agentSlug 完好', async () => {
    const { leader, target, groupId } = await setupGroup('deltbad');
    for (const bad of ['foo', 123] as const) {
      const res = await callRpc(leader, RPC.task.delegate,
        delegateReq(groupId, target.nodeId, {
          workspaceName: 'ws-tier-bad', agentSlug: 'coder-pro',
          title: '排查崩溃', prompt: '分析 dump 定位根因', permissionTier: bad,
        }));
      // 丢弃 ≠ 拒绝：委派照常受理（零授权缺省语义在目标侧，hub 只剥非法档位）
      expect(res.kind === 'res' && res.ok, `非法值 ${JSON.stringify(bad)} 应丢弃而非拒绝`).toBe(true);
      const taskId = (resPayload(res) as { taskId: string }).taskId;
      const assigned = await target.next((e) => e.kind === 'evt' && e.method === EVT.taskAssigned
        && (e.payload as { taskId: string }).taskId === taskId);
      expect((assigned.payload as { task: Record<string, unknown> }).task).toEqual({
        title: '排查崩溃', prompt: '分析 dump 定位根因', agentSlug: 'coder-pro',
      });
      expect((assigned.payload as { task: Record<string, unknown> }).task).not.toHaveProperty('permissionTier');
    }
    leader.ws.close(); target.ws.close();
  });
});

// ────────────────────────────────────────────────────────────────────────────
// dependsOn 透传（M4.3，1.7.0——委派依赖元数据；沿 manifest version? 三格模式：
// 缺省不带键 / 在场保留 / 非法整包拒 400；透传不校验存在性——leader 本地任务
// id 对 hub 无意义，worker 零消费，语义裁定 spec 2026-10-29 §2.1）
// ────────────────────────────────────────────────────────────────────────────

describe('dependsOn 透传（M4.3）', () => {
  it('三格之一 缺省：不带 dependsOn → 受理且 assigned 载荷 task 无该键（1.6 载荷零变化）', async () => {
    const { leader, target, groupId } = await setupGroup('depns');
    const taskId = await delegateOk(leader, delegateReq(groupId, target.nodeId, { workspaceName: 'ws-dep-ns' }));
    const assigned = await target.next((e) => e.kind === 'evt' && e.method === EVT.taskAssigned
      && (e.payload as { taskId: string }).taskId === taskId);
    expect((assigned.payload as { task: Record<string, unknown> }).task).toEqual({
      title: '修登录 bug', prompt: '请修复登录失败问题',
    });
    leader.ws.close(); target.ws.close();
  });

  it('三格之二 在场：合法清单随 task.assigned 原样透传（不校验存在性——伪造 id 也受理）+ 与 agentSlug/permissionTier 并存互不干扰', async () => {
    const { leader, target, groupId } = await setupGroup('depok');
    const dependsOn = ['T-abc123', 'T-x9', 'ghost-id-不存在也过'];
    const taskId = await delegateOk(leader, delegateReq(groupId, target.nodeId, {
      workspaceName: 'ws-dep-ok', agentSlug: 'coder-pro', permissionTier: 'confirm', dependsOn,
    }));
    const assigned = await target.next((e) => e.kind === 'evt' && e.method === EVT.taskAssigned
      && (e.payload as { taskId: string }).taskId === taskId);
    expect((assigned.payload as { task: Record<string, unknown> }).task).toEqual({
      title: '修登录 bug', prompt: '请修复登录失败问题',
      agentSlug: 'coder-pro', permissionTier: 'confirm', dependsOn,
    });
    leader.ws.close(); target.ws.close();
  });

  it('三格之三 非法：非数组 / 项非字符串 / null → 整包拒 bad_request（不落档、无 assigned）', async () => {
    const { leader, target, groupId } = await setupGroup('depbad');
    const bads: Array<{ name: string; dependsOn: unknown }> = [
      { name: '字符串非数组', dependsOn: 'T-1' },
      { name: '项非字符串（数字）', dependsOn: ['T-1', 42] },
      { name: 'null', dependsOn: null },
      { name: '嵌套对象', dependsOn: [{ id: 'T-1' }] },
    ];
    for (const c of bads) {
      const res = await callRpc(leader, RPC.task.delegate,
        delegateReq(groupId, target.nodeId, { workspaceName: 'ws-dep-bad', dependsOn: c.dependsOn }));
      // 拒收 ≠ 剥除（与 permissionTier 语义相反）：依赖清单是 leader 侧闸的
      // 数据依据，静默剥除会让 leader 误判透传成功
      expect(errOf(res).code, `用例：${c.name}`).toBe('bad_request');
    }
    await settle();
    expect((db.prepare('SELECT COUNT(*) AS n FROM delegations WHERE workspace_name = ?')
      .get('ws-dep-bad') as { n: number }).n).toBe(0);
    expect(target.inbox.filter((e) => e.kind === 'evt' && e.method === EVT.taskAssigned)).toHaveLength(0);
    leader.ws.close(); target.ws.close();
  });

  it('上限边界：50 项合法受理且逐项透传；51 项拒 bad_request（DoS 下限）', async () => {
    const { leader, target, groupId } = await setupGroup('depmax');
    const fifty = Array.from({ length: 50 }, (_, i) => `T-${i + 1}`);
    const tOk = await delegateOk(leader, delegateReq(groupId, target.nodeId, {
      workspaceName: 'ws-dep-50', dependsOn: fifty,
    }));
    const assigned = await target.next((e) => e.kind === 'evt' && e.method === EVT.taskAssigned
      && (e.payload as { taskId: string }).taskId === tOk);
    expect((assigned.payload as { task: { dependsOn?: string[] } }).task.dependsOn).toEqual(fifty);

    const over = await callRpc(leader, RPC.task.delegate, delegateReq(groupId, target.nodeId, {
      workspaceName: 'ws-dep-51', dependsOn: [...fifty, 'T-51'],
    }));
    expect(errOf(over).code).toBe('bad_request');
    leader.ws.close(); target.ws.close();
  });

  it('单项长度边界：128 字符合法透传；129 字符拒 bad_request（STR_LIST_ITEM_MAX 同量级）', async () => {
    const { leader, target, groupId } = await setupGroup('depitem');
    const at = await delegateOk(leader, delegateReq(groupId, target.nodeId, {
      workspaceName: 'ws-dep-128', dependsOn: ['T-' + 'x'.repeat(126)],
    }));
    const assigned = await target.next((e) => e.kind === 'evt' && e.method === EVT.taskAssigned
      && (e.payload as { taskId: string }).taskId === at);
    expect((assigned.payload as { task: { dependsOn?: string[] } }).task.dependsOn).toEqual(['T-' + 'x'.repeat(126)]);

    const over = await callRpc(leader, RPC.task.delegate, delegateReq(groupId, target.nodeId, {
      workspaceName: 'ws-dep-129', dependsOn: ['T-' + 'x'.repeat(127)],
    }));
    expect(errOf(over).code).toBe('bad_request');
    leader.ws.close(); target.ws.close();
  });
});

// ────────────────────────────────────────────────────────────────────────────
// team 段（M5.3，1.9.0——外派团队执行；沿 dependsOn 三格模式：缺省不带键 /
// 在场保留 / 非法整包拒——team 是派发核心语义，静默剥除会让接收端误解为
// 单 agent；hub 不持久化，账本只存 taskId/title/prompt 既有列）
// ────────────────────────────────────────────────────────────────────────────

/** 两成员团队（leader + 成员）——矩阵用例的最小合法形态。 */
const team2 = (leaderName = 'pm-agent', memberName = 'coder-agent') => ({
  members: [
    { name: leaderName, isLeader: true },
    { name: memberName, isLeader: false },
  ],
});

describe('team 段透传与校验矩阵（M5.3）', () => {
  it('三格之一 缺省：不带 team → 受理且 assigned 载荷 task 无该键（1.8 载荷零变化）', async () => {
    const { leader, target, groupId } = await setupGroup('tmns');
    const taskId = await delegateOk(leader, delegateReq(groupId, target.nodeId, { workspaceName: 'ws-tm-ns' }));
    const assigned = await target.next((e) => e.kind === 'evt' && e.method === EVT.taskAssigned
      && (e.payload as { taskId: string }).taskId === taskId);
    const task = assigned.payload as { task: Record<string, unknown> };
    expect(task.task).toEqual({ title: '修登录 bug', prompt: '请修复登录失败问题' });
    expect(task.task).not.toHaveProperty('team');
    leader.ws.close(); target.ws.close();
  });

  it('三格之二 在场（2 人下边界）：受理且 task.assigned 精确透传 team 段；成员条目未知字段剥除；账本不持久化 team（既有列零变化）', async () => {
    const { leader, target, groupId } = await setupGroup('tmok');
    const res = await callRpc(leader, RPC.task.delegate, delegateReq(groupId, target.nodeId, {
      workspaceName: 'ws-tm-ok',
      team: { members: [{ name: 'pm-agent', isLeader: true, role: '多余字段应剥除' }, { name: 'coder-agent', isLeader: false }] },
    }));
    expect(res.kind === 'res' && res.ok).toBe(true);
    const taskId = (resPayload(res) as { taskId: string }).taskId;
    const assigned = await target.next((e) => e.kind === 'evt' && e.method === EVT.taskAssigned
      && (e.payload as { taskId: string }).taskId === taskId);
    expect(assigned.payload).toEqual({
      taskId,
      workspaceName: 'ws-tm-ok',
      task: {
        title: '修登录 bug', prompt: '请修复登录失败问题',
        team: { members: [{ name: 'pm-agent', isLeader: true }, { name: 'coder-agent', isLeader: false }] },
      },
      byNode: leader.nodeId,
      groupId,
    });
    // 不持久化：账本行只落既有列（title 照存，team 无列可落）
    const row = ledgerRow(taskId);
    expect(row).toMatchObject({ title: '修登录 bug', status: 'pending' });
    leader.ws.close(); target.ws.close();
  });

  it('8 人上边界受理且成员序保序透传', async () => {
    const { leader, target, groupId } = await setupGroup('tm8');
    const members = [
      { name: 'leader-agent', isLeader: true },
      ...Array.from({ length: 7 }, (_, i) => ({ name: `member-${i + 1}`, isLeader: false })),
    ];
    const taskId = await delegateOk(leader, delegateReq(groupId, target.nodeId, {
      workspaceName: 'ws-tm-8', team: { members },
    }));
    const assigned = await target.next((e) => e.kind === 'evt' && e.method === EVT.taskAssigned
      && (e.payload as { taskId: string }).taskId === taskId);
    expect((assigned.payload as { task: { team: { members: unknown[] } } }).task.team.members).toEqual(members);
    leader.ws.close(); target.ws.close();
  });

  it('与 permissionTier/dependsOn 并存互不干扰（四段同场全量透传）', async () => {
    const { leader, target, groupId } = await setupGroup('tmmix');
    const taskId = await delegateOk(leader, delegateReq(groupId, target.nodeId, {
      workspaceName: 'ws-tm-mix', permissionTier: 'sandbox', dependsOn: ['T-1'], team: team2(),
    }));
    const assigned = await target.next((e) => e.kind === 'evt' && e.method === EVT.taskAssigned
      && (e.payload as { taskId: string }).taskId === taskId);
    expect(assigned.payload).toEqual({
      taskId,
      workspaceName: 'ws-tm-mix',
      task: {
        title: '修登录 bug', prompt: '请修复登录失败问题',
        permissionTier: 'sandbox', dependsOn: ['T-1'], team: team2(),
      },
      byNode: leader.nodeId,
      groupId,
    });
    leader.ws.close(); target.ws.close();
  });

  it('三格之三 非法矩阵：1 人 / 9 人 / 0 leader / 2 leader / 名超长 / 名空串 / isLeader 非布尔 / team 非对象 / members 非数组 / team+agentSlug 互斥 → 整包拒 bad_request（不落档、无 assigned）', async () => {
    const { leader, target, groupId } = await setupGroup('tmbad');
    const member = (name: string, isLeader: unknown) => ({ name, isLeader });
    const bads: Array<{ name: string; team: unknown }> = [
      { name: '1 人（下界外）', team: { members: [member('solo', true)] } },
      { name: '9 人（上界外）', team: { members: [member('l', true), ...Array.from({ length: 8 }, (_, i) => member(`m-${i}`, false))] } },
      { name: '0 leader', team: { members: [member('a', false), member('b', false)] } },
      { name: '2 leader', team: { members: [member('a', true), member('b', true)] } },
      { name: '名超长（65）', team: { members: [member('n'.repeat(65), true), member('b', false)] } },
      { name: '名空串', team: { members: [member('', true), member('b', false)] } },
      { name: 'isLeader 非布尔（字符串）', team: { members: [{ name: 'a', isLeader: 'true' }, member('b', false)] } },
      { name: 'team 非对象（字符串）', team: 'pm+coder' },
      { name: 'members 非数组', team: { members: 'pm,coder' } },
    ];
    for (const c of bads) {
      const res = await callRpc(leader, RPC.task.delegate,
        delegateReq(groupId, target.nodeId, { workspaceName: 'ws-tm-bad', team: c.team }));
      expect(errOf(res).code, `用例：${c.name}`).toBe('bad_request');
    }
    // 互斥：合法 team + agentSlug 同场 → 拒（单 agent 形态与团队形态二选一）
    const mutex = await callRpc(leader, RPC.task.delegate, delegateReq(groupId, target.nodeId, {
      workspaceName: 'ws-tm-bad', agentSlug: 'coder-pro', team: team2(),
    }));
    expect(errOf(mutex).code, '互斥 team+agentSlug').toBe('bad_request');
    await settle();
    expect((db.prepare('SELECT COUNT(*) AS n FROM delegations WHERE workspace_name = ?')
      .get('ws-tm-bad') as { n: number }).n).toBe(0);
    expect(target.inbox.filter((e) => e.kind === 'evt' && e.method === EVT.taskAssigned)).toHaveLength(0);
    leader.ws.close(); target.ws.close();
  });
});

// ────────────────────────────────────────────────────────────────────────────
// 团队派发版本门（M5.3 §5.1——防旧 studio 忽略未知 team 字段按单 agent 跑的
// 静默换班，hub 权威兜底）。组内 least-busy 选点在 leader studio（pickWorker），
// 到达 hub 的 task.delegate 载荷一律是显式 targetNodeId——指定节点与组内调度
// 两种路由形态在 hub 侧同一道门。
// ────────────────────────────────────────────────────────────────────────────

describe('团队派发版本门（M5.3）', () => {
  it('任务带 team + 目标节点协议 1.8.0 → node_unsupported（文案含节点名与对方协议版本）；不落档、无 assigned', async () => {
    const leader = await connect('gate-leader');
    const target = await connect('gate-old-target', '1.8.0');
    const created = await callRpc(leader, RPC.group.create, { groupName: 'Team-Gate' });
    const { groupId } = resPayload(created) as { groupId: string };
    const invited = await callRpc(leader, RPC.group.invite, { groupId });
    await callRpc(target, RPC.group.join, { inviteCode: (resPayload(invited) as { inviteCode: string }).inviteCode });
    await leader.next((e) => e.kind === 'evt' && e.method === EVT.groupChanged
      && (e.payload as { nodeId: string }).nodeId === target.nodeId);

    const res = await callRpc(leader, RPC.task.delegate, delegateReq(groupId, target.nodeId, {
      workspaceName: 'ws-gate-old', team: team2(),
    }));
    const error = errOf(res);
    expect(error.code).toBe('node_unsupported');
    // 人话：节点名 + 对方协议版本（studio 派发闸同款文案的数据锚）
    expect(error.message).toContain('gate-old-target');
    expect(error.message).toContain('1.8.0');
    expect(error.message).toContain('团队派发');
    await settle();
    expect((db.prepare('SELECT COUNT(*) AS n FROM delegations WHERE workspace_name = ?')
      .get('ws-gate-old') as { n: number }).n).toBe(0);
    expect(target.inbox.filter((e) => e.kind === 'evt' && e.method === EVT.taskAssigned)).toHaveLength(0);
    leader.ws.close(); target.ws.close();
  });

  it('无 team 任务对同一旧协议节点照常派（1.8 载荷零变化——旧节点照常接单，版本门只对 team 生效）', async () => {
    const leader = await connect('gate2-leader');
    const target = await connect('gate2-old-target', '1.8.0');
    const created = await callRpc(leader, RPC.group.create, { groupName: 'Team-Gate2' });
    const { groupId } = resPayload(created) as { groupId: string };
    const invited = await callRpc(leader, RPC.group.invite, { groupId });
    await callRpc(target, RPC.group.join, { inviteCode: (resPayload(invited) as { inviteCode: string }).inviteCode });
    await leader.next((e) => e.kind === 'evt' && e.method === EVT.groupChanged
      && (e.payload as { nodeId: string }).nodeId === target.nodeId);

    const res = await callRpc(leader, RPC.task.delegate, delegateReq(groupId, target.nodeId, {
      workspaceName: 'ws-gate-plain', agentSlug: 'coder-pro',
    }));
    expect(res.kind === 'res' && res.ok).toBe(true);
    const taskId = (resPayload(res) as { taskId: string }).taskId;
    const assigned = await target.next((e) => e.kind === 'evt' && e.method === EVT.taskAssigned
      && (e.payload as { taskId: string }).taskId === taskId);
    expect((assigned.payload as { task: Record<string, unknown> }).task).toEqual({
      title: '修登录 bug', prompt: '请修复登录失败问题', agentSlug: 'coder-pro',
    });
    leader.ws.close(); target.ws.close();
  });

  it('team 任务对 1.9.0 目标照常受理（版本门放行——受理链与矩阵用例同门，锁组内调度形态的权威兜底）', async () => {
    const { leader, target, groupId } = await setupGroup('gate9');
    const taskId = await delegateOk(leader, delegateReq(groupId, target.nodeId, {
      workspaceName: 'ws-gate-9', team: team2(),
    }));
    const assigned = await target.next((e) => e.kind === 'evt' && e.method === EVT.taskAssigned
      && (e.payload as { taskId: string }).taskId === taskId);
    expect((assigned.payload as { task: { team?: unknown } }).task.team).toEqual(team2());
    leader.ws.close(); target.ws.close();
  });
});

// ────────────────────────────────────────────────────────────────────────────
// 离线拒派（裁定①）
// ────────────────────────────────────────────────────────────────────────────

describe('离线拒派', () => {
  it('目标离线 → node_offline 且不落档；重发仍 node_offline（无幽灵 pending）；重连后可派', async () => {
    const { leader, target, groupId } = await setupGroup('doff');
    target.ws.close();
    await leader.next((e) => e.kind === 'evt' && e.method === EVT.nodeOffline
      && (e.payload as { nodeId: string }).nodeId === target.nodeId);

    const res = await callRpc(leader, RPC.task.delegate, delegateReq(groupId, target.nodeId));
    expect(errOf(res).code).toBe('node_offline');
    const again = await callRpc(leader, RPC.task.delegate, delegateReq(groupId, target.nodeId));
    expect(errOf(again).code).toBe('node_offline');
    expect((db.prepare("SELECT COUNT(*) AS n FROM delegations WHERE target_node_id = ?").get(target.nodeId) as { n: number }).n).toBe(0);

    const back = await connect('doff-target');
    const ok = await callRpc(leader, RPC.task.delegate, delegateReq(groupId, target.nodeId));
    expect(ok.kind === 'res' && ok.ok).toBe(true);
    leader.ws.close(); back.ws.close();
  });
});

// ────────────────────────────────────────────────────────────────────────────
// task.report wire 状态机矩阵（合法迁移 + 全非法拒——账本不动 + 连接不炸）
// ────────────────────────────────────────────────────────────────────────────

describe('task.report wire 矩阵', () => {
  it('pending：done 拒（账本不动、无事件）→ running 收（task.progress + session_id 回填）', async () => {
    const { leader, target, groupId } = await setupGroup('rpend');
    const taskId = await delegateOk(leader, delegateReq(groupId, target.nodeId));

    report(target.ws, taskId, { status: 'done' });
    await settle();
    expect(ledgerRow(taskId)?.status).toBe('pending');
    expect(leader.inbox.filter((e) => e.kind === 'evt' && e.method === EVT.taskCompleted)).toHaveLength(0);

    report(target.ws, taskId, { status: 'running', sessionId: 'sess-1', progress: { lastSeq: 3, excerpt: '开始分析' } });
    const prog = await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskProgress);
    expect(prog.payload).toEqual({ taskId, sessionId: 'sess-1', lastSeq: 3, excerpt: '开始分析' });
    expect(ledgerRow(taskId)).toMatchObject({ status: 'running', session_id: 'sess-1' });
    leader.ws.close(); target.ws.close();
  });

  it('running：进度拍（同态上报 status 不动、progress 直转）→ done 收（task.completed + 账本 done）', async () => {
    const { leader, target, groupId } = await setupGroup('rrun');
    const taskId = await delegateOk(leader, delegateReq(groupId, target.nodeId));
    report(target.ws, taskId, { status: 'running', sessionId: 'sess-2', progress: { lastSeq: 1, excerpt: 'a' } });
    await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskProgress);

    report(target.ws, taskId, { status: 'running', progress: { lastSeq: 9, excerpt: ' nearing' } });
    const beat = await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskProgress
      && (e.payload as { lastSeq: number }).lastSeq === 9);
    expect(beat.payload).toEqual({ taskId, sessionId: 'sess-2', lastSeq: 9, excerpt: ' nearing' });
    expect(ledgerRow(taskId)?.status).toBe('running');

    report(target.ws, taskId, { status: 'done' });
    const done = await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskCompleted);
    expect(done.payload).toEqual({ taskId });
    expect(ledgerRow(taskId)?.status).toBe('done');
    leader.ws.close(); target.ws.close();
  });

  it('interrupted：done 拒 → running 收（续传窗口，MC5）', async () => {
    const { leader, target, groupId } = await setupGroup('rint');
    const taskId = await delegateOk(leader, delegateReq(groupId, target.nodeId));
    report(target.ws, taskId, { status: 'running', sessionId: 'sess-3' });
    await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskProgress);
    target.ws.close();
    await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskInterrupted
      && (e.payload as { taskId: string }).taskId === taskId);
    expect(ledgerRow(taskId)?.status).toBe('interrupted');

    const back = await connect('rint-target');
    report(back.ws, taskId, { status: 'done' });
    await settle();
    expect(ledgerRow(taskId)?.status).toBe('interrupted');
    expect(leader.inbox.filter((e) => e.kind === 'evt' && e.method === EVT.taskCompleted)).toHaveLength(0);

    report(back.ws, taskId, { status: 'running', sessionId: 'sess-3', progress: { lastSeq: 20, excerpt: '续传' } });
    const prog = await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskProgress
      && (e.payload as { lastSeq: number }).lastSeq === 20);
    expect(prog.payload).toEqual({ taskId, sessionId: 'sess-3', lastSeq: 20, excerpt: '续传' });
    expect(ledgerRow(taskId)?.status).toBe('running');
    leader.ws.close(); back.ws.close();
  });

  it('done/failed/cancelled 终态：running/failed/done 上报全拒（账本不动、无事件）', async () => {
    const { leader, target, groupId } = await setupGroup('rterm');
    // done 态
    const tDone = await delegateOk(leader, delegateReq(groupId, target.nodeId, { workspaceName: 'ws-d1' }));
    report(target.ws, tDone, { status: 'running', sessionId: 's' });
    await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskProgress
      && (e.payload as { taskId: string }).taskId === tDone);
    report(target.ws, tDone, { status: 'done' });
    await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskCompleted
      && (e.payload as { taskId: string }).taskId === tDone);
    // failed 态（pending→failed 合法）
    const tFailed = await delegateOk(leader, delegateReq(groupId, target.nodeId, { workspaceName: 'ws-d2' }));
    report(target.ws, tFailed, { status: 'failed', reason: 'declined' });
    await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskFailed
      && (e.payload as { taskId: string }).taskId === tFailed);
    // cancelled 态
    const tCancel = await delegateOk(leader, delegateReq(groupId, target.nodeId, { workspaceName: 'ws-d3' }));
    await callRpc(leader, RPC.task.cancel, { taskId: tCancel });

    for (const [, taskId] of [['done', tDone], ['failed', tFailed], ['cancelled', tCancel]] as const) {
      report(target.ws, taskId, { status: 'running' });
      report(target.ws, taskId, { status: 'done' });
      report(target.ws, taskId, { status: 'failed', reason: 'x' });
    }
    await settle();
    expect(ledgerRow(tDone)?.status, 'done 态').toBe('done');
    expect(ledgerRow(tFailed)?.status, 'failed 态').toBe('failed');
    expect(ledgerRow(tCancel)?.status, 'cancelled 态').toBe('cancelled');
    // 拒绝的上报不产生任何新事件：inbox 只增不减，settle 后计数不得增长
    const evtCount = (): number => leader.inbox.filter((e) => e.kind === 'evt'
      && [EVT.taskProgress, EVT.taskCompleted, EVT.taskFailed].includes(e.method)
      && [tDone, tFailed, tCancel].includes((e.payload as { taskId: string }).taskId)).length;
    const beforeCount = evtCount();
    await settle(150);
    expect(evtCount()).toBe(beforeCount);
    leader.ws.close(); target.ws.close();
  });

  it('failed 附因透传：declined（目标拒派，§5.3）与 local_session_lost（续传丢失）', async () => {
    const { leader, target, groupId } = await setupGroup('rfail');
    const tDeclined = await delegateOk(leader, delegateReq(groupId, target.nodeId, { workspaceName: 'ws-f1' }));
    report(target.ws, tDeclined, { status: 'failed', reason: 'declined' });
    const failed1 = await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskFailed
      && (e.payload as { taskId: string }).taskId === tDeclined);
    expect(failed1.payload).toEqual({ taskId: tDeclined, reason: 'declined' });
    expect(ledgerRow(tDeclined)).toMatchObject({ status: 'failed' });

    // interrupted → failed('local_session_lost')：断连 → 重连上报失败
    const tLost = await delegateOk(leader, delegateReq(groupId, target.nodeId, { workspaceName: 'ws-f2' }));
    report(target.ws, tLost, { status: 'running', sessionId: 's' });
    await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskProgress
      && (e.payload as { taskId: string }).taskId === tLost);
    target.ws.close();
    await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskInterrupted
      && (e.payload as { taskId: string }).taskId === tLost);
    const back = await connect('rfail-target');
    report(back.ws, tLost, { status: 'failed', reason: 'local_session_lost' });
    const failed2 = await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskFailed
      && (e.payload as { taskId: string }).taskId === tLost);
    expect(failed2.payload).toEqual({ taskId: tLost, reason: 'local_session_lost' });
    expect(ledgerRow(tLost)?.status).toBe('failed');
    leader.ws.close(); back.ws.close();
  });

  it('重复终态上报：静默忽略（不重复转发事件）', async () => {
    const { leader, target, groupId } = await setupGroup('rdup');
    const taskId = await delegateOk(leader, delegateReq(groupId, target.nodeId));
    report(target.ws, taskId, { status: 'running', sessionId: 's' });
    await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskProgress);
    report(target.ws, taskId, { status: 'done' });
    await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskCompleted);
    report(target.ws, taskId, { status: 'done' });
    await settle();
    expect(leader.inbox.filter((e) => e.kind === 'evt' && e.method === EVT.taskCompleted)).toHaveLength(1);
    expect(ledgerRow(taskId)?.status).toBe('done');
    leader.ws.close(); target.ws.close();
  });
});

// ────────────────────────────────────────────────────────────────────────────
// interrupted 自动迁移（节点断连，MC5）
// ────────────────────────────────────────────────────────────────────────────

describe('interrupted 自动迁移', () => {
  it('目标断连 → 该节点 pending 与 running 委派均迁 interrupted + 各自定向 task.interrupted；终态不动', async () => {
    const { leader, target, groupId } = await setupGroup('iauto');
    const tRun = await delegateOk(leader, delegateReq(groupId, target.nodeId, { workspaceName: 'ws-i1' }));
    report(target.ws, tRun, { status: 'running', sessionId: 's' });
    await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskProgress);
    const tPend = await delegateOk(leader, delegateReq(groupId, target.nodeId, { workspaceName: 'ws-i2' }));
    const tDone = await delegateOk(leader, delegateReq(groupId, target.nodeId, { workspaceName: 'ws-i3' }));
    report(target.ws, tDone, { status: 'running', sessionId: 's' });
    await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskProgress
      && (e.payload as { taskId: string }).taskId === tDone);
    report(target.ws, tDone, { status: 'done' });
    await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskCompleted
      && (e.payload as { taskId: string }).taskId === tDone);

    target.ws.close();
    const e1 = await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskInterrupted);
    const e2 = await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskInterrupted
      && e1 !== e && (e.payload as { taskId: string }).taskId !== (e1.payload as { taskId: string }).taskId);
    const interruptedIds = new Set([e1, e2].map((e) => (e.payload as { taskId: string }).taskId));
    expect(interruptedIds).toEqual(new Set([tRun, tPend]));
    expect(ledgerRow(tRun)?.status).toBe('interrupted');
    expect(ledgerRow(tPend)?.status).toBe('interrupted');
    expect(ledgerRow(tDone)?.status).toBe('done'); // 终态不动
    leader.ws.close();
  });
});

// ────────────────────────────────────────────────────────────────────────────
// task.cancel（裁定②：终态 conflict）
// ────────────────────────────────────────────────────────────────────────────

describe('task.cancel', () => {
  it('pending/running 可取消：账本 cancelled + 目标定向收 task.cancelled；interrupted 态（目标离线）取消照样成立', async () => {
    const { leader, target, groupId } = await setupGroup('cancel');
    const tPend = await delegateOk(leader, delegateReq(groupId, target.nodeId, { workspaceName: 'ws-c1' }));
    const r1 = await callRpc(leader, RPC.task.cancel, { taskId: tPend });
    expect(r1.kind === 'res' && r1.ok).toBe(true);
    expect(resPayload(r1)).toEqual({ ok: true });
    expect(ledgerRow(tPend)?.status).toBe('cancelled');
    const evt1 = await target.next((e) => e.kind === 'evt' && e.method === EVT.taskCancelled
      && (e.payload as { taskId: string }).taskId === tPend);
    expect(evt1.payload).toEqual({ taskId: tPend });

    const tRun = await delegateOk(leader, delegateReq(groupId, target.nodeId, { workspaceName: 'ws-c2' }));
    report(target.ws, tRun, { status: 'running', sessionId: 's' });
    await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskProgress
      && (e.payload as { taskId: string }).taskId === tRun);
    const r2 = await callRpc(leader, RPC.task.cancel, { taskId: tRun });
    expect(r2.kind === 'res' && r2.ok).toBe(true);
    expect(ledgerRow(tRun)?.status).toBe('cancelled');
    await target.next((e) => e.kind === 'evt' && e.method === EVT.taskCancelled
      && (e.payload as { taskId: string }).taskId === tRun);

    // interrupted：目标已断连——取消仍成立（通知静默丢弃，账本是事实）
    const tInt = await delegateOk(leader, delegateReq(groupId, target.nodeId, { workspaceName: 'ws-c3' }));
    report(target.ws, tInt, { status: 'running', sessionId: 's' });
    await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskProgress
      && (e.payload as { taskId: string }).taskId === tInt);
    target.ws.close();
    await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskInterrupted
      && (e.payload as { taskId: string }).taskId === tInt);
    const r3 = await callRpc(leader, RPC.task.cancel, { taskId: tInt });
    expect(r3.kind === 'res' && r3.ok).toBe(true);
    expect(ledgerRow(tInt)?.status).toBe('cancelled');
    leader.ws.close();
  });

  it('终态取消 → conflict（显真实态，裁定②）；未知 taskId → not_found；缺 taskId → bad_request', async () => {
    const { leader, target, groupId } = await setupGroup('cconf');
    const taskId = await delegateOk(leader, delegateReq(groupId, target.nodeId));
    report(target.ws, taskId, { status: 'failed', reason: 'declined' });
    await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskFailed);

    const conf = await callRpc(leader, RPC.task.cancel, { taskId });
    const confErr = errOf(conf);
    expect(confErr.code).toBe('conflict');
    expect(confErr.message).toContain('failed');

    const ghost = await callRpc(leader, RPC.task.cancel, { taskId: 'no-such-task' });
    expect(errOf(ghost).code).toBe('not_found');
    const bad = await callRpc(leader, RPC.task.cancel, {});
    expect(errOf(bad).code).toBe('bad_request');
    leader.ws.close(); target.ws.close();
  });
});

// ────────────────────────────────────────────────────────────────────────────
// task.list 过滤
// ────────────────────────────────────────────────────────────────────────────

describe('task.list', () => {
  it('组过滤 + 状态过滤 + 成员可查（非 leader）；缺省 groupId=自己所在组；非本组 forbidden；ghost not_found；坏 status bad_request', async () => {
    const { leader, target, groupId } = await setupGroup('list');
    const other = await connect('list-other');
    const otherCreated = await callRpc(other, RPC.group.create, { groupName: 'Team-list-other' });
    const otherGroupId = (resPayload(otherCreated) as { groupId: string }).groupId;

    const t1 = await delegateOk(leader, delegateReq(groupId, target.nodeId, { workspaceName: 'ws-l1' })); // pending
    const t2 = await delegateOk(leader, delegateReq(groupId, target.nodeId, { workspaceName: 'ws-l2' })); // → running
    report(target.ws, t2, { status: 'running', sessionId: 's' });
    await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskProgress);
    const t3 = await delegateOk(leader, delegateReq(groupId, target.nodeId, { workspaceName: 'ws-l3' })); // → failed
    report(target.ws, t3, { status: 'failed', reason: 'declined' });
    await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskFailed);
    await delegateOk(other, delegateReq(otherGroupId, other.nodeId, { workspaceName: 'ws-lo' })); // 别组的

    // 组过滤（成员视角——target 是成员非 leader）
    const byGroup = await callRpc(target, RPC.task.list, { groupId });
    expect(byGroup.kind === 'res' && byGroup.ok).toBe(true);
    const tasks = (resPayload(byGroup) as { tasks: Array<Record<string, unknown>> }).tasks;
    expect(tasks.map((t) => t.taskId).sort()).toEqual([t1, t2, t3].sort());
    const rec = tasks.find((t) => t.taskId === t2)!;
    expect(rec).toMatchObject({ workspaceName: 'ws-l2', targetNodeId: target.nodeId, status: 'running', title: '修登录 bug' });
    // 组归属投影（M4.2）：group_id 既有列直接带出——零迁移
    expect(rec.groupId).toBe(groupId);
    // 键集锁（M3.1 扩四键 + M4.2 扩 groupId + 1.11.0 扩 runNo）：代答留痕四字段
    // 恒在（未代答为 null）；runNo 恒在（旧行 NULL 投影缺省 1）；submittedAt/
    // acceptedAt 未落值经 wire 序列化丢键（undefined）——此处 running 未提交，不在场
    expect(Object.keys(rec).sort()).toEqual([
      'answerDecision', 'answerMessage', 'answeredAt', 'answeredBy',
      'createdAt', 'groupId', 'runNo', 'status', 'targetNodeId', 'taskId', 'title', 'updatedAt', 'workspaceName',
    ]);

    // 状态过滤
    const runningOnly = await callRpc(leader, RPC.task.list, { groupId, status: 'running' });
    expect((resPayload(runningOnly) as { tasks: Array<{ taskId: string }> }).tasks.map((t) => t.taskId)).toEqual([t2]);
    const pendingOnly = await callRpc(target, RPC.task.list, { groupId, status: 'pending' });
    expect((resPayload(pendingOnly) as { tasks: Array<{ taskId: string }> }).tasks.map((t) => t.taskId)).toEqual([t1]);

    // 缺省 groupId：leader 自己所在组（本组三条；不在别组）
    const mine = await callRpc(leader, RPC.task.list, {});
    expect((resPayload(mine) as { tasks: Array<{ taskId: string }> }).tasks.map((t) => t.taskId).sort()).toEqual([t1, t2, t3].sort());

    // 非本组成员查他人组 → forbidden；ghost 组 → not_found；坏 status → bad_request
    const byTargetOther = await callRpc(target, RPC.task.list, { groupId: otherGroupId });
    expect(errOf(byTargetOther).code).toBe('forbidden');
    const ghost = await callRpc(leader, RPC.task.list, { groupId: 'no-such-group' });
    expect(errOf(ghost).code).toBe('not_found');
    const badStatus = await callRpc(leader, RPC.task.list, { groupId, status: 'finished' });
    expect(errOf(badStatus).code).toBe('bad_request');

    // 无组节点 → 空列表（非错）
    const loner = await connect('list-loner');
    const empty = await callRpc(loner, RPC.task.list, {});
    expect(resPayload(empty)).toEqual({ tasks: [] });
    leader.ws.close(); target.ws.close(); other.ws.close(); loner.ws.close();
  });
});

// ────────────────────────────────────────────────────────────────────────────
// leader + 同组守卫矩阵
// ────────────────────────────────────────────────────────────────────────────

describe('leader + 同组守卫矩阵', () => {
  it('delegate：非 leader 成员/非成员调用 → forbidden；ghost 组 → not_found；目标非本组成员 → forbidden；坏载荷 → bad_request', async () => {
    const { leader, target, outsider, groupId } = await setupGroup('guard');
    const byTarget = await callRpc(target, RPC.task.delegate, delegateReq(groupId, target.nodeId));
    expect(errOf(byTarget).code).toBe('forbidden');
    const byOutsider = await callRpc(outsider, RPC.task.delegate, delegateReq(groupId, target.nodeId));
    expect(errOf(byOutsider).code).toBe('forbidden');
    const ghost = await callRpc(leader, RPC.task.delegate, delegateReq('no-such-group', target.nodeId));
    expect(errOf(ghost).code).toBe('not_found');
    const toOutsider = await callRpc(leader, RPC.task.delegate, delegateReq(groupId, outsider.nodeId));
    expect(errOf(toOutsider).code).toBe('forbidden');

    const bads: Array<{ name: string; payload: Record<string, unknown> }> = [
      { name: '缺 groupId', payload: delegateReq('', target.nodeId) },
      { name: '缺 targetNodeId', payload: delegateReq(groupId, '') },
      { name: '缺 workspaceName', payload: delegateReq(groupId, target.nodeId, { workspaceName: '' }) },
      { name: '超长 workspaceName（>128）', payload: delegateReq(groupId, target.nodeId, { workspaceName: 'w'.repeat(129) }) },
      { name: '缺 task', payload: { groupId, targetNodeId: target.nodeId, workspaceName: 'ws' } },
      { name: 'task 缺 title', payload: { groupId, targetNodeId: target.nodeId, workspaceName: 'ws', task: { prompt: 'p' } } },
      { name: 'title 超长（>128）', payload: delegateReq(groupId, target.nodeId, { title: 't'.repeat(129) }) },
      { name: 'prompt 为空', payload: delegateReq(groupId, target.nodeId, { prompt: '' }) },
      { name: 'prompt 超长（>16KB）', payload: delegateReq(groupId, target.nodeId, { prompt: 'p'.repeat(16 * 1024 + 1) }) },
      { name: 'agentSlug 超长（>64）', payload: delegateReq(groupId, target.nodeId, { agentSlug: 'a'.repeat(65) }) },
    ];
    for (const c of bads) {
      const res = await callRpc(leader, RPC.task.delegate, c.payload);
      expect(errOf(res).code, `用例：${c.name}`).toBe('bad_request');
    }
    leader.ws.close(); target.ws.close(); outsider.ws.close();
  });

  it('cancel：非 leader（成员/组外）→ forbidden；leader 可取消他人委派的任务（角色以当前 groups.leader 为准）', async () => {
    const { leader, target, outsider, groupId } = await setupGroup('cguard');
    const taskId = await delegateOk(leader, delegateReq(groupId, target.nodeId));
    const byTarget = await callRpc(target, RPC.task.cancel, { taskId });
    expect(errOf(byTarget).code).toBe('forbidden');
    const byOutsider = await callRpc(outsider, RPC.task.cancel, { taskId });
    expect(errOf(byOutsider).code).toBe('forbidden');
    expect(ledgerRow(taskId)?.status).toBe('pending');

    // 转移 leader 后新 leader 可取消（守卫以 groups.leader_node_id 单点判定）
    const joined = await callRpc(leader, RPC.group.invite, { groupId });
    await callRpc(outsider, RPC.group.join, { inviteCode: (resPayload(joined) as { inviteCode: string }).inviteCode });
    const transfer = await callRpc(leader, RPC.group.transfer, { groupId, toNodeId: outsider.nodeId });
    expect(transfer.kind === 'res' && transfer.ok).toBe(true);
    const byNewLeader = await callRpc(outsider, RPC.task.cancel, { taskId });
    expect(byNewLeader.kind === 'res' && byNewLeader.ok).toBe(true);
    expect(ledgerRow(taskId)?.status).toBe('cancelled');
    leader.ws.close(); target.ws.close(); outsider.ws.close();
  });
});

// ────────────────────────────────────────────────────────────────────────────
// 上报健壮性（未知 id / 伪造来源 / 异形载荷 / ok=false——账本不动、连接不炸）
// ────────────────────────────────────────────────────────────────────────────

describe('上报健壮性', () => {
  it('未知 taskId / 非目标节点伪造 / 异形载荷 / ok=false → 忽略；随后合法上报照常工作（连接未炸）', async () => {
    const { leader, target, outsider, groupId } = await setupGroup('rob');
    const taskId = await delegateOk(leader, delegateReq(groupId, target.nodeId));

    report(target.ws, 'bogus-task-id', { status: 'running' });
    report(outsider.ws, taskId, { status: 'done' }); // 伪造：outsider 非目标节点
    report(target.ws, taskId, { status: 'cancelled' }); // status 非上报枚举
    report(target.ws, taskId, {}); // 缺 status
    report(target.ws, taskId, { status: 'running', progress: { lastSeq: -1, excerpt: 'x' } }); // lastSeq 非法
    report(target.ws, taskId, { status: 'running' }, false); // ok=false
    await settle();

    expect(ledgerRow(taskId)).toMatchObject({ status: 'pending', session_id: null });
    expect(leader.inbox.filter((e) => e.kind === 'evt'
      && [EVT.taskProgress, EVT.taskCompleted, EVT.taskFailed, EVT.taskInterrupted].includes(e.method))).toHaveLength(0);

    // 连接不炸：合法上报照常受理
    report(target.ws, taskId, { status: 'running', sessionId: 'sess-ok', progress: { lastSeq: 2, excerpt: 'ok' } });
    const prog = await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskProgress);
    expect(prog.payload).toEqual({ taskId, sessionId: 'sess-ok', lastSeq: 2, excerpt: 'ok' });
    leader.ws.close(); target.ws.close(); outsider.ws.close();
  });

  it('RM2-7：excerpt="" 视同缺省受理——进度拍照转且 lastSeq 不丢，转发用占位（leader 恒见非空摘要）', async () => {
    const { leader, target, groupId } = await setupGroup('rmtree');
    const taskId = await delegateOk(leader, delegateReq(groupId, target.nodeId));

    report(target.ws, taskId, { status: 'running', sessionId: 'sess-x', progress: { lastSeq: 7, excerpt: '' } });
    const prog = await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskProgress);
    expect(prog.payload).toEqual({ taskId, sessionId: 'sess-x', lastSeq: 7, excerpt: '（无文本增量）' });
    expect(ledgerRow(taskId)).toMatchObject({ status: 'running', session_id: 'sess-x' });

    // progress 整段缺省同款占位（T10 目标侧恒非空双保险；hub 侧兜底一致）
    report(target.ws, taskId, { status: 'running', progress: { lastSeq: 9, excerpt: '' } });
    const beat = await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskProgress
      && (e.payload as { lastSeq: number }).lastSeq === 9);
    expect((beat.payload as { excerpt: string }).excerpt).toBe('（无文本增量）');
    leader.ws.close(); target.ws.close();
  });
});

// ────────────────────────────────────────────────────────────────────────────
// kind 透传（M2.1 T11b——目标侧 waiting-input 等待标注随进度拍直达 leader 推送面）
// ────────────────────────────────────────────────────────────────────────────

describe('task.report kind 透传（T11b）', () => {
  it('kind 合法值（waiting-input）透传——迁移拍与进度拍的 task.progress 载荷均含 kind', async () => {
    const { leader, target, groupId } = await setupGroup('delkind');
    const taskId = await delegateOk(leader, delegateReq(groupId, target.nodeId));
    // 迁移拍（pending→running）：kind 随转发
    report(target.ws, taskId, {
      status: 'running', sessionId: 'sess-k',
      progress: { lastSeq: 1, excerpt: '开始执行', kind: 'waiting-input' },
    });
    const prog = await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskProgress);
    expect(prog.payload).toEqual({
      taskId, sessionId: 'sess-k', lastSeq: 1, excerpt: '开始执行', kind: 'waiting-input',
    });
    // 进度拍（running→running 同态重复上报）：kind 同样透传（leader 看板等待态依据）
    report(target.ws, taskId, {
      status: 'running',
      progress: { lastSeq: 3, excerpt: '等待用户确认写入', kind: 'waiting-input' },
    });
    const beat = await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskProgress
      && (e.payload as { lastSeq: number }).lastSeq === 3);
    expect(beat.payload).toEqual({
      taskId, sessionId: 'sess-k', lastSeq: 3, excerpt: '等待用户确认写入', kind: 'waiting-input',
    });
    leader.ws.close(); target.ws.close();
  });

  it('kind 非法值丢弃不抛（先例 permissionTier）：task.progress 载荷不含 kind 键，其余字段完好', async () => {
    const { leader, target, groupId } = await setupGroup('delkbad');
    const taskId = await delegateOk(leader, delegateReq(groupId, target.nodeId));
    // 非法全集：未知串 / 非串值 / null——丢弃 ≠ 拒绝：进度拍照常受理转发
    const bads: unknown[] = ['running', 42, null];
    for (let i = 0; i < bads.length; i++) {
      const lastSeq = i + 2;
      report(target.ws, taskId, {
        status: 'running', sessionId: 'sess-b',
        progress: { lastSeq, excerpt: '进度正常', kind: bads[i] },
      });
      const prog = await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskProgress
        && (e.payload as { lastSeq: number }).lastSeq === lastSeq);
      expect(prog.payload, `非法值 ${JSON.stringify(bads[i])} 应丢弃而非拒绝`).toEqual({
        taskId, sessionId: 'sess-b', lastSeq, excerpt: '进度正常',
      });
      expect(prog.payload).not.toHaveProperty('kind');
    }
    // 账本照常回填（丢弃不伤受理语义）
    expect(ledgerRow(taskId)).toMatchObject({ status: 'running', session_id: 'sess-b' });
    leader.ws.close(); target.ws.close();
  });
});

// ────────────────────────────────────────────────────────────────────────────
// waiting 态触发（M3.1 §3.1——acceptReport 三规则 + 出边行为）
// ────────────────────────────────────────────────────────────────────────────

describe('waiting 态触发（acceptReport 三规则）', () => {
  it('规则一：running + kind=waiting-input → 迁移 waiting（审计「委派进入等待」+ 进度照转）；pending 直入 running 不落 waiting', async () => {
    const infoSpy = vi.spyOn(logger, 'info');
    try {
      const { leader, target, groupId } = await setupGroup('wt1');
      // pending → running 携带 kind：正常迁移到 running（waiting 只从 running 进）
      const tFirst = await delegateOk(leader, delegateReq(groupId, target.nodeId, { workspaceName: 'ws-wt-a' }));
      report(target.ws, tFirst, {
        status: 'running', sessionId: 'sess-wt-a',
        progress: { lastSeq: 1, excerpt: '开局即等', kind: 'waiting-input' },
      });
      await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskProgress
        && (e.payload as { taskId: string }).taskId === tFirst);
      expect(ledgerRow(tFirst)?.status).toBe('running');

      // running + kind → waiting
      report(target.ws, tFirst, {
        status: 'running', progress: { lastSeq: 3, excerpt: '等写授权', kind: 'waiting-input' },
      });
      const prog = await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskProgress
        && (e.payload as { taskId: string }).taskId === tFirst && (e.payload as { lastSeq: number }).lastSeq === 3);
      expect(prog.payload).toEqual({
        taskId: tFirst, sessionId: 'sess-wt-a', lastSeq: 3, excerpt: '等写授权', kind: 'waiting-input',
      });
      expect(ledgerRow(tFirst)?.status).toBe('waiting');
      expect(infoSpy.mock.calls.some(([msg, meta]) =>
        msg === '委派进入等待' && (meta as { taskId: string }).taskId === tFirst)).toBe(true);
      leader.ws.close(); target.ws.close();
    } finally {
      infoSpy.mockRestore();
    }
  });

  it('规则二：waiting + 同类 kind 上报 = 进度拍（账本不动、进度照转、无迁移审计）', async () => {
    const infoSpy = vi.spyOn(logger, 'info');
    try {
      const { leader, target, groupId } = await setupGroup('wt2');
      const taskId = await driveToWaiting(leader, target, groupId, 'wt2');
      const waitLogs = infoSpy.mock.calls.filter(([msg, meta]) =>
        (msg === '委派进入等待' || msg === '委派等待解除' || msg === '委派状态迁移')
        && (meta as { taskId: string }).taskId === taskId);

      report(target.ws, taskId, {
        status: 'running', progress: { lastSeq: 9, excerpt: '等待中拍进度', kind: 'waiting-input' },
      });
      const beat = await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskProgress
        && (e.payload as { taskId: string }).taskId === taskId && (e.payload as { lastSeq: number }).lastSeq === 9);
      expect(beat.payload).toEqual({
        taskId, sessionId: 'sess-wt2', lastSeq: 9, excerpt: '等待中拍进度', kind: 'waiting-input',
      });
      expect(ledgerRow(taskId)?.status).toBe('waiting');
      expect(infoSpy.mock.calls.filter(([msg, meta]) =>
        (msg === '委派进入等待' || msg === '委派等待解除' || msg === '委派状态迁移')
        && (meta as { taskId: string }).taskId === taskId)).toHaveLength(waitLogs.length);
      leader.ws.close(); target.ws.close();
    } finally {
      infoSpy.mockRestore();
    }
  });

  it('规则三：waiting + 无 kind 上报 → 迁回 running（审计「委派等待解除」）；此后 done 收（waiting→done 终态出边）', async () => {
    const infoSpy = vi.spyOn(logger, 'info');
    try {
      const { leader, target, groupId } = await setupGroup('wt3');
      const taskId = await driveToWaiting(leader, target, groupId, 'wt3');
      report(target.ws, taskId, { status: 'running', progress: { lastSeq: 10, excerpt: '继续跑' } });
      const prog = await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskProgress
        && (e.payload as { taskId: string }).taskId === taskId && (e.payload as { lastSeq: number }).lastSeq === 10);
      expect((prog.payload as { kind?: string }).kind).toBeUndefined();
      expect(ledgerRow(taskId)?.status).toBe('running');
      expect(infoSpy.mock.calls.some(([msg, meta]) =>
        msg === '委派等待解除' && (meta as { taskId: string }).taskId === taskId)).toBe(true);

      // 再入等待后直接 done：waiting→done 合法（迁移表出边）
      report(target.ws, taskId, { status: 'running', progress: { lastSeq: 11, excerpt: '又等', kind: 'waiting-input' } });
      await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskProgress
        && (e.payload as { taskId: string }).taskId === taskId && (e.payload as { lastSeq: number }).lastSeq === 11);
      expect(ledgerRow(taskId)?.status).toBe('waiting');
      report(target.ws, taskId, { status: 'done' });
      const done = await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskCompleted
        && (e.payload as { taskId: string }).taskId === taskId);
      expect(done.payload).toEqual({ taskId });
      expect(ledgerRow(taskId)?.status).toBe('done');
      leader.ws.close(); target.ws.close();
    } finally {
      infoSpy.mockRestore();
    }
  });

  it('worker 断开时 waiting → interrupted（onNodeOffline 卡死回收口径）', async () => {
    const { leader, target, groupId } = await setupGroup('wt4');
    const taskId = await driveToWaiting(leader, target, groupId, 'wt4');
    target.ws.close();
    const int = await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskInterrupted
      && (e.payload as { taskId: string }).taskId === taskId);
    expect(int.payload).toEqual({ taskId });
    expect(ledgerRow(taskId)?.status).toBe('interrupted');
    leader.ws.close();
  });

  it('task.list 支持 waiting 过滤', async () => {
    const { leader, target, groupId } = await setupGroup('wt5');
    const tWait = await driveToWaiting(leader, target, groupId, 'wt5');
    const tRun = await delegateOk(leader, delegateReq(groupId, target.nodeId, { workspaceName: 'ws-wt5-b' }));
    report(target.ws, tRun, { status: 'running', sessionId: 'sess-wt5-b' });
    await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskProgress
      && (e.payload as { taskId: string }).taskId === tRun);
    const waitingOnly = await callRpc(leader, RPC.task.list, { groupId, status: 'waiting' });
    expect(resPayload(waitingOnly)).toMatchObject({
      tasks: [{ taskId: tWait, status: 'waiting', answeredBy: null, answerDecision: null, answerMessage: null, answeredAt: null }],
    });
    const runningOnly = await callRpc(leader, RPC.task.list, { groupId, status: 'running' });
    expect((resPayload(runningOnly) as { tasks: Array<{ taskId: string }> }).tasks.map((t) => t.taskId)).toEqual([tRun]);
    leader.ws.close(); target.ws.close();
  });
});

// ────────────────────────────────────────────────────────────────────────────
// task.answer 远程代答（M3.1 §3.2 六步全路径）
// ────────────────────────────────────────────────────────────────────────────

describe('task.answer 远程代答', () => {
  it('approve 全链：转发载荷精确（message 透传）→ 决策四列落账（状态不动）→ task.answered 定向 leader 四字段 → 审计「委派已代答」', async () => {
    const infoSpy = vi.spyOn(logger, 'info');
    try {
      const { leader, target, outsider, groupId } = await setupGroup('ans1');
      const taskId = await driveToWaiting(leader, target, groupId, 'ans1');

      const resP = callRpc(leader, RPC.task.answer, { taskId, decision: 'approve', message: '准了，放开写' });
      await workerAnswer(target, { taskId, decision: 'approve', message: '准了，放开写' },
        { ok: true, payload: { disposition: 'granted', sessionId: 'sess-ans1' } });
      const res = await resP;
      expect(res.kind === 'res' && res.ok).toBe(true);
      expect(resPayload(res)).toEqual({ disposition: 'granted' });

      // 状态单源铁律：代答不迁移 waiting（worker 下一拍无 kind 才回 running）
      expect(ledgerRow(taskId)).toMatchObject({
        status: 'waiting',
        answered_by: leader.nodeId, answer_decision: 'approve',
        answer_message: '准了，放开写', session_id: 'sess-ans1',
      });
      expect(ledgerRow(taskId)?.answered_at).toBeGreaterThan(0);

      const evt = await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskAnswered);
      expect(evt.payload).toEqual({ taskId, decision: 'approve', by: leader.nodeId, disposition: 'granted' });
      // 定向：target/outsider 不收 task.answered
      await settle();
      expect(target.inbox.filter((e) => e.kind === 'evt' && e.method === EVT.taskAnswered)).toHaveLength(0);
      expect(outsider.inbox.filter((e) => e.kind === 'evt' && e.method === EVT.taskAnswered)).toHaveLength(0);

      expect(infoSpy.mock.calls.some(([msg, meta]) =>
        msg === '委派已代答' && (meta as { taskId: string }).taskId === taskId
        && (meta as { disposition: string }).disposition === 'granted')).toBe(true);

      // 语义闭环：worker 收到批准后下一拍无 kind → 回 running
      report(target.ws, taskId, { status: 'running', progress: { lastSeq: 20, excerpt: '原地重执行' } });
      await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskProgress
        && (e.payload as { taskId: string }).taskId === taskId && (e.payload as { lastSeq: number }).lastSeq === 20);
      expect(ledgerRow(taskId)?.status).toBe('running');
      leader.ws.close(); target.ws.close(); outsider.ws.close();
    } finally {
      infoSpy.mockRestore();
    }
  });

  it('deny 向：无 message 转发载荷不含该键；决策列 deny + message null', async () => {
    const { leader, target, groupId } = await setupGroup('ans2');
    const taskId = await driveToWaiting(leader, target, groupId, 'ans2');
    const resP = callRpc(leader, RPC.task.answer, { taskId, decision: 'deny' });
    await workerAnswer(target, { taskId, decision: 'deny' }, { ok: true, payload: { disposition: 'denied' } });
    const res = await resP;
    expect(resPayload(res)).toEqual({ disposition: 'denied' });
    expect(ledgerRow(taskId)).toMatchObject({
      status: 'waiting', answered_by: leader.nodeId,
      answer_decision: 'deny', answer_message: null,
    });
    const evt = await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskAnswered);
    expect(evt.payload).toEqual({ taskId, decision: 'deny', by: leader.nodeId, disposition: 'denied' });
    leader.ws.close(); target.ws.close();
  });

  it('错误码矩阵：not_found / not_waiting（message 含当前状态）/ forbidden（跨组 leader 与非 leader 同码）/ bad_request（缺 taskId / 坏 decision / message 超限）', async () => {
    const { leader, target, outsider, groupId } = await setupGroup('ans3');
    const taskId = await driveToWaiting(leader, target, groupId, 'ans3');
    // 跨组 leader：另建一组，其 leader 代答本组任务 → forbidden（同码防探测）
    const otherLeader = await connect('ans3-other-leader');
    await callRpc(otherLeader, RPC.group.create, { groupName: 'Team-ans3-other' });

    const ghost = await callRpc(leader, RPC.task.answer, { taskId: 'no-such-task', decision: 'approve' });
    expect(errOf(ghost).code).toBe('not_found');

    // not_waiting：running 态（未带 kind 上报）代答 → message 含当前状态
    const tRun = await delegateOk(leader, delegateReq(groupId, target.nodeId, { workspaceName: 'ws-ans3-b' }));
    report(target.ws, tRun, { status: 'running', sessionId: 's' });
    await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskProgress
      && (e.payload as { taskId: string }).taskId === tRun);
    const notWaiting = await callRpc(leader, RPC.task.answer, { taskId: tRun, decision: 'approve' });
    const nwErr = errOf(notWaiting);
    expect(nwErr.code).toBe('not_waiting');
    expect(nwErr.message).toContain('running');

    const byTarget = await callRpc(target, RPC.task.answer, { taskId, decision: 'approve' });
    expect(errOf(byTarget).code).toBe('forbidden');
    const byOutsider = await callRpc(outsider, RPC.task.answer, { taskId, decision: 'approve' });
    expect(errOf(byOutsider).code).toBe('forbidden');
    const byOtherLeader = await callRpc(otherLeader, RPC.task.answer, { taskId, decision: 'approve' });
    expect(errOf(byOtherLeader).code).toBe('forbidden');

    const bads: Array<{ name: string; payload: Record<string, unknown> }> = [
      { name: '缺 taskId', payload: { decision: 'approve' } },
      { name: '坏 decision', payload: { taskId, decision: 'maybe' } },
      { name: 'decision 非串', payload: { taskId, decision: 1 } },
      { name: 'message 超长（>512）', payload: { taskId, decision: 'approve', message: 'm'.repeat(513) } },
      { name: 'message 非串', payload: { taskId, decision: 'approve', message: 42 } },
    ];
    for (const c of bads) {
      const res = await callRpc(leader, RPC.task.answer, c.payload);
      expect(errOf(res).code, `用例：${c.name}`).toBe('bad_request');
    }
    // 全部错误路径账本不动
    expect(ledgerRow(taskId)).toMatchObject({
      status: 'waiting', answered_by: null, answer_decision: null, answer_message: null, answered_at: null,
    });
    leader.ws.close(); target.ws.close(); outsider.ws.close(); otherLeader.ws.close();
  });

  it('node_unsupported：worker peer 1.2.0 → 不转发（target 无 task.answer req），message 带 worker 版本', async () => {
    const { leader, groupId } = await setupGroup('ans4');
    const legacyTarget = await connect('ans4-legacy-target', '1.2.0');
    const invited = await callRpc(leader, RPC.group.invite, { groupId });
    await callRpc(legacyTarget, RPC.group.join, { inviteCode: (resPayload(invited) as { inviteCode: string }).inviteCode });

    const taskId = await delegateOk(leader, delegateReq(groupId, legacyTarget.nodeId, { workspaceName: 'ws-ans4' }));
    report(legacyTarget.ws, taskId, { status: 'running', sessionId: 'sess-ans4' });
    await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskProgress
      && (e.payload as { taskId: string }).taskId === taskId);
    report(legacyTarget.ws, taskId, { status: 'running', progress: { lastSeq: 2, excerpt: '等', kind: 'waiting-input' } });
    await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskProgress
      && (e.payload as { taskId: string }).taskId === taskId && (e.payload as { lastSeq: number }).lastSeq === 2);
    expect(ledgerRow(taskId)?.status).toBe('waiting');

    const res = await callRpc(leader, RPC.task.answer, { taskId, decision: 'approve' });
    const err = errOf(res);
    expect(err.code).toBe('node_unsupported');
    expect(err.message).toContain('1.2.0');
    await settle();
    expect(legacyTarget.inbox.filter((e) => e.kind === 'req' && e.method === RPC.task.answer)).toHaveLength(0);
    expect(ledgerRow(taskId)?.answered_at).toBeNull();
    leader.ws.close(); legacyTarget.ws.close();
  });

  it('node_offline：worker 断开（等待委派已自动迁 interrupted——onNodeOffline 口径）后账本回写 waiting 复现防御窗 → node_offline', async () => {
    const { leader, target, groupId } = await setupGroup('ans5');
    const taskId = await driveToWaiting(leader, target, groupId, 'ans5');
    target.ws.close();
    await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskInterrupted
      && (e.payload as { taskId: string }).taskId === taskId);
    expect(ledgerRow(taskId)?.status).toBe('interrupted');
    // 防御窗模拟：真实链路里 close 处理器同步迁移，此处回写 waiting 复现
    // 「状态未及迁移 + 注册表已摘」的竞态——node_offline 分支的可达路径
    db.prepare("UPDATE delegations SET status = 'waiting' WHERE task_id = ?").run(taskId);

    const res = await callRpc(leader, RPC.task.answer, { taskId, decision: 'approve' });
    expect(errOf(res).code).toBe('node_offline');
    expect(ledgerRow(taskId)?.answered_at).toBeNull();
    leader.ws.close();
  });

  it('answer_timeout（注入 100ms）：worker 收到转发不答 → answer_timeout 且决策列不动；迟到的重复应答静默忽略', async () => {
    const server2 = createHubServer({ db, identity, dataDir, answerForwardTimeoutMs: 100 });
    const base2 = await server2.listen(0, '127.0.0.1');
    const wsUrl2 = base2.replace(/^http/, 'ws') + '/ws';
    try {
      const connect2 = async (name: string): Promise<Client> => new Promise((resolve, reject) => {
        const cred = enrollNode(db, identity.enrollmentToken, name);
        if ('error' in cred) throw new Error('enroll 失败');
        const ws = new WebSocket(wsUrl2, { headers: { authorization: `Bearer ${cred.deviceToken}` } });
        const inbox: Envelope[] = [];
        const waiters: Array<{ match: (e: Envelope) => boolean; resolve: (e: Envelope) => void }> = [];
        ws.on('message', (data) => {
          const e = parseEnvelope(String(data));
          if (!e) return;
          inbox.push(e);
          const i = waiters.findIndex((w) => w.match(e));
          if (i >= 0) waiters.splice(i, 1)[0]!.resolve(e);
        });
        ws.on('open', () => ws.send(encodeEnvelope(makeRequest(RPC.hello, { protoVer: PROTOCOL_VERSION, nodeName: name }))));
        ws.on('error', reject);
        const next = (match: (e: Envelope) => boolean): Promise<Envelope> =>
          new Promise((res) => { const hit = inbox.find(match); if (hit) return res(hit); waiters.push({ match, resolve: res }); });
        void next((e) => e.kind === 'res' && e.method === RPC.hello).then((h) => {
          if (h.kind !== 'res' || !h.ok) reject(new Error('hello 失败'));
          else resolve({ ws, nodeId: cred.nodeId, inbox, next });
        });
      });
      const leader2 = await connect2('ans6-leader');
      const target2 = await connect2('ans6-target');
      const created = await callRpc(leader2, RPC.group.create, { groupName: 'Team-ans6' });
      const groupId2 = (resPayload(created) as { groupId: string }).groupId;
      const invited = await callRpc(leader2, RPC.group.invite, { groupId: groupId2 });
      await callRpc(target2, RPC.group.join, { inviteCode: (resPayload(invited) as { inviteCode: string }).inviteCode });

      const taskId = await driveToWaiting(leader2, target2, groupId2, 'ans6');
      const res = await callRpc(leader2, RPC.task.answer, { taskId, decision: 'approve' });
      expect(errOf(res).code).toBe('answer_timeout');
      // 账本不动，可重试
      expect(ledgerRow(taskId)).toMatchObject({ status: 'waiting', answered_at: null });
      // worker 恰收到一次转发
      const fwd = target2.inbox.find((e) => e.kind === 'req' && e.method === RPC.task.answer);
      expect(fwd).toBeDefined();
      expect(target2.inbox.filter((e) => e.kind === 'req' && e.method === RPC.task.answer)).toHaveLength(1);
      // 迟到应答：pending 已结算摘除，静默忽略（不炸连接）
      if (fwd?.kind === 'req') {
        target2.ws.send(encodeEnvelope({
          v: 1, kind: 'res', id: fwd.id, method: RPC.task.answer, ok: true, payload: { disposition: 'granted' },
        }));
      }
      await settle(150);
      expect(ledgerRow(taskId)?.answered_at).toBeNull();
      leader2.ws.close(); target2.ws.close();
    } finally {
      await server2.close();
    }
  });

  it('幂等：重复 answer 不拒——worker 自报 stale 时 res ok 且决策列记最新、审计与 task.answered 逐次', async () => {
    const infoSpy = vi.spyOn(logger, 'info');
    try {
      const { leader, target, groupId } = await setupGroup('ans7');
      const taskId = await driveToWaiting(leader, target, groupId, 'ans7');
      const seenForwards: string[] = [];

      const first = callRpc(leader, RPC.task.answer, { taskId, decision: 'approve', message: '第一次' });
      await workerAnswer(target, { taskId, decision: 'approve', message: '第一次' },
        { ok: true, payload: { disposition: 'granted' } }, seenForwards);
      expect(resPayload(await first)).toEqual({ disposition: 'granted' });
      const firstAt = ledgerRow(taskId)?.answered_at;

      // 第二次（不同决策）：worker 已无 pending 自报 stale
      const second = callRpc(leader, RPC.task.answer, { taskId, decision: 'deny', message: '第二次' });
      await workerAnswer(target, { taskId, decision: 'deny', message: '第二次' },
        { ok: true, payload: { disposition: 'stale' } }, seenForwards);
      const res2 = await second;
      expect(res2.kind === 'res' && res2.ok).toBe(true);
      expect(resPayload(res2)).toEqual({ disposition: 'stale' });

      // 决策列记最新（deny / 第二次 / answered_at 前移）
      expect(ledgerRow(taskId)).toMatchObject({
        status: 'waiting', answer_decision: 'deny', answer_message: '第二次',
      });
      expect(ledgerRow(taskId)?.answered_at).toBeGreaterThanOrEqual(firstAt ?? 0);

      const evts = leader.inbox.filter((e) => e.kind === 'evt' && e.method === EVT.taskAnswered);
      expect(evts).toHaveLength(2);
      expect(evts[0]?.payload).toEqual({ taskId, decision: 'approve', by: leader.nodeId, disposition: 'granted' });
      expect(evts[1]?.payload).toEqual({ taskId, decision: 'deny', by: leader.nodeId, disposition: 'stale' });
      expect(infoSpy.mock.calls.filter(([msg, meta]) =>
        msg === '委派已代答' && (meta as { taskId: string }).taskId === taskId)).toHaveLength(2);

      // 代答后 task.list 决策字段带真实值
      const listed = await callRpc(leader, RPC.task.list, { groupId, status: 'waiting' });
      expect(resPayload(listed)).toMatchObject({
        tasks: [{
          taskId, status: 'waiting', answeredBy: leader.nodeId,
          answerDecision: 'deny', answerMessage: '第二次',
        }],
      });
      leader.ws.close(); target.ws.close();
    } finally {
      infoSpy.mockRestore();
    }
  });

  it('worker 错误应答：未知错误码回 internal 兜底（view 模板）；决策列不动', async () => {
    const { leader, target, groupId } = await setupGroup('ans8');
    const taskId = await driveToWaiting(leader, target, groupId, 'ans8');
    const resP = callRpc(leader, RPC.task.answer, { taskId, decision: 'approve' });
    await workerAnswer(target, { taskId, decision: 'approve' },
      { ok: false, payload: { code: 'weird_code', message: '随便什么' } });
    const res = await resP;
    expect(errOf(res).code).toBe('internal');
    expect(ledgerRow(taskId)?.answered_at).toBeNull();
    leader.ws.close(); target.ws.close();
  });
});

// ────────────────────────────────────────────────────────────────────────────
// 审计日志（§6 审计链——logger 形态）
// ────────────────────────────────────────────────────────────────────────────

describe('审计日志', () => {
  it('delegate 受理 / 状态迁移 / 取消 / 离线拒派 / 非法迁移拒绝 均落审计', async () => {
    const infoSpy = vi.spyOn(logger, 'info');
    const warnSpy = vi.spyOn(logger, 'warn');
    try {
      const { leader, target, groupId } = await setupGroup('audit');
      const taskId = await delegateOk(leader, delegateReq(groupId, target.nodeId));
      expect(infoSpy.mock.calls.some(([msg, meta]) =>
        msg === '委派已受理' && (meta as { taskId: string }).taskId === taskId)).toBe(true);

      report(target.ws, taskId, { status: 'running', sessionId: 's' });
      await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskProgress);
      expect(infoSpy.mock.calls.some(([msg, meta]) =>
        msg === '委派状态迁移' && (meta as { taskId: string; from: string; to: string }).taskId === taskId
        && (meta as { from: string; to: string }).from === 'pending' && (meta as { from: string; to: string }).to === 'running')).toBe(true);

      report(target.ws, taskId, { status: 'running', progress: { lastSeq: 5, excerpt: 'b' } }); // 进度拍：无迁移日志
      await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskProgress
        && (e.payload as { lastSeq: number }).lastSeq === 5);
      // 按 taskId 收窄：上一用例收尾断连触发的迁移日志可能迟到落进本 spy 窗口
      const migrations = infoSpy.mock.calls.filter(([msg, meta]) =>
        msg === '委派状态迁移' && (meta as { taskId: string }).taskId === taskId);
      expect(migrations).toHaveLength(1);

      const cancelled = await delegateOk(leader, delegateReq(groupId, target.nodeId, { workspaceName: 'ws-a2' }));
      await callRpc(leader, RPC.task.cancel, { taskId: cancelled });
      expect(infoSpy.mock.calls.some(([msg, meta]) =>
        msg === '委派已取消' && (meta as { taskId: string }).taskId === cancelled)).toBe(true);

      report(target.ws, taskId, { status: 'done' }); // 合法
      await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskCompleted);
      report(target.ws, taskId, { status: 'running' }); // 终态非法迁移
      await settle();
      expect(warnSpy.mock.calls.some(([msg, meta]) =>
        msg === '委派上报被拒：非法状态迁移' && (meta as { taskId: string }).taskId === taskId)).toBe(true);

      // 离线拒派审计：断开目标 → 委派 → node_offline + 审计（裁定①）
      target.ws.close();
      await leader.next((e) => e.kind === 'evt' && e.method === EVT.nodeOffline
        && (e.payload as { nodeId: string }).nodeId === target.nodeId);
      const off = await callRpc(leader, RPC.task.delegate,
        delegateReq(groupId, target.nodeId, { workspaceName: 'ws-a3' }));
      expect(errOf(off).code).toBe('node_offline');
      expect(infoSpy.mock.calls.some(([msg, meta]) =>
        msg === '委派被拒：目标离线' && (meta as { groupId: string }).groupId === groupId)).toBe(true);
      leader.ws.close();
    } finally {
      infoSpy.mockRestore();
      warnSpy.mockRestore();
    }
  });
});

// ────────────────────────────────────────────────────────────────────────────
// db v10（1.11.0 任务生命周期 v2，spec §8.1）：delegations 三列 + 干预行表。
// schema 断言走顶部建库助手（openHubDatabase 已迁至 v10）；行映射经 task.list
// 真 wire 面（toRecord 模块私有——投影语义以消费端可见形状为准）。
// ────────────────────────────────────────────────────────────────────────────

describe('db v10 schema（任务生命周期 v2）', () => {
  it('v10 后 delegations 含 run_no/submitted_at/accepted_at；delegation_interventions 列集齐全 + 索引在场 + schema_version=13', () => {
    const delegCols = (db.prepare('PRAGMA table_info(delegations)').all() as Array<{ name: string }>).map((c) => c.name);
    expect(delegCols).toEqual(expect.arrayContaining(['run_no', 'submitted_at', 'accepted_at']));

    const ivCols = (db.prepare('PRAGMA table_info(delegation_interventions)').all() as Array<{ name: string }>).map((c) => c.name);
    expect(ivCols).toEqual([
      'id', 'delegation_id', 'run_no', 'kind', 'status', 'payload_json',
      'answer_json', 'answered_by', 'answered_at', 'created_at', 'updated_at',
    ]);

    const idx = db.prepare("SELECT name FROM sqlite_master WHERE type = 'index' AND name = 'idx_delegation_interventions_delegation'").get();
    expect(idx).toBeDefined();
    // schema_version = MIGRATIONS 条目数（v1/v2 各两表两条——非注释块号）：
    // 1.10.0 v9 后为 11（resources-unpublish 同款算法），1.11.0 v10 后为 12，1.16.0 v11 后为 13
    expect((db.prepare("SELECT value FROM hub_meta WHERE key = 'schema_version'").get() as { value: string }).value).toBe('13');
  });

  it('delegation_interventions 可插行；(delegation_id, status) 查询走专用索引（EXPLAIN QUERY PLAN）', () => {
    const now = Date.now();
    db.prepare(`INSERT INTO delegation_interventions
      (id, delegation_id, run_no, kind, status, payload_json, created_at, updated_at)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?)`)
      .run('iv-v10-1', 'task-v10-x', 2, 'tool_gate', 'pending', '{"tool":"bash"}', now, now);
    const row = db.prepare('SELECT * FROM delegation_interventions WHERE id = ?').get('iv-v10-1') as Record<string, unknown>;
    expect(row).toMatchObject({ delegation_id: 'task-v10-x', run_no: 2, kind: 'tool_gate', status: 'pending' });

    const plan = db.prepare('EXPLAIN QUERY PLAN SELECT id FROM delegation_interventions WHERE delegation_id = ? AND status = ?')
      .all('task-v10-x', 'pending') as Array<{ detail: string }>;
    expect(plan.some((p) => p.detail.includes('idx_delegation_interventions_delegation'))).toBe(true);
  });

  it('idx_delegations_session 在场（1.16.0 迁移块收口 1.15 既有缺口）：session.* 两源授权与干预锚的第一过滤键走它（EXPLAIN QUERY PLAN）', () => {
    const idx = db.prepare("SELECT name FROM sqlite_master WHERE type = 'index' AND name = 'idx_delegations_session'").get();
    expect(idx).toBeDefined();
    const plan = db.prepare('EXPLAIN QUERY PLAN SELECT task_id FROM delegations WHERE session_id = ? AND target_node_id = ?')
      .all('sess-any', 'node-any') as Array<{ detail: string }>;
    expect(plan.some((p) => p.detail.includes('idx_delegations_session'))).toBe(true);
  });

  it('行映射：旧行 run_no NULL → runNo=1；显式 run_no=3 与 submitted_at/accepted_at 经 task.list 透传', async () => {
    const { leader, target, groupId } = await setupGroup('v10map');
    const taskId = await delegateOk(leader, delegateReq(groupId, target.nodeId, { workspaceName: 'ws-v10' }));

    // 旧行形态：新委派 run_no NULL（列无缺省，INSERT 不落该列）→ 投影缺省 1
    expect(ledgerRow(taskId)?.run_no).toBeNull();
    const list1 = await callRpc(leader, RPC.task.list, { groupId, status: 'pending' });
    const rec1 = (resPayload(list1) as { tasks: Array<Record<string, unknown>> }).tasks.find((t) => t.taskId === taskId)!;
    expect(rec1.runNo).toBe(1);
    expect(rec1.submittedAt).toBeUndefined();
    expect(rec1.acceptedAt).toBeUndefined();

    // 显式值：提交/验收时刻透传（投影直传不加工）
    db.prepare('UPDATE delegations SET run_no = 3, submitted_at = 1000, accepted_at = 2000 WHERE task_id = ?').run(taskId);
    const list2 = await callRpc(leader, RPC.task.list, { groupId });
    const rec2 = (resPayload(list2) as { tasks: Array<Record<string, unknown>> }).tasks.find((t) => t.taskId === taskId)!;
    expect(rec2.runNo).toBe(3);
    expect(rec2.submittedAt).toBe(1000);
    expect(rec2.acceptedAt).toBe(2000);
    leader.ws.close(); target.ws.close();
  });

  it('幂等：当前库重复打开零迁移（schema_version 稳定 13，重复 ALTER 不炸）', () => {
    const dir2 = mkdtempSync(join(tmpdir(), 'momo-hub-v10-'));
    const first = openHubDatabase(dir2);
    const ver = (d: ReturnType<typeof openHubDatabase>) =>
      (d.prepare("SELECT value FROM hub_meta WHERE key = 'schema_version'").get() as { value: string }).value;
    expect(ver(first)).toBe('13');
    first.close();
    const second = openHubDatabase(dir2);
    expect(ver(second)).toBe('13');
    // 数据存活：干预表结构与索引重开后仍在
    expect((second.prepare('PRAGMA table_info(delegation_interventions)').all() as unknown[]).length).toBe(11);
    second.close();
  });
});

// ────────────────────────────────────────────────────────────────────────────
// 1.14.0 验收继续 + 结构化交付物（spec moo-studio 2026-11-18 §7）
// ────────────────────────────────────────────────────────────────────────────

/** 驱入 submitted（1.11 两段式：running → submitted 上报） */
async function driveToSubmitted(leader: Client, target: Client, groupId: string, pref: string): Promise<string> {
  const taskId = await delegateOk(leader, delegateReq(groupId, target.nodeId, { workspaceName: `ws-${pref}` }));
  report(target.ws, taskId, { status: 'running', sessionId: `sess-${pref}` });
  await settle(100);
  report(target.ws, taskId, { status: 'submitted', runNo: 1, reason: JSON.stringify({ summary: '摘要' }) });
  await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskSubmitted
    && (e.payload as { taskId: string }).taskId === taskId);
  expect(ledgerRow(taskId)?.status).toBe('submitted');
  return taskId;
}

describe('1.14.0 task.continue（验收继续）', () => {
  it('发起方继续 → 账本 submitted→running + run_no+1 + 定向 task.continued', async () => {
    const { leader, target, groupId } = await setupGroup('cont1');
    const taskId = await driveToSubmitted(leader, target, groupId, 'cont1');
    const res = await callRpc(leader, RPC.task.continue, { taskId, requirement: '按主题一写正文' });
    expect((resPayload(res) as { runNo: number }).runNo).toBe(2);
    expect(ledgerRow(taskId)?.status).toBe('running');
    const runNoRow = db.prepare('SELECT run_no FROM delegations WHERE task_id = ?').get(taskId) as { run_no: number };
    expect(runNoRow.run_no).toBe(2);
    const evt = await target.next((e) => e.kind === 'evt' && e.method === EVT.taskContinued);
    expect(evt.payload).toEqual({ taskId, runNo: 2, requirement: '按主题一写正文' });
  });

  it('非发起方 / 空白 requirement / 非 submitted → forbidden / bad_request / not_submitted', async () => {
    const { leader, target, outsider, groupId } = await setupGroup('cont2');
    const taskId = await driveToSubmitted(leader, target, groupId, 'cont2');
    expect(errOf(await callRpc(outsider, RPC.task.continue, { taskId, requirement: 'x' })).code).toBe('forbidden');
    expect(errOf(await callRpc(leader, RPC.task.continue, { taskId, requirement: '  ' })).code).toBe('bad_request');
    await callRpc(leader, RPC.task.continue, { taskId, requirement: '继续' });
    expect(errOf(await callRpc(leader, RPC.task.continue, { taskId, requirement: '再继续' })).code).toBe('not_submitted');
  });

  it('执行节点协议 <1.14 → peer_version_unsupported 且账本不动', async () => {
    const leader = await connect('cont3-leader');
    const target = await connect('cont3-target', '1.13.1');
    const created = await callRpc(leader, RPC.group.create, { groupName: 'Team-cont3' });
    const { groupId } = resPayload(created) as { groupId: string };
    const { inviteCode } = resPayload(await callRpc(leader, RPC.group.invite, { groupId })) as { inviteCode: string };
    await callRpc(target, RPC.group.join, { inviteCode });
    const taskId = await driveToSubmitted(leader, target, groupId, 'cont3');
    const res = await callRpc(leader, RPC.task.continue, { taskId, requirement: '继续' });
    expect(errOf(res).code).toBe('peer_version_unsupported');
    expect(ledgerRow(taskId)?.status).toBe('submitted');
  });

  it('task.report 携带 deliverable → task.submitted 事件原样透传（优先于 reason JSON）', async () => {
    const { leader, target, groupId } = await setupGroup('cont4');
    const taskId = await delegateOk(leader, delegateReq(groupId, target.nodeId, { workspaceName: 'ws-cont4' }));
    report(target.ws, taskId, { status: 'running' });
    await settle(100);
    const deliverable = { summary: '完整摘要', files: ['a.md'], artifacts: [{ label: 'x', value: 'y' }] };
    report(target.ws, taskId, { status: 'submitted', runNo: 1, reason: '{"summary":"截断"}', deliverable });
    const evt = await leader.next((e) => e.kind === 'evt' && e.method === EVT.taskSubmitted
      && (e.payload as { taskId: string }).taskId === taskId);
    expect((evt.payload as { deliverable: unknown }).deliverable).toEqual(deliverable);
  });
});
