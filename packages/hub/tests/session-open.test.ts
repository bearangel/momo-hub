// session.open hub 侧行为锁（1.16.0 远端会话步 3 直接新建，spec momo-studio
// docs/specs/2026-12-30-remote-session-step2-step3-design.md §3/§4.2）——
// 真 socket 多客户端（组长 L + 执行方 W + 旁观者 X）全真 wire 语义。锁定：
// open 转发（换 id + fromNodeId 置位 + 应答原样）与归属登记（子节点成功应答先写
// session_owners 再回调用方——随后紧接的 session.send 已能过授权）/ 失败不落行
//（目标错误 / 目标离线）/ 目标版本门（1.15 → node_unsupported，零转发）/
// 平行组 forbidden / 形状校验（SESSION_OPEN_* 三上限 + team 形状，零转发）/
// viewConsentOf 注入（目标关闭本组查看 → forbidden 零转发；未上报 → 照常）/
// 组清单 allowsView 投影（consent 内存态经 viewConsentOf 端口：在线带键、未上报与
// 离线省略键）。
import WebSocket from 'ws';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { openHubDatabase } from '../src/db';
import { ensureHubIdentity } from '../src/identity';
import { enrollNode } from '../src/auth';
import { createHubServer, type HubServer } from '../src/server';
import { SessionRouter } from '../src/session';
import { NodeRegistry } from '../src/registry';
import {
  EVT, PROTOCOL_VERSION, RPC, SESSION_OPEN_MEMBERS_MAX, SESSION_OPEN_TITLE_MAX, SESSION_OPEN_WORKSPACE_MAX,
  VIEW_WIRE, encodeEnvelope, makeRequest, parseEnvelope,
  type Envelope, type RequestEnvelope,
} from 'momo-hub-protocol';

const dataDir = mkdtempSync(join(tmpdir(), 'momo-hub-session-open-'));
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

function errOf(e: Envelope): { code: string; message: string; [k: string]: unknown } {
  if (e.kind !== 'res' || e.ok) throw new Error('预期错误响应');
  return e.payload as { code: string; message: string };
}

function reqPayload(e: Envelope): Record<string, unknown> {
  if (e.kind !== 'req') throw new Error('非 req 信封');
  return (e.payload ?? {}) as Record<string, unknown>;
}

/** 已消费的转发 req id（按目标连接计）：inbox 只增不减，同一方法多次转发时每个信封只交付一次。 */
const consumedFwdIds = new WeakMap<Client, Set<string>>();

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

/** 发起 session.open 并等目标收到转发 req（保留调用方原始信封供 id 比对）；
 *  hub 没转发就先应答了调用方 → 立刻失败（不挂超时）。 */
async function callAwaitOpen(caller: Client, target: Client, payload: unknown): Promise<{ env: RequestEnvelope; fwd: RequestEnvelope; res: Promise<Envelope> }> {
  const env = makeRequest(RPC.session.open, payload);
  caller.ws.send(encodeEnvelope(env));
  const res = caller.next((e) => e.kind === 'res' && e.id === env.id);
  const fwd = await Promise.race([
    awaitForwarded(target, RPC.session.open),
    res.then((r) => { throw new Error(`hub 未转发即应答调用方：${JSON.stringify(r.payload)}`); }),
  ]);
  return { env, fwd, res };
}

/** 目标节点按转发 req 的 id 回 res（wire 约定：id 关联）。 */
function replyTarget(target: Client, req: Envelope, ok: boolean, payload: unknown): void {
  if (req.kind !== 'req') throw new Error('非 req 信封');
  target.ws.send(encodeEnvelope({ v: 1, kind: 'res', id: req.id, method: req.method, ok, payload }));
}

const SESSION_METHODS: readonly string[] = Object.values(RPC.session);
const isSessionReq = (e: Envelope): boolean => e.kind === 'req' && SESSION_METHODS.includes(e.method);
const sessionReqs = (client: Client): Envelope[] => client.inbox.filter(isSessionReq);

/** 「请求泄漏到了目标」的哨兵错误（session.test.ts 同款）。 */
const LEAKED_TO_TARGET = { code: 'internal', message: '【测试哨兵】请求被 hub 转发到了目标节点' };

function autoRejectSessionReqs(target: Client): () => void {
  const onMessage = (data: WebSocket.RawData): void => {
    const e = parseEnvelope(String(data));
    if (e?.kind === 'req' && isSessionReq(e)) replyTarget(target, e, false, LEAKED_TO_TARGET);
  };
  target.ws.on('message', onMessage);
  return () => { target.ws.off('message', onMessage); };
}

const settle = (ms = 200): Promise<void> => new Promise((r) => setTimeout(r, ms));

/** 子节点对 session.open 的成功应答（B 任务的应答器形状；sessionId 按工作空间名派生便于断言）。 */
const openRes = (sessionId: string): Record<string, unknown> => ({
  session: { sessionId, title: '新会话', agents: [{ slug: 'dev', name: '开发', isLeader: true, modelName: null }] },
});

function ownerRows(sessionId: string): Array<Record<string, unknown>> {
  return db.prepare('SELECT * FROM session_owners WHERE session_id = ?').all(sessionId) as Array<Record<string, unknown>>;
}

function ownerRowCount(): number {
  return (db.prepare('SELECT COUNT(*) AS n FROM session_owners').get() as { n: number }).n;
}

// ── 夹具 ──

/** lf 组夹具（session.test.ts setupLfGroup 同款）：L（组长）建组，W 与旁观者 X 凭同一邀请码入组。 */
async function setupLfGroup(pref: string, workerProtoVer: string = PROTOCOL_VERSION): Promise<{ l: Client; w: Client; x: Client; groupId: string }> {
  const l = await connect(`${pref}-leader`);
  const w = await connect(`${pref}-worker`, workerProtoVer);
  const x = await connect(`${pref}-bystander`);
  const created = await callRpc(l, RPC.group.create, { groupName: `直接新建-${pref}` });
  const groupId = resPayload(created).groupId as string;
  const invite = await callRpc(l, RPC.group.invite, { groupId });
  const inviteCode = resPayload(invite).inviteCode as string;
  await callRpc(w, RPC.group.join, { inviteCode });
  await callRpc(x, RPC.group.join, { inviteCode });
  return { l, w, x, groupId };
}

/** 组长 peer 组夹具（session.test.ts setupPeerGroup 同款装置）。 */
async function setupPeerGroup(pref: string, members: string[]): Promise<{ groupId: string; clients: Client[] }> {
  const a = await connect(`${pref}-leader`);
  const created = await callRpc(a, RPC.group.create, { groupName: `直接新建-${pref}`, mode: 'peer', bindWorkspaceName: `${pref}-空间` });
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
// 转发与归属登记（§4.2）
// ────────────────────────────────────────────────────────────────────────────

describe('session.open 转发与归属登记', () => {
  it('组长 open → 转发给组员（换 id + fromNodeId 置位、其余原样）→ 组员回 { session } → 调用方同形应答；session_owners 落一行（owner=组长 / target=组员）', async () => {
    const { l, w, x, groupId } = await setupLfGroup('open-fwd');
    const req = { groupId, targetNodeId: w.nodeId, workspaceName: 'ws-open', target: { agentSlug: 'dev' } };

    const { env, fwd, res } = await callAwaitOpen(l, w, req);
    expect(fwd.kind).toBe('req');
    expect(fwd.method).toBe(RPC.session.open);
    expect(fwd.id).not.toBe(env.id); // 换 id 转发
    const fp = reqPayload(fwd);
    expect(fp.fromNodeId).toBe(l.nodeId); // hub 权威置位
    expect(fp.groupId).toBe(groupId);
    expect(fp.workspaceName).toBe('ws-open');
    expect(fp.target).toEqual({ agentSlug: 'dev' });
    // 定向：旁观者与发起方自己都不收转发
    expect(sessionReqs(x)).toHaveLength(0);
    expect(l.inbox.filter((e) => e.kind === 'req' && e.method === RPC.session.open)).toHaveLength(0);

    // 组员成功应答 → 调用方同形收到（回原始请求 id）
    replyTarget(w, fwd, true, openRes('sess-open-fwd'));
    const r = await res;
    expect(r.kind === 'res' && r.ok && r.id === env.id).toBe(true);
    expect(resPayload(r)).toEqual(openRes('sess-open-fwd'));

    // 归属行：应答送达调用方（await 返回）时已在库——res 由 handler 返回之后才写出，
    // 而落行在 handler 返回之前；「INSERT 早于应答写出」的精确锁在下方 viewConsentOf
    // 直驱用例（acceptSessionRes 结算返回即断言行在库，不经 settle 宽限）。
    const rows = ownerRows('sess-open-fwd');
    expect(rows).toHaveLength(1);
    expect(rows[0]).toMatchObject({
      session_id: 'sess-open-fwd',
      group_id: groupId,
      workspace_name: 'ws-open',
      owner_node_id: l.nodeId,
      target_node_id: w.nodeId,
    });
    l.ws.close(); w.ws.close(); x.ws.close();
  });

  it('随后组长的 session.send 到该会话 → 过授权（归属表源）、照常转发——「先写归属行再回应答」的下游保证', async () => {
    const { l, w, groupId } = await setupLfGroup('open-send');
    const { fwd, res } = await callAwaitOpen(l, w, { groupId, targetNodeId: w.nodeId, workspaceName: 'ws-send', target: { agentSlug: 'dev' } });
    replyTarget(w, fwd, true, openRes('sess-open-send'));
    expectOk(await res);

    // 该会话没有任何委派账本行——send 能转发出去只能走归属表源
    const send = await callAwaitOpenSend(l, w, 'sess-open-send');
    expect(reqPayload(send.fwd).fromNodeId).toBe(l.nodeId);
    replyTarget(w, send.fwd, true, { accepted: true, mode: 'turn' });
    expect(resPayload(await send.res)).toEqual({ accepted: true, mode: 'turn' });
    l.ws.close(); w.ws.close();
  });

  it('组员回失败（ok:false）→ 调用方拿到原错误（hub 不校验应答）、session_owners 零行', async () => {
    const before = ownerRowCount();
    const { l, w, groupId } = await setupLfGroup('open-fail');
    const { fwd, res } = await callAwaitOpen(l, w, { groupId, targetNodeId: w.nodeId, workspaceName: 'ws-fail', target: { agentSlug: 'dev' } });
    const targetErr = { code: 'not_found', message: '工作空间「ws-fail」不存在' };
    replyTarget(w, fwd, false, targetErr);
    const r = await res;
    expect(r.kind === 'res' && !r.ok).toBe(true);
    expect(errOf(r)).toEqual(targetErr);
    await settle();
    expect(ownerRowCount()).toBe(before);
    l.ws.close(); w.ws.close();
  });

  it('组员离线 → node_offline、session_owners 零行（失败应答不落行）', async () => {
    const before = ownerRowCount();
    const { l, w, x, groupId } = await setupLfGroup('open-offline');
    w.ws.close();
    await l.next((e) => e.kind === 'evt' && e.method === EVT.nodeOffline && (e.payload as { nodeId: string }).nodeId === w.nodeId);
    const e = errOf(await callRpc(l, RPC.session.open, { groupId, targetNodeId: w.nodeId, workspaceName: 'ws-off', target: { agentSlug: 'dev' } }));
    expect(e.code).toBe('node_offline');
    await settle();
    expect(ownerRowCount()).toBe(before);
    l.ws.close(); x.ws.close();
  });

  it('open 应答缺 sessionId → 调用方照常拿到 ok:true（原样透传）但零归属行——此后该会话的 session.* 授权会拒绝、主节点重新发起即可（现状锁，§4.2 应答异形只跳过登记并 warn）', async () => {
    const before = ownerRowCount();
    const { l, w, groupId } = await setupLfGroup('open-noid');
    const { fwd, res } = await callAwaitOpen(l, w, { groupId, targetNodeId: w.nodeId, workspaceName: 'ws-noid', target: { agentSlug: 'dev' } });
    const malformed = { session: { title: '新会话', agents: [] } }; // session 对象在、sessionId 键缺
    replyTarget(w, fwd, true, malformed);
    const r = await res;
    expect(r.kind === 'res' && r.ok).toBe(true);
    expect(resPayload(r)).toEqual(malformed);
    await settle();
    expect(ownerRowCount()).toBe(before);
    l.ws.close(); w.ws.close();
  });

  it('sessionId 撞车：目标回了一个已登记给其他工作组 / 所有者的 sessionId → 调用方拿 conflict、既有归属行原样保留；同 owner/target/group 重放同一 sessionId → 照常 ok（幂等一致）', async () => {
    // 第一组：L1-W1 真实 open 全链落 'sess-collide' 的归属行
    const a = await setupLfGroup('collide-a');
    const first = await callAwaitOpen(a.l, a.w, { groupId: a.groupId, targetNodeId: a.w.nodeId, workspaceName: 'ws-a', target: { agentSlug: 'dev' } });
    replyTarget(a.w, first.fwd, true, openRes('sess-collide'));
    expectOk(await first.res);
    const before = ownerRows('sess-collide');
    expect(before).toHaveLength(1);

    // 第二组：L2-W2，目标回同一个 sessionId → conflict（不覆盖首个所有者、调用方不误以为拿到会话）
    const b = await setupLfGroup('collide-b');
    const second = await callAwaitOpen(b.l, b.w, { groupId: b.groupId, targetNodeId: b.w.nodeId, workspaceName: 'ws-b', target: { agentSlug: 'dev' } });
    replyTarget(b.w, second.fwd, true, openRes('sess-collide'));
    const r = await second.res;
    expect(r.kind === 'res' && !r.ok).toBe(true);
    expect(errOf(r).code).toBe('conflict');
    expect(ownerRows('sess-collide')).toEqual(before);

    // 同组、同所有者、不同目标（W1 → x）：owner/group 相同但 target 不同 → 同样 conflict
    const third = await callAwaitOpen(a.l, a.x, { groupId: a.groupId, targetNodeId: a.x.nodeId, workspaceName: 'ws-a2', target: { agentSlug: 'dev' } });
    replyTarget(a.x, third.fwd, true, openRes('sess-collide'));
    expect(errOf(await third.res).code).toBe('conflict');
    expect(ownerRows('sess-collide')).toEqual(before);

    // 幂等一致对照：同 owner / target / group 重放同一 sessionId → 照常 ok（保留首个所有者）
    const replay = await callAwaitOpen(a.l, a.w, { groupId: a.groupId, targetNodeId: a.w.nodeId, workspaceName: 'ws-a', target: { agentSlug: 'dev' } });
    replyTarget(a.w, replay.fwd, true, openRes('sess-collide'));
    expectOk(await replay.res);
    expect(ownerRows('sess-collide')).toEqual(before);
    a.l.ws.close(); a.w.ws.close(); a.x.ws.close();
    b.l.ws.close(); b.w.ws.close(); b.x.ws.close();
  });

  it('组员 protoVer 1.15 → node_unsupported（message 含 1.15.0 与 1.16）且不转发（目标版本门：建会需 1.16 应答器）', async () => {
    const { l, w, x, groupId } = await setupLfGroup('open-old', '1.15.0');
    const stopAutoReject = autoRejectSessionReqs(w); // hub 若越过版本门，L 立刻拿到哨兵而不是 node_unsupported
    const e = errOf(await callRpc(l, RPC.session.open, { groupId, targetNodeId: w.nodeId, workspaceName: 'ws-old', target: { agentSlug: 'dev' } }));
    stopAutoReject();
    expect(e.code).toBe('node_unsupported');
    expect(e.message).toContain('1.15.0');
    expect(e.message).toContain('1.16');
    await settle();
    expect(sessionReqs(w)).toHaveLength(0);
    l.ws.close(); w.ws.close(); x.ws.close();
  });

  it('平行组 → forbidden（组长调也拒——mode 闸在组长判定之前），零转发', async () => {
    const { groupId, clients } = await setupPeerGroup('open-peer', ['b']);
    const [a, b] = clients as [Client, Client];
    const stopAutoReject = autoRejectSessionReqs(b);
    const byLeader = errOf(await callRpc(a, RPC.session.open, { groupId, targetNodeId: b.nodeId, workspaceName: 'peer-空间', target: { agentSlug: 'dev' } }));
    const byMember = errOf(await callRpc(b, RPC.session.open, { groupId, targetNodeId: a.nodeId, workspaceName: 'peer-空间-b', target: { agentSlug: 'dev' } }));
    stopAutoReject();
    expect(byLeader.code).toBe('forbidden');
    expect(byMember.code).toBe('forbidden');
    expect(byMember.message).toBe(byLeader.message); // 同码同文——不泄露角色差异
    await settle();
    expect(sessionReqs(a)).toHaveLength(0);
    expect(sessionReqs(b)).toHaveLength(0);
    a.ws.close(); b.ws.close();
  });

  it('ghost 组 → not_found（工作组不存在）', async () => {
    const { l, w } = await setupLfGroup('open-ghost');
    const e = errOf(await callRpc(l, RPC.session.open, { groupId: 'ghost-group', targetNodeId: w.nodeId, workspaceName: 'ws-g', target: { agentSlug: 'dev' } }));
    expect(e.code).toBe('not_found');
    l.ws.close(); w.ws.close();
  });
});

// ────────────────────────────────────────────────────────────────────────────
// 授权负向（归属源 + open 的组长 / 成员闸）——session.test.ts 的「两源互不串」只覆盖
// 账本源的方向反与第三方；本组补归属源的对应负向与退组收回、open 两道组闸的决定分支。
// ────────────────────────────────────────────────────────────────────────────

describe('授权负向（归属源 + open 组长 / 成员闸）', () => {
  it('归属源方向反：执行节点 W 调 session.send 到自己执行、L 拥有的会话 → forbidden；第三方 x → forbidden（同码同文、零转发）', async () => {
    const { l, w, x, groupId } = await setupLfGroup('ownrev');
    const { fwd, res } = await callAwaitOpen(l, w, { groupId, targetNodeId: w.nodeId, workspaceName: 'ws-ownrev', target: { agentSlug: 'dev' } });
    replyTarget(w, fwd, true, openRes('sess-ownrev'));
    expectOk(await res);
    const sendReq = (sessionId: string): Record<string, unknown> =>
      ({ targetNodeId: w.nodeId, sessionId, body: 'hi', clientMessageId: 'c-ownrev' });

    // 正向对照：所有者 L 照常转发并拿到应答（证明下方拒绝来自授权而不是链路）
    const s = await callAwaitOpenSend(l, w, 'sess-ownrev');
    replyTarget(w, s.fwd, true, { accepted: true, mode: 'turn' });
    expect(resPayload(await s.res)).toEqual({ accepted: true, mode: 'turn' });
    const reqsBefore = sessionReqs(w).length;

    // 执行节点 W 自己调（方向反）→ forbidden——归属源同样只认登记的发起方
    const stopAutoReject = autoRejectSessionReqs(w);
    const byW = errOf(await callRpc(w, RPC.session.send, sendReq('sess-ownrev')));
    expect(byW.code).toBe('forbidden');
    expect(byW.message).toBe('仅该会话所属委派的发起方可访问');
    // 第三方 x 调 → forbidden（同码同文）
    const byX = errOf(await callRpc(x, RPC.session.send, sendReq('sess-ownrev')));
    expect(byX.code).toBe('forbidden');
    expect(byX.message).toBe(byW.message);
    stopAutoReject();
    await settle();
    expect(sessionReqs(w)).toHaveLength(reqsBefore); // 拒绝发生在转发之前
    l.ws.close(); w.ws.close(); x.ws.close();
  });

  it('归属源退组收回：组长（所有者）transfer 后退组，调 session.send → forbidden——归属行留作历史 ≠ 授权留作历史', async () => {
    const { l, w, x, groupId } = await setupLfGroup('ownleave');
    const { fwd, res } = await callAwaitOpen(l, w, { groupId, targetNodeId: w.nodeId, workspaceName: 'ws-ownleave', target: { agentSlug: 'dev' } });
    replyTarget(w, fwd, true, openRes('sess-ownleave'));
    expectOk(await res);
    const sendRoundTrip = async (): Promise<void> => {
      const s = await callAwaitOpenSend(l, w, 'sess-ownleave');
      replyTarget(w, s.fwd, true, { accepted: true, mode: 'turn' });
      expect(resPayload(await s.res)).toEqual({ accepted: true, mode: 'turn' });
    };
    await sendRoundTrip(); // 对照：退组前照常
    const reqsBefore = sessionReqs(w).length; // open 转发 + 对照 send 各一条

    expectOk(await callRpc(l, RPC.group.transfer, { groupId, toNodeId: w.nodeId })); // 多成员组组长须先转移
    expectOk(await callRpc(l, RPC.group.leave, { groupId }));
    const stopAutoReject = autoRejectSessionReqs(w);
    const denied = errOf(await callRpc(l, RPC.session.send, { targetNodeId: w.nodeId, sessionId: 'sess-ownleave', body: 'hi', clientMessageId: 'c-ownleave-2' }));
    stopAutoReject();
    expect(denied.code).toBe('forbidden');
    expect(denied.message).toBe('仅该会话所属委派的发起方可访问');
    // 归属行仍在（留作历史），但授权已随成员关系收回
    expect(ownerRows('sess-ownleave')).toHaveLength(1);
    await settle();
    expect(sessionReqs(w)).toHaveLength(reqsBefore); // 拒绝发生在转发之前
    l.ws.close(); w.ws.close(); x.ws.close();
  });

  it('open 组长闸：非组长的组员 W 调 session.open → forbidden、零转发（组长判定是决定分支）', async () => {
    const { l, w, x, groupId } = await setupLfGroup('openleader');
    const stopAutoReject = autoRejectSessionReqs(x);
    // 目标用另一名组员 x（自指目标会先撞 M9 的 bad_request——组长闸本条用自己的专测）
    const e = errOf(await callRpc(w, RPC.session.open, { groupId, targetNodeId: x.nodeId, workspaceName: 'ws-openleader', target: { agentSlug: 'dev' } }));
    stopAutoReject();
    expect(e.code).toBe('forbidden');
    expect(e.message).toBe('仅组长（leader）可新建远端会话');
    await settle();
    expect(sessionReqs(x)).toHaveLength(0);
    l.ws.close(); w.ws.close(); x.ws.close();
  });

  it('open 自指：组长对自己 open → bad_request「目标节点不能是调用方自己」、零转发（形状层早拒，先于组与角色判定）', async () => {
    const { l, w, groupId } = await setupLfGroup('openself');
    const stopAutoReject = autoRejectSessionReqs(w);
    const e = errOf(await callRpc(l, RPC.session.open, { groupId, targetNodeId: l.nodeId, workspaceName: 'ws-openself', target: { agentSlug: 'dev' } }));
    stopAutoReject();
    expect(e.code).toBe('bad_request');
    expect(e.message).toBe('目标节点不能是调用方自己');
    await settle();
    expect(sessionReqs(w)).toHaveLength(0);
    expect(ownerRows('sess-openself')).toHaveLength(0);
    l.ws.close(); w.ws.close();
  });

  it('open 成员闸：组长发起但 targetNodeId 不在该组（已连接的组外节点 y）→ forbidden、零转发（双方 isMember 是决定分支）', async () => {
    const { l, w, x, groupId } = await setupLfGroup('openmember');
    const y = await connect('openmember-outsider'); // 已注册已连接、从未入组
    const stopAutoReject = autoRejectSessionReqs(y);
    const e = errOf(await callRpc(l, RPC.session.open, { groupId, targetNodeId: y.nodeId, workspaceName: 'ws-openmember', target: { agentSlug: 'dev' } }));
    stopAutoReject();
    expect(e.code).toBe('forbidden');
    expect(e.message).toBe('组长与目标节点须同为组成员');
    await settle();
    expect(sessionReqs(y)).toHaveLength(0);
    l.ws.close(); w.ws.close(); x.ws.close(); y.ws.close();
  });
});

/** session.send 往返（上一用例复用；独立函数避免与 open 的转发消费表混在一起）。 */
async function callAwaitOpenSend(caller: Client, target: Client, sessionId: string): Promise<{ fwd: RequestEnvelope; res: Promise<Envelope> }> {
  const env = makeRequest(RPC.session.send, { targetNodeId: target.nodeId, sessionId, body: '你好', clientMessageId: 'c-open-send' });
  caller.ws.send(encodeEnvelope(env));
  const res = caller.next((e) => e.kind === 'res' && e.id === env.id);
  const fwd = await Promise.race([
    awaitForwarded(target, RPC.session.send),
    res.then((r) => { throw new Error(`hub 未转发即应答调用方：${JSON.stringify(r.payload)}`); }),
  ]);
  return { fwd, res };
}

function expectOk(e: Envelope): void {
  expect(e.kind === 'res' && e.ok, JSON.stringify(e.payload)).toBe(true);
}

// ────────────────────────────────────────────────────────────────────────────
// 形状校验（§4.2：上限常量 + team 形状；bad_request 零转发）
// ────────────────────────────────────────────────────────────────────────────

describe('session.open 形状校验', () => {
  it('members 9 人 / 两个队长 / workspaceName 256 字符 / title 201 字符 / agentSlug 空 / 双形态同场 → bad_request，零转发；边界对照（title 200、members 8 恰一队长）照常转发', async () => {
    const { l, w, groupId } = await setupLfGroup('open-shape');
    const base = { groupId, targetNodeId: w.nodeId, workspaceName: 'ws-shape' };
    const mkMember = (name: string, isLeader = false): { name: string; isLeader: boolean } => ({ name, isLeader });
    const eight = [mkMember('a', true), ...Array.from({ length: 7 }, (_, i) => mkMember(`m${i}`))];
    const bads: Array<{ name: string; payload: unknown }> = [
      { name: 'members 9 人', payload: { ...base, target: { team: { members: [...eight, mkMember('over')] } } } },
      { name: 'members 0 人', payload: { ...base, target: { team: { members: [] } } } },
      { name: '两个队长', payload: { ...base, target: { team: { members: [mkMember('a', true), mkMember('b', true), mkMember('c')] } } } },
      { name: '零队长', payload: { ...base, target: { team: { members: [mkMember('a'), mkMember('b')] } } } },
      { name: '成员名空串', payload: { ...base, target: { team: { members: [mkMember('', true)] } } } },
      { name: 'isLeader 非布尔', payload: { ...base, target: { team: { members: [{ name: 'a', isLeader: 'yes' }] } } } },
      { name: 'members 非数组', payload: { ...base, target: { team: { members: 'a' } } } },
      { name: `workspaceName ${SESSION_OPEN_WORKSPACE_MAX + 1} 字符`, payload: { ...base, workspaceName: 'w'.repeat(SESSION_OPEN_WORKSPACE_MAX + 1), target: { agentSlug: 'dev' } } },
      { name: 'workspaceName 空串', payload: { ...base, workspaceName: '', target: { agentSlug: 'dev' } } },
      { name: `title ${SESSION_OPEN_TITLE_MAX + 1} 字符`, payload: { ...base, title: 't'.repeat(SESSION_OPEN_TITLE_MAX + 1), target: { agentSlug: 'dev' } } },
      { name: 'title 空串', payload: { ...base, title: '', target: { agentSlug: 'dev' } } },
      { name: 'agentSlug 空串', payload: { ...base, target: { agentSlug: '' } } },
      { name: 'agentSlug 非字符串', payload: { ...base, target: { agentSlug: 123 } } },
      { name: '双形态同场', payload: { ...base, target: { agentSlug: 'dev', team: { members: [mkMember('a', true)] } } } },
      { name: 'target 缺失', payload: { ...base } },
      { name: 'target 非对象', payload: { ...base, target: 'dev' } },
      { name: 'groupId 缺失', payload: { targetNodeId: w.nodeId, workspaceName: 'ws', target: { agentSlug: 'dev' } } },
      { name: 'groupId 129 字符', payload: { ...base, groupId: 'g'.repeat(129), target: { agentSlug: 'dev' } } },
      { name: 'targetNodeId 缺失', payload: { groupId, workspaceName: 'ws', target: { agentSlug: 'dev' } } },
      { name: 'targetNodeId 超长（65）', payload: { ...base, targetNodeId: 'n'.repeat(65), target: { agentSlug: 'dev' } } },
      { name: '载荷缺省', payload: undefined },
    ];
    const stopAutoReject = autoRejectSessionReqs(w);
    for (const b of bads) {
      const r = await callRpc(l, RPC.session.open, b.payload);
      expect(errOf(r).code, `用例：${b.name}`).toBe('bad_request');
    }
    stopAutoReject();
    await settle();
    expect(sessionReqs(w)).toHaveLength(0);

    // 边界对照：恰好等于上限的值照常进转发路径
    const okTitle = await callAwaitOpen(l, w, { ...base, title: 't'.repeat(SESSION_OPEN_TITLE_MAX), target: { agentSlug: 'dev' } });
    replyTarget(w, okTitle.fwd, true, openRes('sess-shape-title'));
    expectOk(await okTitle.res);
    const okTeam = await callAwaitOpen(l, w, { ...base, workspaceName: 'w'.repeat(SESSION_OPEN_WORKSPACE_MAX), target: { team: { members: eight } } });
    replyTarget(w, okTeam.fwd, true, openRes('sess-shape-team'));
    expectOk(await okTeam.res);
    // 团队形态的转发载荷原样（成员名单不被 hub 改写）
    expect(reqPayload(okTeam.fwd).target).toEqual({ team: { members: eight } });
    await settle();
    expect(ownerRows('sess-shape-title')).toHaveLength(1);
    expect(ownerRows('sess-shape-team')).toHaveLength(1);
    expect(SESSION_OPEN_MEMBERS_MAX).toBe(8); // 协议常量与本文件用例的锚定值一致
    l.ws.close(); w.ws.close();
  });
});

// ────────────────────────────────────────────────────────────────────────────
// viewConsentOf 注入（§3/§4.2：目标关闭本组查看 → 不白跑一趟子节点）
// 直接驱动 SessionRouter（注入端口在构造选项上，服务器装配面用同一端口——consentOf
// 的内存态面由下方 allowsView 用例覆盖）
// ────────────────────────────────────────────────────────────────────────────

describe('viewConsentOf 注入（直接驱动 SessionRouter，真库 + 桩 socket）', () => {
  /** 目标节点的桩连接（session.test.ts stubTarget 同款）。 */
  function stubTarget(nodeId: string): { registry: NodeRegistry; sent: RequestEnvelope[] } {
    const sent: RequestEnvelope[] = [];
    const ws = {
      send: (raw: string, cb?: (err?: Error) => void) => { sent.push(parseEnvelope(raw) as RequestEnvelope); cb?.(undefined); },
    } as unknown as WebSocket;
    const registry = new NodeRegistry();
    registry.add({ nodeId, nodeName: 'stub-target', ws, alive: true, peerProtoVer: PROTOCOL_VERSION });
    return { registry, sent };
  }

  it('viewConsentOf(target) === false → forbidden（message 说明原因）、零转发；返回 undefined（未上报）→ 照常转发并落归属行', async () => {
    const { l, w, x, groupId } = await setupLfGroup('consent');
    const { registry, sent } = stubTarget(w.nodeId);
    const ctx = { db, registry, nodeId: l.nodeId };
    const req = { groupId, targetNodeId: w.nodeId, workspaceName: 'ws-consent', target: { agentSlug: 'dev' } };

    const denied = new SessionRouter(db, registry, { viewConsentOf: (id) => (id === w.nodeId ? false : undefined) });
    const out = await denied.handleSession(ctx, RPC.session.open, req);
    expect(out).toMatchObject({ ok: false, error: { code: 'forbidden', message: '目标节点已关闭本组查看，无法在其上新建远端会话' } });
    expect(sent).toHaveLength(0); // 不白跑一趟子节点
    expect(ownerRows('sess-consent')).toHaveLength(0);

    // 对照：同一组、目标未上报（undefined）→ 照常转发；子节点成功应答后归属行照落
    const allowed = new SessionRouter(db, registry, { viewConsentOf: () => undefined });
    const pending = allowed.handleSession(ctx, RPC.session.open, req);
    expect(sent).toHaveLength(1);
    const fwd = sent[0]!;
    expect(fwd.method).toBe(RPC.session.open);
    expect(reqPayload(fwd).fromNodeId).toBe(l.nodeId);
    // 桩目标按转发 id 回成功应答（session.test.ts 直接驱动同款：res 走 acceptSessionRes 对账）；
    // await 返回后归属行已在库——落行早于 handler 返回（结算返回后、应答写出前）的直接锁。
    allowed.acceptSessionRes(w.nodeId, { v: 1, kind: 'res', id: fwd.id, method: RPC.session.open, ok: true, payload: openRes('sess-consent') });
    expect(await pending).toMatchObject({ ok: true, payload: openRes('sess-consent') });
    expect(ownerRows('sess-consent')).toHaveLength(1);
    l.ws.close(); w.ws.close(); x.ws.close();
  });
});

// ────────────────────────────────────────────────────────────────────────────
// 组清单 allowsView 投影（§3：consent 内存态经 viewConsentOf 端口——在线带键、
// 未上报与离线省略键）
// ────────────────────────────────────────────────────────────────────────────

describe('组清单 allowsView 投影', () => {
  it('在线成员上报 view.consent false → allowsView:false；改报 true → true；未上报的成员省略键；离线后省略键', async () => {
    const { l, w, x, groupId } = await setupLfGroup('allows');
    const memberOf = async (who: Client): Promise<Record<string, unknown>> => {
      const list = resPayload(await callRpc(l, RPC.group.list, {})) as { groups: Array<{ groupId: string; members: Array<Record<string, unknown>> }> };
      const g = list.groups.find((it) => it.groupId === groupId)!;
      return g.members.find((m) => m.nodeId === who.nodeId)!;
    };

    // 未上报：省略键（旧形状零变化）
    expect((await memberOf(w)).allowsView).toBeUndefined();
    expect((await memberOf(l)).allowsView).toBeUndefined();

    // 上报 false → allowsView:false；l 未上报仍省略键
    expectOk(await callRpc(w, VIEW_WIRE.consent, { allowed: false }));
    expect((await memberOf(w)).allowsView).toBe(false);
    expect((await memberOf(l)).allowsView).toBeUndefined();

    // 改报 true → allowsView:true
    expectOk(await callRpc(w, VIEW_WIRE.consent, { allowed: true }));
    expect((await memberOf(w)).allowsView).toBe(true);

    // 离线后：开关随断连清除 → 省略键（且 online false）
    w.ws.close();
    await l.next((e) => e.kind === 'evt' && e.method === EVT.nodeOffline && (e.payload as { nodeId: string }).nodeId === w.nodeId);
    const after = await memberOf(w);
    expect(after.online).toBe(false);
    expect(after.allowsView).toBeUndefined();
    l.ws.close(); x.ws.close();
  });
});
