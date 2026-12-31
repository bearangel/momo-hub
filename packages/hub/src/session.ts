// hub 远端会话转发层（协议 1.16.0，spec momo-studio
// docs/specs/2026-12-27-remote-session-hub-1.15-design.md §5 与
// docs/specs/2026-12-30-remote-session-step2-step3-design.md §3/§4.2）——
// session.send / stop / events 三方法定向透传（步 1）+ session.open 转发建会与
// intervene / interventions / answer 三方法本地落账（1.16.0 步 2 请求转发 + 步 3 直接新建）。
// 形状照 remote-view.ts。
//
// ▲ wire 约定（协议单源在协议包 src/session.ts 的 SESSION_RPC，本注释为 hub 侧执行语义）：
// 1) 调用方（主节点）→ hub → 目标节点（子节点）：hub 以 req 信封「原 method + 新 id」转发
//    （send / stop / events / open 四个转发方法），载荷 = 客户端载荷原样 + fromNodeId
//    （hub 权威置位，覆盖客户端携带的同名键——目标节点据此核对会话归属，§4.3）；调用方的
//    原始请求挂起，目标以 res 信封回（id=转发 id 关联）。intervene / interventions / answer
//    三个干预方法在 hub 本地处理、不转发不挂起（§4.2）。
// 2) 结算原样（hub 不校验应答，§5.4）：{ ok: env.ok, payload: env.payload }。唯一例外是
//    session.open 成功应答要从载荷里取 sessionId 登记归属行（不改写应答本身）；迟到 / 重复 /
//    来源非该转发目标的 res 一律静默忽略（不结算、不炸连接）。
// 3) 授权两源（§4.2）：① 步 1 的委派账本（delegations.session_id + 发起方 + 双方同组，
//    原样保留）；② 1.16.0 的归属表（session_owners.session_id + owner + 双方同组）——
//    直接新建的会话没有账本行，第二源给它同一语义（「只有创建者能操作」）。不看委派状态、
//    不看组模式；发起方或目标任一方退组、组解散即收回（行留作历史 ≠ 授权留作历史）。
//    不命中一律 forbidden 同码同文——不区分「会话不存在 / 不是你的 / 目标不对 / 已退组」，
//    不泄露会话是否存在。干预三方法方向相反：调用方须是会话的执行节点或发起方（按方法），
//    intervene 另须 payload.ownerNodeId 等于登记的发起方。
// 4) 挂起项结算只有一个出口 settlePending（源码形态锁：摘表与回结算在源码里各只一处），调用点恰
//    五个：目标 res 对账 / 超时（events 缺省 30 秒、send·stop·open 缺省 15 秒 → internal「目标节点
//    响应超时」）/ sendTo 判离线（node_offline，不占超时窗）/ 节点断开·目标（node_offline）/
//    节点断开·调用方（同样结算并丢弃结果——res 写向的是已断开的那条 socket，不泄漏给同 nodeId
//    重连后的另一条连接）。session.open 成功应答时结算挂起项后在应答写出前落行（微任务）：
//    INSERT 早于应答与任何节点的下一条消息——主节点拿到应答后紧接着的 session.send 已能过授权。
// 5) 版本两道闸、两个码（§5.3）：调用方 minor < 该方法门槛由分发层守卫回 unsupported_method
//    （协议包 METHOD_REQUIRED_MINOR；session.* 不进 LEADER_ONLY_METHODS——与 task.steer 同例，
//    权限锚在本 handler 的授权 SQL / 组与角色校验）；目标连接 minor < 门槛由转发前的目标版本门回
//    node_unsupported（照 delegations.handleAnswer 对目标 worker 的复核写法），不转发。
//    intervene 另有第三道——所有者侧版本门：所有者在线且 minor < 16 即 node_unsupported 不落行
//    不发事件（先例 delegations.handleIntervene 的 originKnowsIntervention——1.15 的所有者读不懂
//    session.intervention 事件，落了行回 delivered:true 也只会被旧所有者整包忽略、请求被静默吞掉；
//    所有者离线不拦——落 pending 行等重连对账，与 task 干预的离线容忍同语义）。
// 6) 日志（§5.6）：授权失败 / 目标版本不足 / 超时 / 离线结算各一条 warn，字段只带 method /
//    callerNodeId / targetNodeId / sessionId（目标版本不足那条另带 targetProtoVer、intervene 的
//    所有者版本门那条另带 ownerProtoVer——都是连接 hello 上报的协议版本，非敏感）；干预三方法
//    的 forbidden 拒绝各一条 warn，字段恰 method / callerNodeId / sessionId（不带载荷）——
//    不带正文与事件载荷；成功路径不记（归属行登记记 info，同 delegations「干预已落行」先例）。
import { randomUUID } from 'node:crypto';
import type Database from 'better-sqlite3';
import {
  EVT, METHOD_REQUIRED_MINOR, RPC, SESSION_RPC_REQUIRED_MINOR,
  SESSION_OPEN_MEMBERS_MAX, SESSION_OPEN_TITLE_MAX, SESSION_OPEN_WORKSPACE_MAX,
  SESSION_CONTROL_FORWARD_TIMEOUT_MS, SESSION_EVENTS_FORWARD_TIMEOUT_MS, SESSION_EVENTS_PAGE_MAX, SESSION_SEND_BODY_MAX,
  minorOf,
  type GroupMode, type EventEnvelope, type InterventionAnswer, type InterventionKind, type InterventionRecord,
  type InterventionRequest, type InterventionStatus, type ResponseEnvelope, type RpcErrorPayload,
} from 'momo-hub-protocol';
import type { NodeRegistry } from './registry';
import { isMember, type GroupHandlerContext, type RpcOutcome } from './groups';
import { INTERVENTION_ID_MAX, parseIntervention, parseInterventionAnswer } from './delegations';
import { logger } from './logger';

const err = (code: RpcErrorPayload['code'], message: string): RpcErrorPayload => ({ code, message });

/** 载荷字段长度上界（§5.2）：targetNodeId 64 / sessionId 128 / clientMessageId 128（字符数；
 *  studio 生成的是 UUID，上界只是 hub 自己的载荷卫生——子节点对非 UUID 的值会换成随机 id）。
 *  groupId 同界（组 id 也是 hub 侧 UUID，open 的早拒绝只做载荷卫生——真实存在性由 handleOpen 查表）。 */
const TARGET_NODE_ID_MAX = 64;
const SESSION_ID_MAX = 128;
const CLIENT_MESSAGE_ID_MAX = 128;
const GROUP_ID_MAX = 128;

/** session.open 团队目标成员名的字符上界（1..64）——与 DelegationTeamMember.name 同语义同界
 *  （name = agent 定义名，M5.3 §5.1 口径；hub 侧载荷卫生，子节点解析不到名单里的名字回 not_found）。
 *  agentSlug 同界（delegations.ts SLUG_MAX 口径——slug 是 agent 定义名的 kebab 形态）。 */
const OPEN_MEMBER_NAME_MAX = 64;
const OPEN_SLUG_MAX = 64;

/** 授权 SQL（§5.2 / §4.2 两源；设计稿的带编号占位符改等价匿名 ?——better-sqlite3 的位置数组
 *  绑定不认带编号占位符）：源① 委派账本——会话精确匹配该委派 + 调用方是该委派的发起方 + 双方
 *  仍是该委派所在组的成员（步 1 原样保留）；源② 归属表——会话精确匹配该归属行 + 调用方是该
 *  会话登记的所有者 + 双方仍是该归属组组的成员（1.16.0 直接新建）。两源按 UNION 合并取一行；
 *  参数依次为 sessionId、targetNodeId、调用方 nodeId（两支各绑定一遍）；不看委派状态与组模式。 */
const AUTHORIZED_SQL = `
  SELECT 1 FROM delegations d
  WHERE d.session_id = ? AND d.target_node_id = ? AND d.by_node_id = ?
    AND EXISTS (SELECT 1 FROM group_members m WHERE m.group_id = d.group_id AND m.node_id = d.by_node_id)
    AND EXISTS (SELECT 1 FROM group_members m WHERE m.group_id = d.group_id AND m.node_id = d.target_node_id)
  UNION ALL
  SELECT 1 FROM session_owners o
  WHERE o.session_id = ? AND o.owner_node_id = ? AND o.target_node_id = ?
    AND EXISTS (SELECT 1 FROM group_members m WHERE m.group_id = o.group_id AND m.node_id = o.owner_node_id)
    AND EXISTS (SELECT 1 FROM group_members m WHERE m.group_id = o.group_id AND m.node_id = o.target_node_id)
  LIMIT 1
`;

/** 干预三方法的会话锚（§4.2 两源授权共用）：该会话的两端（账本 by/target 或归属表 owner/target）
 *  此刻都仍是该组组成员，且调用方是两端之一（(by OR target) 命中）。行带两端 id，三个方法按
 *  各自方向再判——intervene：调用方 = 执行节点（target）且 ownerNodeId = 登记的发起方；
 *  answer：调用方 = 所有者；interventions：任一端皆可。不命中一律 forbidden 同码同文。
 *  参数依次为 sessionId、调用方 nodeId、调用方 nodeId（两支各绑定一遍）。
 *  同会话可能命中多行（同一 sessionId 挂了多条委派 / 又有归属行）——LIMIT 1 必须配
 *  ORDER BY created_at, anchor_id 才取行确定（anchor_id 各支取表内主键：task_id / session_id，
 *  两支内部唯一；同毫秒撞 created_at 时按 anchor_id 字典序取行——生产侧两者都是 UUID，
 *  先后取决于具体 id 的字典序，关键是取行成为数据（created_at + id）的确定函数，
 *  不再由 UNION 的分支顺序决定）。 */
const INTERVENTION_ANCHOR_SQL = `
  SELECT group_id, owner_node_id, target_node_id FROM (
    SELECT d.group_id AS group_id, d.by_node_id AS owner_node_id, d.target_node_id AS target_node_id,
           d.created_at AS created_at, d.task_id AS anchor_id
    FROM delegations d
    WHERE d.session_id = ? AND (d.by_node_id = ? OR d.target_node_id = ?)
      AND EXISTS (SELECT 1 FROM group_members m WHERE m.group_id = d.group_id AND m.node_id = d.by_node_id)
      AND EXISTS (SELECT 1 FROM group_members m WHERE m.group_id = d.group_id AND m.node_id = d.target_node_id)
    UNION ALL
    SELECT o.group_id, o.owner_node_id, o.target_node_id, o.created_at, o.session_id
    FROM session_owners o
    WHERE o.session_id = ? AND (o.owner_node_id = ? OR o.target_node_id = ?)
      AND EXISTS (SELECT 1 FROM group_members m WHERE m.group_id = o.group_id AND m.node_id = o.owner_node_id)
      AND EXISTS (SELECT 1 FROM group_members m WHERE m.group_id = o.group_id AND m.node_id = o.target_node_id)
  ) ORDER BY created_at ASC, anchor_id ASC LIMIT 1
`;

function isRecord(x: unknown): x is Record<string, unknown> {
  return typeof x === 'object' && x !== null && !Array.isArray(x);
}

/** 非空且有界字符串（§5.2「非空字符串且有长度上界」）；其余形态一律返回 null。 */
function boundedStr(raw: unknown, max: number): string | null {
  return typeof raw === 'string' && raw.length > 0 && raw.length <= max ? raw : null;
}

function isSafeIntegerAtLeast(raw: unknown, min: number): raw is number {
  return typeof raw === 'number' && Number.isSafeInteger(raw) && raw >= min;
}

/**
 * 载荷形状校验（§5.2，按方法分三档）：通用两键 targetNodeId（1..64）/ sessionId（1..128）；
 * send 另要 body 为字符串且 UTF-8 ≤ SESSION_SEND_BODY_MAX、clientMessageId 为 1..128 字符的字符串；
 * events 另要 afterSeq（缺省 0）为非负安全整数、limit 为 [1, SESSION_EVENTS_PAGE_MAX] 内的整数；
 * stop 无附加项。未知字段容忍（minor 向前兼容纪律——groupId 等原样透传，不参与授权：
 * 授权锚是账本行 / 归属行，不信任载荷自报的组）。open / intervene / interventions / answer
 * 四方法在 handleSession 里先分流给各自 handler，不走本校验。
 */
function parseSessionPayload(
  method: string,
  payload: unknown,
): { ok: true; targetNodeId: string; sessionId: string; payload: Record<string, unknown> } | { ok: false; message: string } {
  if (!isRecord(payload)) return { ok: false, message: '载荷必须是对象' };
  const targetNodeId = boundedStr(payload.targetNodeId, TARGET_NODE_ID_MAX);
  if (targetNodeId === null) return { ok: false, message: `targetNodeId 缺失或超长（1-${TARGET_NODE_ID_MAX} 字符）` };
  const sessionId = boundedStr(payload.sessionId, SESSION_ID_MAX);
  if (sessionId === null) return { ok: false, message: `sessionId 缺失或超长（1-${SESSION_ID_MAX} 字符）` };
  switch (method) {
    case RPC.session.send:
      if (typeof payload.body !== 'string' || Buffer.byteLength(payload.body, 'utf8') > SESSION_SEND_BODY_MAX) {
        return { ok: false, message: `body 必须是字符串且 UTF-8 不超过 ${SESSION_SEND_BODY_MAX} 字节` };
      }
      if (boundedStr(payload.clientMessageId, CLIENT_MESSAGE_ID_MAX) === null) {
        return { ok: false, message: `clientMessageId 缺失或超长（1-${CLIENT_MESSAGE_ID_MAX} 字符）` };
      }
      return { ok: true, targetNodeId, sessionId, payload };
    case RPC.session.stop:
      return { ok: true, targetNodeId, sessionId, payload };
    case RPC.session.events:
      if (payload.afterSeq !== undefined && !isSafeIntegerAtLeast(payload.afterSeq, 0)) {
        return { ok: false, message: 'afterSeq 必须是非负整数' };
      }
      if (!isSafeIntegerAtLeast(payload.limit, 1) || payload.limit > SESSION_EVENTS_PAGE_MAX) {
        return { ok: false, message: `limit 必须是 1-${SESSION_EVENTS_PAGE_MAX} 的整数` };
      }
      return { ok: true, targetNodeId, sessionId, payload };
    default:
      return { ok: false, message: `未知的会话方法：${method}` };
  }
}

/**
 * session.open 请求形状校验（§4.2，上限常量三件 + 目标形状）：groupId 非空且 ≤128 字符、
 * targetNodeId 1..64、workspaceName 1..SESSION_OPEN_WORKSPACE_MAX、title? 1..SESSION_OPEN_TITLE_MAX、
 * target = { agentSlug: 1..64 } 或 { team: { members: 1..SESSION_OPEN_MEMBERS_MAX、恰一个
 * 队长、每项 name 1..64 非空 + isLeader 布尔 } }（两形态互斥，同场整包拒——沿
 * parseDelegationTask 的 team/agentSlug 互斥口径）。载荷原样透传（白名单校验不重建——
 * 子节点有自己的形状校验，hub 只做早拒绝省一趟转发）。
 */
function parseOpenPayload(
  payload: unknown,
): { ok: true; groupId: string; targetNodeId: string; workspaceName: string; payload: Record<string, unknown> } | { ok: false; message: string } {
  if (!isRecord(payload)) return { ok: false, message: '载荷必须是对象' };
  const groupId = boundedStr(payload.groupId, GROUP_ID_MAX);
  if (groupId === null) return { ok: false, message: `groupId 缺失或超长（1-${GROUP_ID_MAX} 字符）` };
  const targetNodeId = boundedStr(payload.targetNodeId, TARGET_NODE_ID_MAX);
  if (targetNodeId === null) return { ok: false, message: `targetNodeId 缺失或超长（1-${TARGET_NODE_ID_MAX} 字符）` };
  const workspaceName = boundedStr(payload.workspaceName, SESSION_OPEN_WORKSPACE_MAX);
  if (workspaceName === null) {
    return { ok: false, message: `workspaceName 缺失或超长（1-${SESSION_OPEN_WORKSPACE_MAX} 字符）` };
  }
  if (payload.title !== undefined && boundedStr(payload.title, SESSION_OPEN_TITLE_MAX) === null) {
    return { ok: false, message: `title 缺失非法或超长（1-${SESSION_OPEN_TITLE_MAX} 字符）` };
  }
  const target = payload.target;
  if (!isRecord(target)) return { ok: false, message: 'target 缺失或不是对象' };
  const hasAgent = target.agentSlug !== undefined;
  const hasTeam = target.team !== undefined;
  if (hasAgent === hasTeam) return { ok: false, message: 'target 必须是 { agentSlug } 或 { team: { members } } 二选一' };
  if (hasAgent) {
    if (boundedStr(target.agentSlug, OPEN_SLUG_MAX) === null) {
      return { ok: false, message: `target.agentSlug 缺失非法或超长（1-${OPEN_SLUG_MAX} 字符）` };
    }
    return { ok: true, groupId, targetNodeId, workspaceName, payload };
  }
  const team = target.team;
  if (!isRecord(team) || !Array.isArray(team.members)) return { ok: false, message: 'target.team.members 必须是数组' };
  if (team.members.length < 1 || team.members.length > SESSION_OPEN_MEMBERS_MAX) {
    return { ok: false, message: `target.team.members 必须是 1-${SESSION_OPEN_MEMBERS_MAX} 人` };
  }
  let leaders = 0;
  for (const m of team.members) {
    if (!isRecord(m)) return { ok: false, message: 'target.team.members 每项必须是对象' };
    if (boundedStr(m.name, OPEN_MEMBER_NAME_MAX) === null) {
      return { ok: false, message: `target.team.members[].name 缺失非法或超长（1-${OPEN_MEMBER_NAME_MAX} 字符）` };
    }
    if (typeof m.isLeader !== 'boolean') return { ok: false, message: 'target.team.members[].isLeader 必须为布尔' };
    if (m.isLeader) leaders++;
  }
  if (leaders !== 1) return { ok: false, message: 'target.team.members 必须恰有一个队长（isLeader=true）' };
  return { ok: true, groupId, targetNodeId, workspaceName, payload };
}

/** 目标 res → 调用方结算（§5.4：hub 不校验应答，原样回调用方；错误载荷的 {code, message}
 *  形状由目标节点（studio 子节点的应答器）保证）。 */
function resToOutcome(res: ResponseEnvelope): RpcOutcome {
  return res.ok
    ? { ok: true, payload: res.payload }
    : { ok: false, error: res.payload as RpcErrorPayload };
}

/** 事件投递的有界等待（干预三方法 §4.2）：sendTo 的回调要对端 socket 冲刷才回——所有者正慢速
 *  接收时，intervene / answer 的 RPC 应答会被拖过客户端的请求超时（1.15 的 forward() 特意不与
 *  sendTo 的冲刷耦合，本地落账的三方法同语义不耦合）。与 1.5 秒定时器 race：超时按已发送报
 *  （信封已交给 socket 发送缓冲；行已落账 / 已置 answered，真正的送达由重连对账兜底——
 *  intervene 的 pending 行等所有者 session.interventions 拉取，answer 的行等执行节点
 *  session.intervene 幂等重投取答案）。1.15.0 的 studio 请求超时（events 90s / send·stop 75s）
 *  恒高于本值。 */
const SEND_DEADLINE_MS = 1500;
function sendWithDeadline(registry: NodeRegistry, nodeId: string, env: EventEnvelope): Promise<'sent' | 'offline'> {
  let clear: (() => void) | undefined;
  const deadline = new Promise<'sent'>((resolve) => {
    const timer = setTimeout(() => resolve('sent'), SEND_DEADLINE_MS);
    timer.unref?.();
    clear = () => clearTimeout(timer);
  });
  return Promise.race([registry.sendTo(nodeId, env), deadline]).finally(() => clear?.());
}

interface PendingSession {
  id: string;
  method: string;
  callerNodeId: string;
  targetNodeId: string;
  sessionId: string;
  settle: (outcome: RpcOutcome) => void;
  timer: NodeJS.Timeout;
}

/** 构造选项：forwardTimeoutMs = 转发超时测试注入（server.ts sessionForwardTimeoutMs 透传，
 *  注入值同时覆盖 events 与 send/stop/open 三类超时）；viewConsentOf = 「允许本组查看」
 *  开关的读端口（1.16.0 §3——hub 内存态开关 RemoteViewRouter.consents，不落表不加列；
 *  返回 undefined = 该节点未上报过，照常放行；false = 已显式关闭，open 直接 forbidden）。 */
export interface SessionRouterOpts {
  forwardTimeoutMs?: number;
  viewConsentOf?: (nodeId: string) => boolean | undefined;
}

// ────────────────────────────────────────────────────────────────────────────
// 会话干预（1.16.0 §4.2：行投影与事件载荷）
// ────────────────────────────────────────────────────────────────────────────

/** session.intervention 事件载荷（协议包只登记了事件名；载荷接口按本实现落在 hub 侧，
 *  studio 侧目前自行声明载荷类型）。 */
export interface SessionInterventionEvent { sessionId: string; intervention: InterventionRequest }

/** session.interventionAnswered 事件载荷（同上：所有者代答后 first-wins 落账的回执）。 */
export interface SessionInterventionAnsweredEvent {
  sessionId: string;
  interventionId: string;
  answer: InterventionAnswer;
  answeredBy: string;
}

/** session_interventions 行（db v11；无 run_no/delegation_id 专属列——runNo 存 payload_json）。 */
interface SessionInterventionRow {
  id: string;
  session_id: string;
  kind: string;
  status: string;
  payload_json: string;
  answer_json: string | null;
  answered_by: string | null;
  answered_at: number | null;
  created_at: number;
  updated_at: number;
}

/** session_interventions 行 → InterventionRecord 投影（delegations.toInterventionRecord 的
 *  会话版：无 run_no / delegation_id 专属列，runNo 随内容字段一起存 payload_json，投影时
 *  合并还原）。answer 三列只在 first_wins 原子落行时写入，pending 行不带
 *  answer/answeredBy/answeredAt。payload_json/answer_json 均为 hub 自己序列化的 JSON，
 *  parse 不设防（库层事实）。 */
function toSessionInterventionRecord(r: SessionInterventionRow): InterventionRecord {
  const content = JSON.parse(r.payload_json) as {
    runNo: number;
    title: string;
    prompt: string;
    payload?: Record<string, unknown>;
    options?: InterventionRequest['options'];
    deadlineAt?: number;
  };
  const rec: InterventionRecord = {
    interventionId: r.id,
    runNo: content.runNo,
    kind: r.kind as InterventionKind,
    title: content.title,
    prompt: content.prompt,
    status: r.status as InterventionStatus,
    createdAt: r.created_at,
  };
  if (content.payload !== undefined) rec.payload = content.payload;
  if (content.options !== undefined) rec.options = content.options;
  if (content.deadlineAt !== undefined) rec.deadlineAt = content.deadlineAt;
  if (r.answer_json !== null) rec.answer = JSON.parse(r.answer_json) as InterventionAnswer;
  if (r.answered_by !== null) rec.answeredBy = r.answered_by;
  if (r.answered_at !== null) rec.answeredAt = r.answered_at;
  return rec;
}

export class SessionRouter {
  /** 挂起转发表：转发 id → 在途请求（目标 res 按 id 对账，view / 代答回执同模式）。 */
  private pendingById = new Map<string, PendingSession>();

  constructor(
    private readonly db: Database.Database,
    private readonly registry: NodeRegistry,
    private readonly opts: SessionRouterOpts = {},
  ) {}

  /**
   * session.* 七方法统一入口（非 leader-only：调用方 minor 门槛由分发层守卫校验；权限锚在
   * 各 handler——send/stop/events 走授权 SQL，open 走组与角色校验，干预三方法走会话锚）。
   * 转发类（send/stop/events/open）：载荷形状（bad_request）→ 授权（forbidden）→ 目标版本门
   * （node_unsupported，不转发）→ 定向转发（sendTo 判离线即回 node_offline，不占超时窗）→
   * 目标 res 原样透传。干预类（intervene/interventions/answer）：hub 本地处理、不转发不挂起。
   */
  handleSession(ctx: GroupHandlerContext, method: string, payload: unknown): Promise<RpcOutcome> {
    if (method === RPC.session.open) return this.handleOpen(ctx, payload);
    if (method === RPC.session.intervene) return this.handleIntervene(ctx, payload);
    if (method === RPC.session.interventions) {
      return Promise.resolve(this.handleListInterventions(ctx, payload));
    }
    if (method === RPC.session.answer) return this.handleAnswer(ctx, payload);
    const parsed = parseSessionPayload(method, payload);
    if (!parsed.ok) return Promise.resolve({ ok: false, error: err('bad_request', parsed.message) });
    const callerNodeId = ctx.nodeId;
    const { targetNodeId, sessionId } = parsed;
    if (!this.isAuthorized(sessionId, targetNodeId, callerNodeId)) {
      logger.warn('会话访问被拒：非该会话所属委派的发起方，或双方已不同组', { method, callerNodeId, targetNodeId, sessionId });
      return Promise.resolve({ ok: false, error: err('forbidden', '仅该会话所属委派的发起方可访问') });
    }
    const gate = this.targetGateError(method, callerNodeId, targetNodeId, sessionId);
    if (gate) return Promise.resolve({ ok: false, error: gate });
    return this.forward(callerNodeId, targetNodeId, method, sessionId, parsed.payload);
  }

  /** 授权 SQL（§5.2 / §4.2 两源）：参数依次为 sessionId、targetNodeId、调用方 nodeId（两支各一遍）。 */
  private isAuthorized(sessionId: string, targetNodeId: string, callerNodeId: string): boolean {
    return this.db.prepare(AUTHORIZED_SQL).get(sessionId, targetNodeId, callerNodeId, sessionId, callerNodeId, targetNodeId) !== undefined;
  }

  /** 干预三方法的会话锚（两源）：返回行带两端 id；查无（会话不存在 / 调用方不是两端 /
   *  任一方已退组）返回 undefined——由调用方回 forbidden 同码同文。 */
  private interventionAnchor(
    sessionId: string,
    callerNodeId: string,
  ): { group_id: string; owner_node_id: string; target_node_id: string } | undefined {
    return this.db.prepare(INTERVENTION_ANCHOR_SQL).get(sessionId, callerNodeId, callerNodeId, sessionId, callerNodeId, callerNodeId) as
      | { group_id: string; owner_node_id: string; target_node_id: string }
      | undefined;
  }

  /** 目标版本门（§5.3，照 delegations.handleAnswer 对目标 worker 的复核写法）：目标连接的协议
   *  minor 低于该方法的门槛即回 node_unsupported——不转发。目标离线（注册表查无）不在本门
   *  处理，交由转发路径回 node_offline（离线语义优先）。 */
  private targetGateError(method: string, callerNodeId: string, targetNodeId: string, sessionId: string): RpcErrorPayload | null {
    const targetConn = this.registry.get(targetNodeId);
    if (!targetConn) return null;
    const requiredMinor = METHOD_REQUIRED_MINOR[method] ?? SESSION_RPC_REQUIRED_MINOR;
    const targetMinor = minorOf(targetConn.peerProtoVer);
    if (targetMinor === null || targetMinor < requiredMinor) {
      // targetProtoVer = 目标连接 hello 上报的协议版本（排障用，非敏感）——只有这一条 warn 带
      logger.warn('会话转发被拒：目标节点协议过旧', { method, callerNodeId, targetNodeId, sessionId, targetProtoVer: targetConn.peerProtoVer });
      return err('node_unsupported', `目标节点协议版本 ${targetConn.peerProtoVer} 过低（需 1.${requiredMinor} 及以上），无法访问远端会话`);
    }
    return null;
  }

  /** 目标 res 对账（上行 res 信封，id=转发 id）：挂起项存在且来源是该转发目标才结算；
   *  迟到 / 重复 / 伪造来源 → 静默忽略。open / intervene / interventions / answer 四方法
   *  名经 isSessionRpcMethod 也会分到本对账口——open 之外三个不挂起、无对账项，天然落到
   *  「未知 id 静默忽略」（无害：伪造 / 迟到的 res 本就不该结算）。 */
  acceptSessionRes(fromNodeId: string, res: ResponseEnvelope): void {
    const pending = this.pendingById.get(res.id);
    if (!pending) return;
    if (fromNodeId !== pending.targetNodeId) return;
    this.settlePending(pending, resToOutcome(res));
  }

  /** 节点断开清理（与 mirror / delegations / view 的离线钩子同门）：目标为该节点的挂起项立即以
   *  node_offline 结算（不悬到超时）；调用方为该节点的挂起项同样结算并丢弃结果。 */
  onNodeOffline(nodeId: string): void {
    for (const p of [...this.pendingById.values()]) {
      if (p.targetNodeId === nodeId) {
        logger.warn('会话转发离线结算：目标节点断开', { method: p.method, callerNodeId: p.callerNodeId, targetNodeId: p.targetNodeId, sessionId: p.sessionId });
        this.settlePending(p, { ok: false, error: err('node_offline', '目标节点在处理期间离线') });
      } else if (p.callerNodeId === nodeId) {
        logger.warn('会话转发离线结算：请求方断开', { method: p.method, callerNodeId: p.callerNodeId, targetNodeId: p.targetNodeId, sessionId: p.sessionId });
        this.settlePending(p, { ok: false, error: err('node_offline', '请求方已断开') });
      }
    }
  }

  /** 定向转发并挂起等待目标 res：req 信封原 method + 新 id，载荷 = 客户端载荷 + fromNodeId
   *  （hub 权威置位——展开顺序保证覆盖客户端携带值）；sendTo 判离线即回 node_offline（不占
   *  超时窗）；超时 internal 兜底结算。 */
  private forward(
    callerNodeId: string,
    targetNodeId: string,
    method: string,
    sessionId: string,
    payload: Record<string, unknown>,
  ): Promise<RpcOutcome> {
    const id = randomUUID();
    return new Promise<RpcOutcome>((resolve) => {
      const timer = setTimeout(() => {
        // 超时也经 settlePending 结算——挂起项的结算只有那一个出口。定时器能触发说明挂起项还在表上
        // （其余出口都会清掉它）；查不到即已结算，直接返回。
        const p = this.pendingById.get(id);
        if (!p) return;
        logger.warn('会话转发超时', { method, callerNodeId, targetNodeId, sessionId });
        this.settlePending(p, { ok: false, error: err('internal', '目标节点响应超时') });
      }, this.timeoutFor(method));
      timer.unref?.();
      this.pendingById.set(id, { id, method, callerNodeId, targetNodeId, sessionId, settle: resolve, timer });
      void this.registry.sendTo(targetNodeId, {
        v: 1, kind: 'req', id, method, payload: { ...payload, fromNodeId: callerNodeId },
      }).then((sent) => {
        if (sent === 'offline') {
          const p = this.pendingById.get(id);
          if (p) {
            logger.warn('会话转发离线结算：目标节点不在线', { method, callerNodeId, targetNodeId, sessionId });
            this.settlePending(p, { ok: false, error: err('node_offline', '目标节点不在线') });
          }
        }
      });
    });
  }

  /** 转发在途超时（§5.4）：events 缺省 30 秒（一页最多 2.5 MiB，广域网上要留够），send / stop /
   *  open 缺省 15 秒（open 是建会一类控制线）；测试注入的 forwardTimeoutMs 同时覆盖两者。
   *  studio 侧的请求超时恒高于这两个值。 */
  private timeoutFor(method: string): number {
    if (this.opts.forwardTimeoutMs !== undefined) return this.opts.forwardTimeoutMs;
    return method === RPC.session.events ? SESSION_EVENTS_FORWARD_TIMEOUT_MS : SESSION_CONTROL_FORWARD_TIMEOUT_MS;
  }

  /** 挂起项的唯一结算出口：清定时器 → 摘表 → 回结算——五个调用点（目标 res 对账 / 超时 / sendTo 判离线 /
   *  节点断开·目标 / 节点断开·调用方）都经这里。 */
  private settlePending(p: PendingSession, outcome: RpcOutcome): void {
    clearTimeout(p.timer);
    this.pendingById.delete(p.id);
    p.settle(outcome);
  }

  // ──────────────────────────────────────────────────────────────────────────
  // session.open（1.16.0 步 3：转发建会 + 归属登记）
  // ──────────────────────────────────────────────────────────────────────────

  /**
   * session.open RPC（§4.2）：形状校验（上限常量，bad_request 零转发）→ 组与角色（组存在
   * not_found / 平行组·非组长·任一方不在组 forbidden——session.* 不进 LEADER_ONLY_METHODS，
   * 权限锚在本 handler）→ viewConsentOf（目标已关闭本组查看即 forbidden——不白跑一趟子节点，
   * 否则会建得成、此后 session.events 恒 forbidden）→ 目标版本门（minor ≥ 16，不足
   * node_unsupported）→ 换 id 转发（CONTROL 超时 15 秒）→ 子节点成功应答：结算挂起项后在
   * 应答写出前落行（微任务，见类头注释第 4 条）——INSERT 早于应答与任何节点的下一条消息。
   * 失败应答不落行。不做幂等（设计稿 §2：
   * 主节点每次点击都换新 id、hub 不存应答、客户端不重试）。
   */
  private async handleOpen(ctx: GroupHandlerContext, payload: unknown): Promise<RpcOutcome> {
    const parsed = parseOpenPayload(payload);
    if (!parsed.ok) return { ok: false, error: err('bad_request', parsed.message) };
    const callerNodeId = ctx.nodeId;
    const { targetNodeId } = parsed;
    // 自指早拒（M9）：对自己 open 不是合法拓扑（发起方与执行节点同节点——授权两源都会把它
    // 判成自己的会话），形状层 bad_request 零转发，不等子节点建完一个奇怪的自会话。
    if (targetNodeId === callerNodeId) return { ok: false, error: err('bad_request', '目标节点不能是调用方自己') };
    const group = this.db.prepare('SELECT id, mode, leader_node_id FROM groups WHERE id = ?').get(parsed.groupId) as
      | { id: string; mode: GroupMode; leader_node_id: string }
      | undefined;
    if (!group) return { ok: false, error: err('not_found', '工作组不存在') };
    if (group.mode !== 'leader-follower') return { ok: false, error: err('forbidden', '平行组不支持新建远端会话') };
    if (group.leader_node_id !== callerNodeId) return { ok: false, error: err('forbidden', '仅组长（leader）可新建远端会话') };
    if (!isMember(this.db, group.id, callerNodeId) || !isMember(this.db, group.id, targetNodeId)) {
      return { ok: false, error: err('forbidden', '组长与目标节点须同为组成员') };
    }
    // 「允许本组查看」开关（§3）：目标已关闭即拒——子节点侧的同名闸（B 任务 5.3）是第二道，
    // hub 侧先拦省一趟转发。
    if (this.opts.viewConsentOf?.(targetNodeId) === false) {
      logger.warn('远端会话新建被拒：目标节点已关闭本组查看', { method: RPC.session.open, callerNodeId, targetNodeId, groupId: group.id });
      return { ok: false, error: err('forbidden', '目标节点已关闭本组查看，无法在其上新建远端会话') };
    }
    const gate = this.targetGateError(RPC.session.open, callerNodeId, targetNodeId, '');
    if (gate) return { ok: false, error: gate };
    // 转发（sessionId 尚不存在，挂起项的日志键留空串）→ 成功应答：结算挂起项后在应答写出前
    // 落行（微任务，见类头注释第 4 条——INSERT 早于应答与任何节点的下一条消息）。
    const outcome = await this.forward(callerNodeId, targetNodeId, RPC.session.open, '', parsed.payload);
    if (outcome.ok) {
      const conflict = this.recordOpenOwner(outcome.payload, group.id, parsed.workspaceName, callerNodeId, targetNodeId);
      if (conflict) return { ok: false, error: conflict }; // sessionId 被别人登记——调用方必须知道这场新建不可用
    }
    return outcome;
  }

  /** 子节点成功应答后登记归属行（§4.2）：sessionId 从应答载荷取（hub 不改写应答——应答异形
   *  只跳过登记并 warn，此后该会话的 session.* 授权会拒绝，主节点重新发起即可）。同 sessionId
   *  重复登记（目标对两次 open 回了同一会话）保留首个所有者（INSERT OR IGNORE——所有权随
   *  首建，不随重试易主）。撞车不静默：changes === 0 时读出旧行，owner / target / group 任一
   *  不同 → 回 conflict 并 warn（目标回了一个已被别人登记的 sessionId——按成功回 ok 会让调用方
   *  以为拿到的是自己的会话）；三者一致 → 照常 ok（幂等重放）。
   *  返回 null = 登记成功或幂等一致；返回 RpcErrorPayload = conflict（由 handleOpen 换掉成功应答）。 */
  private recordOpenOwner(
    payload: unknown,
    groupId: string,
    workspaceName: string,
    ownerNodeId: string,
    targetNodeId: string,
  ): RpcErrorPayload | null {
    const sessionPayload = (payload as { session?: { sessionId?: unknown } } | null)?.session;
    const sessionId = isRecord(sessionPayload) ? boundedStr(sessionPayload.sessionId, SESSION_ID_MAX) : null;
    if (sessionId === null) {
      logger.warn('远端会话新建应答缺少合法 sessionId，未登记归属行', { ownerNodeId, targetNodeId });
      return null;
    }
    const res = this.db.prepare(`INSERT OR IGNORE INTO session_owners
      (session_id, group_id, workspace_name, owner_node_id, target_node_id, created_at)
      VALUES (?, ?, ?, ?, ?, ?)`)
      .run(sessionId, groupId, workspaceName, ownerNodeId, targetNodeId, Date.now());
    if (res.changes === 0) {
      const existing = this.db.prepare('SELECT group_id, owner_node_id, target_node_id FROM session_owners WHERE session_id = ?')
        .get(sessionId) as { group_id: string; owner_node_id: string; target_node_id: string } | undefined;
      const same = existing !== undefined
        && existing.group_id === groupId
        && existing.owner_node_id === ownerNodeId
        && existing.target_node_id === targetNodeId;
      if (!same) {
        logger.warn('远端会话归属撞车：sessionId 已被登记给其他节点 / 工作组', { sessionId, ownerNodeId, targetNodeId });
        return err('conflict', '该 sessionId 已登记给其他节点 / 工作组，本次新建不可用');
      }
      logger.info('远端会话归属行已存在且归属一致，保留首个所有者', { sessionId, ownerNodeId, targetNodeId });
      return null;
    }
    logger.info('远端会话归属已登记', { sessionId, ownerNodeId, targetNodeId });
    return null;
  }

  // ──────────────────────────────────────────────────────────────────────────
  // session.intervene / interventions / answer（1.16.0 步 2：hub 本地落账，不转发不挂起）
  // ──────────────────────────────────────────────────────────────────────────

  /**
   * session.intervene RPC（§4.2 会话级人工请求上报，执行节点 → hub）：授权（会话锚，方向
   * 相反——调用方须是该会话的执行节点，payload.ownerNodeId 须等于登记的发起方）→ 所有者侧
   * 版本门（所有者在线且 minor < 16 → node_unsupported 不落行不发事件——见类头注释第 5 条；
   * 所有者离线不拦，落 pending 行等重连对账）→ 按
   * interventionId 分状态：不存在 → 插入 pending；同会话仍 pending → 幂等重投（事件照发——
   * 发的是库里已落账的那一行，与 session.interventions 的投影一致，重投载荷换了措辞不放大）；
   * 同会话已答 → accepted:false 带 answer（让子节点把答案补上，不走错误码）；其它终态
   *（cancelled / expired / superseded）→ intervention_stale（与任务干预路径同名，行不动、
   * 事件不发）；跨会话 → conflict。随后给所有者定向 session.intervention
   * 事件（sendWithDeadline 有界等待，慢速接收不拖应答）——所有者在线 delivered:true、
   * 离线 delivered:false（行留在表里，等所有者重连经
   * session.interventions 对账）。不挂起、不等子节点确认。
   */
  private async handleIntervene(ctx: GroupHandlerContext, payload: unknown): Promise<RpcOutcome> {
    if (!isRecord(payload)) return { ok: false, error: err('bad_request', '载荷必须是对象') };
    const sessionId = boundedStr(payload.sessionId, SESSION_ID_MAX);
    if (sessionId === null) return { ok: false, error: err('bad_request', `sessionId 缺失或超长（1-${SESSION_ID_MAX} 字符）`) };
    const ownerNodeId = boundedStr(payload.ownerNodeId, TARGET_NODE_ID_MAX);
    if (ownerNodeId === null) return { ok: false, error: err('bad_request', `ownerNodeId 缺失或超长（1-${TARGET_NODE_ID_MAX} 字符）`) };
    const intervention = parseIntervention(payload.intervention);
    if (!intervention) {
      return { ok: false, error: err('bad_request', 'intervention 非法（interventionId 1-128 / runNo 正整数 / kind tool_gate|question|manual_action / title 1-128 / prompt 字符串 ≤16KB / payload? 纯对象且序列化 ≤64KB / options? 数组〔id/label 1-128、description? ≤512〕/ deadlineAt? 正整数）') };
    }
    const anchor = this.interventionAnchor(sessionId, ctx.nodeId);
    if (!anchor || anchor.target_node_id !== ctx.nodeId || anchor.owner_node_id !== ownerNodeId) {
      logger.warn('会话干预被拒：调用方不是该远端会话的执行节点，或 ownerNodeId 与登记的所有者不符', { method: RPC.session.intervene, callerNodeId: ctx.nodeId, sessionId });
      return { ok: false, error: err('forbidden', '仅该远端会话的执行节点可上报人工请求') };
    }

    // 所有者侧版本门（§5.3「任一侧 < 1.16 → 退回今天」；先例 delegations.handleIntervene 的
    // originKnowsIntervention）：所有者在线且协议 minor < 16 → 不落行不发事件，回 node_unsupported——
    // 1.15 的所有者没有 session.intervention 的 onEvent 分支、会整包忽略事件，hub 若照常落行回
    // {accepted:true, delivered:true}，请求就被静默吞掉（子节点不会落降级里程碑，相对任务键路径
    // 是回退）。message 照 targetGateError 的写法带对端版本与所需版本；ownerProtoVer = 所有者连接
    // hello 上报的协议版本（排障用，非敏感）。所有者离线不拦——落 pending 行等重连对账
    //（离线语义优先，与 task 干预的离线容忍一致）。
    const ownerConn = this.registry.get(anchor.owner_node_id);
    if (ownerConn) {
      const requiredMinor = METHOD_REQUIRED_MINOR[RPC.session.intervene] ?? SESSION_RPC_REQUIRED_MINOR;
      const ownerMinor = minorOf(ownerConn.peerProtoVer);
      if (ownerMinor === null || ownerMinor < requiredMinor) {
        logger.warn('会话干预被拒：所有者节点协议过旧', { method: RPC.session.intervene, callerNodeId: ctx.nodeId, sessionId, ownerProtoVer: ownerConn.peerProtoVer });
        return { ok: false, error: err('node_unsupported', `所有者节点协议版本 ${ownerConn.peerProtoVer} 过低（需 1.${requiredMinor} 及以上），无法接收远端会话的人工请求`) };
      }
    }

    const existing = this.db.prepare('SELECT session_id, status, answer_json, answered_by FROM session_interventions WHERE id = ?')
      .get(intervention.interventionId) as { session_id: string; status: string; answer_json: string | null; answered_by: string | null } | undefined;
    if (existing !== undefined && existing.session_id !== sessionId) {
      return { ok: false, error: err('conflict', 'interventionId 已归属其他会话，不可跨会话复用') };
    }
    if (existing !== undefined && existing.status === 'answered') {
      // 同会话已答：答案随应答带回（子节点补上本地状态），事件不再发——答案就在这条 res 里。
      // answeredBy（D5，双节点真机验收）：重连补答经本路径取答案，不带答复者的话子节点只能把它
      // 记成 remote:hub——与 session.interventionAnswered 事件的 answeredBy 同义，随 answer 一并带回。
      // 协议 SessionInterveneRes 已加可选字段 answeredBy?——studio 镜像 hub/session-wire.ts
      // 需同步加该可选字段（两仓镜像逐字纪律，studio 侧修复波做）。
      const answer: InterventionAnswer = existing.answer_json !== null ? JSON.parse(existing.answer_json) as InterventionAnswer : {};
      return { ok: true, payload: {
        accepted: false,
        delivered: false,
        disposition: 'answered',
        answer,
        ...(existing.answered_by !== null ? { answeredBy: existing.answered_by } : {}),
      } };
    }
    if (existing !== undefined && existing.status !== 'pending') {
      // cancelled / expired / superseded 等终态行：重投无意义——与任务干预路径同名拒绝
      //（intervention_stale），行不动、事件不发。
      return { ok: false, error: err('intervention_stale', `干预请求已处于 ${existing.status} 态，不可重复上报`) };
    }
    const now = Date.now();
    // 事件载荷：首投用本次解析产物，幂等重投用库里已落账的那一行（与 session.interventions
    // 投影一致——重投载荷与首投不同的字段不放大，所有者收到的恒是已落账内容）。
    let outbound: InterventionRequest = intervention;
    if (existing === undefined) {
      // payload_json 按 delegations.toInterventionRecord 的内容字段口径存
      // runNo/title/prompt/payload/options/deadlineAt——id/kind 有专属列，投影侧合并还原
      const contentJson = JSON.stringify({
        runNo: intervention.runNo,
        title: intervention.title,
        prompt: intervention.prompt,
        ...(intervention.payload !== undefined ? { payload: intervention.payload } : {}),
        ...(intervention.options !== undefined ? { options: intervention.options } : {}),
        ...(intervention.deadlineAt !== undefined ? { deadlineAt: intervention.deadlineAt } : {}),
      });
      this.db.prepare(`INSERT INTO session_interventions
        (id, session_id, kind, status, payload_json, answer_json, answered_by, answered_at, created_at, updated_at)
        VALUES (?, ?, ?, 'pending', ?, NULL, NULL, NULL, ?, ?)`)
        .run(intervention.interventionId, sessionId, intervention.kind, contentJson, now, now);
      logger.info('会话干预已落行', { sessionId, interventionId: intervention.interventionId, kind: intervention.kind, byNode: ctx.nodeId });
    } else {
      const stored = toSessionInterventionRecord(
        this.db.prepare('SELECT * FROM session_interventions WHERE id = ?').get(intervention.interventionId) as SessionInterventionRow,
      );
      outbound = {
        interventionId: stored.interventionId,
        runNo: stored.runNo,
        kind: stored.kind,
        title: stored.title,
        prompt: stored.prompt,
        ...(stored.payload !== undefined ? { payload: stored.payload } : {}),
        ...(stored.options !== undefined ? { options: stored.options } : {}),
        ...(stored.deadlineAt !== undefined ? { deadlineAt: stored.deadlineAt } : {}),
      };
    }
    // 事件投递走有界等待（sendWithDeadline）：对端慢速接收时 sendTo 的冲刷回调不回来，
    // 子节点的应答不能被拖过客户端超时——超时按已发送报（信封已在 socket 发送缓冲，
    // pending 行照旧等所有者重连对账）。
    const sent = await sendWithDeadline(this.registry, anchor.owner_node_id, {
      v: 1, kind: 'evt', method: EVT.sessionIntervention,
      payload: { sessionId, intervention: outbound } satisfies SessionInterventionEvent,
    });
    if (sent === 'offline') logger.info('会话干预通知未送达（所有者离线）', { sessionId, interventionId: intervention.interventionId });
    return { ok: true, payload: { accepted: true, delivered: sent !== 'offline' } };
  }

  /**
   * session.interventions RPC（§4.2 重连对账拉取）：调用方是所有者或执行节点（会话锚）→
   * 该会话仍 pending 的请求（按 created_at 升序）。
   */
  private handleListInterventions(ctx: GroupHandlerContext, payload: unknown): RpcOutcome {
    if (!isRecord(payload)) return { ok: false, error: err('bad_request', '载荷必须是对象') };
    const sessionId = boundedStr(payload.sessionId, SESSION_ID_MAX);
    if (sessionId === null) return { ok: false, error: err('bad_request', `sessionId 缺失或超长（1-${SESSION_ID_MAX} 字符）`) };
    const anchor = this.interventionAnchor(sessionId, ctx.nodeId);
    if (!anchor) {
      logger.warn('会话干预清单被拒：调用方不是该远端会话的发起方或执行节点，或任一方已退组', { method: RPC.session.interventions, callerNodeId: ctx.nodeId, sessionId });
      return { ok: false, error: err('forbidden', '仅该远端会话的发起方或执行节点可拉取待决请求') };
    }
    const rows = this.db.prepare(
      "SELECT * FROM session_interventions WHERE session_id = ? AND status = 'pending' ORDER BY created_at ASC, id ASC",
    ).all(sessionId) as SessionInterventionRow[];
    return { ok: true, payload: { interventions: rows.map(toSessionInterventionRecord) } };
  }

  /**
   * session.answer RPC（§4.2 所有者代答，first-wins）：授权（会话锚，调用方须是所有者）→
   * UPDATE 带 status='pending'（0 行 → stale——已被先答）与 session_id 条件（跨会话的
   * interventionId 不能被本会话的代答改写——与 intervene 的跨会话 conflict 同一防线）→
   * 成功后给执行节点定向 session.interventionAnswered 事件（离线 delivered:false，行已
   * answered——执行节点重连后经 session.intervene 的幂等路径取答案）。不挂起对账。
   */
  private async handleAnswer(ctx: GroupHandlerContext, payload: unknown): Promise<RpcOutcome> {
    if (!isRecord(payload)) return { ok: false, error: err('bad_request', '载荷必须是对象') };
    const sessionId = boundedStr(payload.sessionId, SESSION_ID_MAX);
    if (sessionId === null) return { ok: false, error: err('bad_request', `sessionId 缺失或超长（1-${SESSION_ID_MAX} 字符）`) };
    const interventionId = boundedStr(payload.interventionId, INTERVENTION_ID_MAX);
    if (interventionId === null) return { ok: false, error: err('bad_request', `interventionId 缺失或超长（1-${INTERVENTION_ID_MAX} 字符）`) };
    const answer = parseInterventionAnswer(payload);
    if (answer === null) {
      return { ok: false, error: err('bad_request', 'answer 非法（decision approve|deny / text 1-512 / selected 各项 1-128 / completed 布尔 / scope once|session|workspace|forever 可选；至少一项内容非空）') };
    }
    const anchor = this.interventionAnchor(sessionId, ctx.nodeId);
    if (!anchor || anchor.owner_node_id !== ctx.nodeId) {
      logger.warn('会话干预代答被拒：调用方不是该远端会话的登记所有者，或任一方已退组', { method: RPC.session.answer, callerNodeId: ctx.nodeId, sessionId });
      return { ok: false, error: err('forbidden', '仅该远端会话的发起方可代答') };
    }
    const now = Date.now();
    const upd = this.db.prepare(`UPDATE session_interventions
      SET status = 'answered', answer_json = ?, answered_by = ?, answered_at = ?, updated_at = ?
      WHERE id = ? AND session_id = ? AND status = 'pending'`)
      .run(JSON.stringify(answer), ctx.nodeId, now, now, interventionId, sessionId);
    if (upd.changes !== 1) {
      // first-wins 落败：该请求已被先答（或不存在 / 属别的会话）——本次答复未生效，不重发事件
      return { ok: true, payload: { disposition: 'stale', delivered: false } };
    }
    logger.info('会话干预已答复', { sessionId, interventionId, byNode: ctx.nodeId });
    // 事件投递走有界等待（同 intervene——慢速接收不拖应答；超时按已发送报，行已 answered、
    // 执行节点重连经 session.intervene 幂等路径取答案）。
    const sent = await sendWithDeadline(this.registry, anchor.target_node_id, {
      v: 1, kind: 'evt', method: EVT.sessionInterventionAnswered,
      payload: { sessionId, interventionId, answer, answeredBy: ctx.nodeId } satisfies SessionInterventionAnsweredEvent,
    });
    if (sent === 'offline') logger.info('会话干预答复通知未送达（执行节点离线）', { sessionId, interventionId });
    return { ok: true, payload: { disposition: 'answered', delivered: sent !== 'offline' } };
  }
}

/** session.* 七方法名集合（模块级建一次）：上行 res 分流对每条 res 都要问一次下面的判定——镜像回执等
 *  非 session.* res 也经过那里，不在每次调用里新建数组。 */
const SESSION_RPC_METHODS: ReadonlySet<string> = new Set(Object.values(RPC.session) as readonly string[]);

/** 上行 res 分流判定：method 为 session.* 七方法（协议公开目录）即归本路由对账——其中只有
 *  open / send / stop / events 经挂起转发有对账项；intervene / interventions / answer 在 hub
 *  本地处理不挂起，其名下的 res（伪造 / 迟到）按未知 id 静默忽略。 */
export function isSessionRpcMethod(method: string): boolean {
  return SESSION_RPC_METHODS.has(method);
}
