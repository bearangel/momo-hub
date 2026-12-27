// hub 远端会话转发层（协议 1.15.0，spec momo-studio docs/specs/2026-12-27-remote-session-hub-1.15-design.md §5）——
// session.send / stop / events 三方法定向透传：授权锚「委派发起方 + 会话精确匹配 + 每次复核同组」
// （§5.2）、目标版本门（§5.3）、载荷形状校验、换 id 转发 + 挂起表按 id 对账（§5.4）、断开双侧结算。
// 形状照 remote-view.ts。
//
// ▲ wire 约定（协议单源在协议包 src/session.ts 的 SESSION_RPC，本注释为 hub 侧执行语义）：
// 1) 调用方（主节点）→ hub → 目标节点（子节点）：hub 以 req 信封「原 method + 新 id」转发，
//    载荷 = 客户端载荷原样 + fromNodeId（hub 权威置位，覆盖客户端携带的同名键——目标节点
//    据此核对会话归属，§4.3）；调用方的原始请求挂起，目标以 res 信封回（id=转发 id 关联）。
// 2) 结算原样（hub 不校验应答，§5.4）：{ ok: env.ok, payload: env.payload }。迟到 / 重复 /
//    来源非该转发目标的 res 一律静默忽略（不结算、不炸连接）。
// 3) 授权不看委派状态（任务结束后接着聊）、不看组模式（peer 组的发起方同样成立）；发起方或
//    目标任一方退组、组解散即收回（账本行留作历史 ≠ 授权留作历史）。不命中一律 forbidden
//    同码同文——不区分「会话不存在 / 不是你的 / 目标不对 / 已退组」，不泄露会话是否存在。
// 4) 挂起项结算只有一个出口 settlePending（源码形态锁：摘表与回结算在源码里各只一处），调用点恰
//    五个：目标 res 对账 / 超时（events 缺省 30 秒、send·stop 缺省 15 秒 → internal「目标节点响应超时」）/
//    sendTo 判离线（node_offline，不占超时窗）/ 节点断开·目标（node_offline）/ 节点断开·调用方（同样
//    结算并丢弃结果——res 写向的是已断开的那条 socket，不泄漏给同 nodeId 重连后的另一条连接）。
// 5) 版本两道闸、两个码（§5.3）：调用方 minor < 15 由分发层守卫回 unsupported_method（协议包
//    METHOD_REQUIRED_MINOR；session.* 不进 LEADER_ONLY_METHODS——与 task.steer 同例，权限锚在
//    本 handler 的授权 SQL）；目标连接 minor < 15 由转发前的目标版本门回 node_unsupported
//    （照 delegations.handleAnswer 对目标 worker 的复核写法），不转发。
// 6) 日志（§5.6）：授权失败 / 目标版本不足 / 超时 / 离线结算各一条 warn，字段只带 method /
//    callerNodeId / targetNodeId / sessionId（目标版本不足那条另带 targetProtoVer——目标连接 hello
//    上报的协议版本，非敏感）——不带正文与事件载荷；成功路径不记。
import { randomUUID } from 'node:crypto';
import type Database from 'better-sqlite3';
import {
  METHOD_REQUIRED_MINOR, RPC, SESSION_RPC_REQUIRED_MINOR,
  SESSION_CONTROL_FORWARD_TIMEOUT_MS, SESSION_EVENTS_FORWARD_TIMEOUT_MS, SESSION_EVENTS_PAGE_MAX, SESSION_SEND_BODY_MAX,
  minorOf,
  type ResponseEnvelope, type RpcErrorPayload,
} from 'momo-hub-protocol';
import type { NodeRegistry } from './registry';
import type { GroupHandlerContext, RpcOutcome } from './groups';
import { logger } from './logger';

const err = (code: RpcErrorPayload['code'], message: string): RpcErrorPayload => ({ code, message });

/** 载荷字段长度上界（§5.2）：targetNodeId 64 / sessionId 128 / clientMessageId 128（字符数；
 *  studio 生成的是 UUID，上界只是 hub 自己的载荷卫生——子节点对非 UUID 的值会换成随机 id）。 */
const TARGET_NODE_ID_MAX = 64;
const SESSION_ID_MAX = 128;
const CLIENT_MESSAGE_ID_MAX = 128;

/** 授权 SQL（§5.2；设计稿的带编号占位符 ?1/?2/?3 改为等价的匿名 ?——better-sqlite3 的位置数组
 *  绑定不认带编号占位符，绑定顺序不变）：会话精确匹配该委派 + 调用方是该委派的发起方 + 双方
 *  仍是该委派所在组的成员。参数依次为 sessionId、targetNodeId、调用方 nodeId；不看委派状态与组模式。 */
const AUTHORIZED_SQL = `
  SELECT 1 FROM delegations d
  WHERE d.session_id = ? AND d.target_node_id = ? AND d.by_node_id = ?
    AND EXISTS (SELECT 1 FROM group_members m WHERE m.group_id = d.group_id AND m.node_id = d.by_node_id)
    AND EXISTS (SELECT 1 FROM group_members m WHERE m.group_id = d.group_id AND m.node_id = d.target_node_id)
  LIMIT 1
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
 * 授权锚是账本行，不信任载荷自报的组）。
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

/** 目标 res → 调用方结算（§5.4：hub 不校验应答，原样回调用方；错误载荷的 {code, message}
 *  形状由目标节点（studio 子节点的应答器）保证）。 */
function resToOutcome(res: ResponseEnvelope): RpcOutcome {
  return res.ok
    ? { ok: true, payload: res.payload }
    : { ok: false, error: res.payload as RpcErrorPayload };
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

/** 构造选项（转发超时测试注入——server.ts sessionForwardTimeoutMs 透传；注入值同时覆盖两类超时）。 */
export interface SessionRouterOpts {
  forwardTimeoutMs?: number;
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
   * session.* 三方法统一入口（非 leader-only：调用方 minor 门槛由分发层守卫校验；权限锚在此处的
   * 授权 SQL）。校验序：载荷形状（bad_request）→ 授权（forbidden）→ 目标版本门（node_unsupported，
   * 不转发）→ 定向转发（sendTo 判离线即回 node_offline，不占超时窗）→ 目标 res 原样透传。
   */
  handleSession(ctx: GroupHandlerContext, method: string, payload: unknown): Promise<RpcOutcome> {
    const parsed = parseSessionPayload(method, payload);
    if (!parsed.ok) return Promise.resolve({ ok: false, error: err('bad_request', parsed.message) });
    const callerNodeId = ctx.nodeId;
    const { targetNodeId, sessionId } = parsed;
    if (!this.isAuthorized(sessionId, targetNodeId, callerNodeId)) {
      logger.warn('会话访问被拒：非该会话所属委派的发起方，或双方已不同组', { method, callerNodeId, targetNodeId, sessionId });
      return Promise.resolve({ ok: false, error: err('forbidden', '仅该会话所属委派的发起方可访问') });
    }
    // 目标版本门（§5.3，照 delegations.handleAnswer 对目标 worker 的复核写法）：目标连接的协议
    // minor 低于该方法的门槛即不转发——1.14 的节点没有 session.* 应答器，转过去只会挂到超时。
    // 目标离线（注册表查无）不在本门处理，照旧走下方 node_offline 路径（离线语义优先）。
    const targetConn = this.registry.get(targetNodeId);
    if (targetConn) {
      const requiredMinor = METHOD_REQUIRED_MINOR[method] ?? SESSION_RPC_REQUIRED_MINOR;
      const targetMinor = minorOf(targetConn.peerProtoVer);
      if (targetMinor === null || targetMinor < requiredMinor) {
        // targetProtoVer = 目标连接 hello 上报的协议版本（排障用，非敏感）——只有这一条 warn 带
        logger.warn('会话转发被拒：目标节点协议过旧', { method, callerNodeId, targetNodeId, sessionId, targetProtoVer: targetConn.peerProtoVer });
        return Promise.resolve({
          ok: false,
          error: err('node_unsupported', `目标节点协议版本 ${targetConn.peerProtoVer} 过低（需 1.${requiredMinor} 及以上），无法访问远端会话`),
        });
      }
    }
    return this.forward(callerNodeId, targetNodeId, method, sessionId, parsed.payload);
  }

  /** 授权 SQL（§5.2）：参数依次为 sessionId、targetNodeId、调用方 nodeId。 */
  private isAuthorized(sessionId: string, targetNodeId: string, callerNodeId: string): boolean {
    return this.db.prepare(AUTHORIZED_SQL).get(sessionId, targetNodeId, callerNodeId) !== undefined;
  }

  /** 目标 res 对账（上行 res 信封，id=转发 id）：挂起项存在且来源是该转发目标才结算；
   *  迟到 / 重复 / 伪造来源 → 静默忽略。 */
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

  /** 转发在途超时（§5.4）：events 缺省 30 秒（一页最多 2.5 MiB，广域网上要留够），send / stop
   *  缺省 15 秒；测试注入的 forwardTimeoutMs 同时覆盖两者。studio 侧的请求超时恒高于这两个值。 */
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
}

/** session.* 三方法名集合（模块级建一次）：上行 res 分流对每条 res 都要问一次下面的判定——镜像回执等
 *  非会话 res 也经过那里，不在每次调用里新建数组。 */
const SESSION_RPC_METHODS: ReadonlySet<string> = new Set(Object.values(RPC.session) as readonly string[]);

/** 上行 res 分流判定：method 为 session.* 三方法（协议公开目录）即归本路由对账。 */
export function isSessionRpcMethod(method: string): boolean {
  return SESSION_RPC_METHODS.has(method);
}
