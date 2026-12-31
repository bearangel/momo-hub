// 远端会话契约（spec momo-studio docs/specs/2026-12-27-remote-session-hub-1.15-design.md §4）——
// 发起方→hub→目标节点定向转发：send/stop 两条控制线 + events 分页拉取；hub 与 studio 双端消费。
// 1.16.0（远端会话步 2 请求转发 + 步 3 直接新建，spec momo-studio
// docs/specs/2026-12-30-remote-session-step2-step3-design.md §3）增 open / intervene / interventions /
// answer 四方法与 SESSION_OPEN_* 三上限，见 SessionEventsRes 之后的 1.16.0 段。
// 字段与 studio 镜像 hub/session-wire.ts 逐字一致（步 1 设计的「发布后切 import」零改动可达成），
// hub 的路由与实现在设计稿 §5；seq 语义按 §4.2——目标节点 message_events.rowid 的投影。
import type { InterventionAnswer, InterventionRecord, InterventionRequest } from './delegation';

export const SESSION_RPC = {
  send: 'session.send', stop: 'session.stop', events: 'session.events',
  open: 'session.open', intervene: 'session.intervene', interventions: 'session.interventions', answer: 'session.answer',
} as const;
export const SESSION_RPC_REQUIRED_MINOR = 15;
/** 会话发言正文字节上限（UTF-8）——与 studio 镜像同值。 */
export const SESSION_SEND_BODY_MAX = 32 * 1024;
/** session.events 单页事件条数上界（limit 钳制上限）。 */
export const SESSION_EVENTS_PAGE_MAX = 500;
/** session.events 单页事件载荷累计上界（每条事件序列化后的 UTF-8 字节数之和）。 */
export const SESSION_EVENTS_PAGE_BYTES_MAX = 2 * 1024 * 1024;
/**
 * session.events 单页信封预算：整个应答载荷（{ events, messages, agents, hasMore, pageMaxSeq }）
 * 序列化后的 UTF-8 字节数 ≤ 此值（多事件页，§6.1）。
 */
export const SESSION_EVENTS_PAGE_ENVELOPE_MAX = 2_621_440; // 2.5 MiB
/** 单条消息头正文的线上上限（JSON.stringify(body) 的 UTF-8 字节数；超出截断并带 bodyTruncated）。 */
export const SESSION_HEAD_BODY_MAX = 512 * 1024;
/** 单条事件序列化后的线上上限（UTF-8 字节；超出以占位载荷替换，§6.1）。 */
export const SESSION_EVENT_WIRE_MAX = 2 * 1024 * 1024;
/** session.events 应答里成员清单的条数上限（超出截断）。 */
export const SESSION_AGENTS_MAX = 64;
// 1.16.0（步 3 直接新建）线上上限三常量：标题 / 工作空间名 / 团队目标成员数——
// hub 形状校验与 studio 侧预校验同值（设计稿 §3）。
/** session.open 请求标题的字符上限（超出即 bad_request；可选字段，缺省由子节点命名）。 */
export const SESSION_OPEN_TITLE_MAX = 200;
/** session.open 请求 workspaceName 的字符上限。 */
export const SESSION_OPEN_WORKSPACE_MAX = 255;
/** session.open 团队目标 members 的条数上限（1..此值、恰一个队长的形状校验在 hub 实现侧）。 */
export const SESSION_OPEN_MEMBERS_MAX = 8;

export interface SessionRemoteAgent { slug: string; name: string; isLeader: boolean; modelName: string | null }

/** hub 权威置位：发起该请求的节点 id（hub 转发时写入并覆盖客户端携带值；客户端不得依赖自己填的值）。 */
export interface SessionFromNode { fromNodeId?: string }

export interface SessionSendReq extends SessionFromNode {
  groupId?: string; targetNodeId: string; sessionId: string; body: string; clientMessageId: string;
}
export interface SessionSendRes { accepted: true; mode?: 'turn' | 'steer'; agents?: SessionRemoteAgent[] }
export interface SessionStopReq extends SessionFromNode { groupId?: string; targetNodeId: string; sessionId: string }
export interface SessionStopRes { ok: true }
export interface SessionEventsReq extends SessionFromNode {
  groupId?: string; targetNodeId: string; sessionId: string; afterSeq?: number; limit: number;
}
/** seq = 目标节点 message_events.rowid 的投影（表里的 seq 列是单消息内序号，不当分页游标）。 */
export interface SessionEventWire { seq: number; messageId: string; eventType: string; payload: Record<string, unknown>; createdAt: number }
export interface SessionMessageHead {
  id: string; sender: string; senderSlug?: string; senderName?: string; source: 'local' | 'matrix' | 'hub';
  status: 'streaming' | 'done' | 'failed' | 'aborted'; body: string; createdAt: number;
  /** 正文在线上被截断（超过 SESSION_HEAD_BODY_MAX）时为真——主节点副本是有损显示副本。 */
  bodyTruncated?: boolean;
}
export interface SessionEventsRes {
  events: SessionEventWire[]; messages: SessionMessageHead[]; agents: SessionRemoteAgent[]; hasMore: boolean;
  /** 本页推进游标的序号：没丢事件时为原始行（截断之后、清洗之前）的最大序号；丢了尾部事件时为最后一个返回事件对应的原始序号；空页为 0 */
  pageMaxSeq: number;
  /**
   * 子节点装配完这一页后的时钟（毫秒整数；studio 远端会话设计 2026-12-25 附录 C「时钟偏移校正」）。
   * hub 不读、不校验、原样透传（§5.4 不校验应答）；旧子节点不带。主节点按往返中点估对端时钟偏移，
   * 把镜像行的 created_at 换算到本机时间帧——两台主机时钟不一致时副本仍按真实先后排序。
   */
  peerNow?: number;
}

// ── 1.16.0（远端会话步 2 请求转发 + 步 3 直接新建，设计稿 §3）──
// open 经 hub 转发到子节点建会（CONTROL 超时 15 秒）；intervene / interventions / answer 在
// hub 本地落 session_interventions 表、不转发。intervention 载荷沿用任务键的 InterventionRequest
// 形状（runNo 会话键恒填 1，hub 的会话路径不读它——不为会话另造一个请求类型）。
/** session.open 的建会目标：单智能体（agentSlug）或临时团队（team——members 1..SESSION_OPEN_MEMBERS_MAX、恰一个队长）。 */
export type SessionOpenTarget = { agentSlug: string } | { team: { members: Array<{ name: string; isLeader: boolean }> } };
/** 组长 → hub（转发到目标节点）新建远端会话。 */
export interface SessionOpenReq extends SessionFromNode { groupId: string; targetNodeId: string; workspaceName: string; target: SessionOpenTarget; title?: string }
/** 子节点建会成功应答（agents 为该会话实际拉起的智能体投影）。 */
export interface SessionOpenRes { session: { sessionId: string; title: string; agents: SessionRemoteAgent[] } }
/** 组员（会话执行节点）→ hub：会话级人工请求上报（hub 落账并给所有者发 session.intervention 事件，不挂起）。 */
export interface SessionInterveneReq { groupId: string; ownerNodeId: string; sessionId: string; intervention: InterventionRequest }
/** 幂等三态应答：accepted=false 且 disposition='answered' 表示同 id 已有答案（随 answer 带回；
 *  answeredBy = 答复者节点 id——重连补答经 session.intervene 取答案时与 answer 一并带回，与
 *  session.interventionAnswered 事件的 answeredBy 同义（实时路径事件本就带）；旧 hub 缺省不带键。
 *  studio 镜像 hub/session-wire.ts 的 SessionInterveneRes 需同步加可选字段 answeredBy?（两仓镜像逐字纪律）。 */
export interface SessionInterveneRes { accepted: boolean; delivered: boolean; disposition?: 'answered'; answer?: InterventionAnswer; answeredBy?: string }
/** 会话所有者（登记的发起方；转移组长后旧所有者仍可调）→ hub（本地对账，不转发）：该会话仍 pending 的请求清单（重连补账用）。 */
export interface SessionInterventionsReq { groupId: string; sessionId: string }
export interface SessionInterventionsRes { interventions: InterventionRecord[] }
/** 会话所有者（登记的发起方；转移组长后旧所有者仍可调）→ hub（本地落账 first-wins）→ 事件 session.interventionAnswered 给执行节点。 */
export interface SessionAnswerReq { groupId: string; targetNodeId: string; sessionId: string; interventionId: string; answer: InterventionAnswer }
/** first-wins 应答：stale = 该请求已被答过（0 行更新）；delivered=false 表示执行节点离线，行已落账待其对账。 */
export interface SessionAnswerRes { disposition: 'answered' | 'stale'; delivered: boolean }

// ── 转发超时（设计稿 §5.4，非 §4.2 的线上契约——排在 §4.2 的常量与类型之后）──
/** hub 转发 session.events 的缺省超时（目标挂起不答的兜底结算；studio 引擎的请求超时按它推导）。 */
export const SESSION_EVENTS_FORWARD_TIMEOUT_MS = 30_000;
/** hub 转发 session.send / session.stop 的缺省超时（同上兜底结算）。 */
export const SESSION_CONTROL_FORWARD_TIMEOUT_MS = 15_000;
