// 远端会话契约（spec momo-studio docs/specs/2026-12-27-remote-session-hub-1.15-design.md §4）——
// 发起方→hub→目标节点定向转发：send/stop 两条控制线 + events 分页拉取；hub 与 studio 双端消费。
// 字段与 studio 镜像 hub/session-wire.ts 逐字一致（步 1 设计的「发布后切 import」零改动可达成），
// hub 的路由与实现在设计稿 §5；seq 语义按 §4.2——目标节点 message_events.rowid 的投影。
export const SESSION_RPC = { send: 'session.send', stop: 'session.stop', events: 'session.events' } as const;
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

// ── 转发超时（设计稿 §5.4，非 §4.2 的线上契约——排在 §4.2 的常量与类型之后）──
/** hub 转发 session.events 的缺省超时（目标挂起不答的兜底结算；studio 引擎的请求超时按它推导）。 */
export const SESSION_EVENTS_FORWARD_TIMEOUT_MS = 30_000;
/** hub 转发 session.send / session.stop 的缺省超时（同上兜底结算）。 */
export const SESSION_CONTROL_FORWARD_TIMEOUT_MS = 15_000;
