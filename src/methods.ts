// RPC 方法目录与载荷类型（ws 控制面）。enroll 走 HTTP 数据面（Task 6 的 POST /enroll），
// 其 wire 类型放这里供两端共享。
// 1.2.0（M2）：目录扩为命名空间合并——group/workspace（镜像）/task（委派）/view（远程查看），
// 各域载荷类型在对应域文件；hello/ping 既有扁平项不动（wire 兼容）。
import { GROUP_RPC, WORKSPACE_RPC } from './groups';
import { TASK_RPC } from './delegation';
import { VIEW_RPC, VIEW_WIRE } from './remote-view';
import { SESSION_RPC } from './session';

export const RPC = {
  hello: 'hello',
  ping: 'ping',
  group: GROUP_RPC,
  workspace: WORKSPACE_RPC,
  task: TASK_RPC,
  view: VIEW_RPC,
  session: SESSION_RPC,
} as const;

/**
 * 方法最低 minor 门槛表（M3.0 §3.1 能力协商）：键为 ws RPC 方法名，值为调用该方法
 * 所需的最低协议 minor。M3.0 将现存全量方法（含 view.consent/view.tail 私有上行）
 * 登记为 2（1.2 基线）；未登记者同样视为基线 2。M3.1+ 新增方法在此登记其所需 minor，
 * hub 分发层据此对低版本节点返回 unsupported_method（可读降级）而非直接执行。
 */
export const METHOD_REQUIRED_MINOR: Record<string, number> = Object.fromEntries(
  [
    RPC.hello,
    RPC.ping,
    ...Object.values(RPC.group),
    ...Object.values(RPC.workspace),
    ...Object.values(RPC.task),
    ...Object.values(RPC.view),
    VIEW_WIRE.consent,
    VIEW_WIRE.tail,
  ].map((method) => [method, 2]),
);
// M3.1（1.3.0）：task.answer 为首个 minor-3 方法——fromEntries 基线 2 之上显式
// 覆盖。1.2 客户端调它由 hub 分发守卫回 unsupported_method（可读降级，载荷带
// {method, requiredMinor:3}）；hub 转发前同样按目标 worker 连接的 peerProtoVer
// 复核门槛（delegations.handleAnswer——低于 3 的 worker 不懂 task.answer 转发）。
METHOD_REQUIRED_MINOR[RPC.task.answer] = 3;
// M3.2（1.4.0）：view.workspaces/view.files 为 minor-4 方法（task.answer 显式
// 覆盖同模式）——1.3 客户端调它由分发守卫回 unsupported_method{method,
// requiredMinor:4} 可读降级；既有 view 六方法仍为基线 2（groupId 可选字段
// 缺省不触发门槛，旧调用零变化）。
// M3.4（1.5.0）：无新 RPC 方法、无门槛登记——本组全部为可选字段/事件
// （SnapshotResourceRef.version? / HubCatalog.revision / resource.unpublished），
// 对旧节点天然宽容（未知事件忽略、未知字段剥除），无需能力协商。
// M4.2（1.6.0）：同上零登记——view 订阅组锚定与 TaskRecord.groupId 全部为
// 可选字段，无新方法；1.5 peer 调任何已登记方法不受影响（全表最大门槛仍为 4）。
// M4.3（1.7.0）：同上零登记——DelegationTask.dependsOn 纯可选字段（委派依赖
// 元数据透传），无新方法；1.6 peer 调任何已登记方法不受影响（全表最大门槛仍为 4）。
METHOD_REQUIRED_MINOR[RPC.view.workspaces] = 4;
METHOD_REQUIRED_MINOR[RPC.view.files] = 4;
// 1.10.0（平行模式）：绑定三 RPC 为 minor-10 方法——1.9 客户端调它由分发守卫回
// unsupported_method{method, requiredMinor:10} 可读降级；既有 group 六方法仍为
// 基线 2（mode/bindWorkspaceName 为可选载荷字段，缺省不触发门槛，旧调用零变化）。
METHOD_REQUIRED_MINOR[RPC.group.bind] = 10;
METHOD_REQUIRED_MINOR[RPC.group.unbind] = 10;
METHOD_REQUIRED_MINOR[RPC.group.setMirrorAccept] = 10;
// 1.11.0（任务生命周期 v2）：干预/验收四 RPC 为 minor-11 方法——1.10 客户端调它
// 由分发守卫回 unsupported_method{method, requiredMinor:11} 可读降级；既有 task
// 四方法门槛不变（answer=3、其余基线 2）。载荷级能力（submitted 态上报/结构化
// 答复/runNo 透传）由 TASK_HITL_REQUIRED_MINOR 单独把守（沿 team/draft 门机制，
// 不入本表）。
METHOD_REQUIRED_MINOR[RPC.task.intervene] = 11;
METHOD_REQUIRED_MINOR[RPC.task.accept] = 11;
METHOD_REQUIRED_MINOR[RPC.task.reject] = 11;
METHOD_REQUIRED_MINOR[RPC.task.interventions] = 11;
// 1.12.0（发起方指令通道）：task.steer 为 minor-12 方法（与常量
// TASK_STEER_REQUIRED_MINOR 同值）——已发布 1.11.0 的节点没有该 handler，并入 11
// 会 unknown_method 歧义；独立 12 使 1.11 节点调它得到
// unsupported_method{requiredMinor:12} 可读降级。既有 task 方法门槛不变。
METHOD_REQUIRED_MINOR[RPC.task.steer] = 12;
// 1.14.0（验收继续）：task.continue 为 minor-14 方法——1.13 节点调它得到
// unsupported_method{requiredMinor:14} 可读降级；既有 task 方法门槛不变。
METHOD_REQUIRED_MINOR[RPC.task.continue] = 14;
// 1.15.0：session.* 三方法 minor-15——低版本调用方由分发守卫回 unsupported_method。
METHOD_REQUIRED_MINOR[RPC.session.send] = 15;
METHOD_REQUIRED_MINOR[RPC.session.stop] = 15;
METHOD_REQUIRED_MINOR[RPC.session.events] = 15;
// 1.16.0（远端会话步 2 请求转发 + 步 3 直接新建）：session.open / intervene / interventions /
// answer 四方法 minor-16——1.15 节点调它们由分发守卫回
// unsupported_method{requiredMinor:16} 可读降级；既有 session 三方法门槛不变（15）。
// intervene / interventions / answer 在 hub 本地处理不转发，open 经 hub 转发按
// SESSION_CONTROL_FORWARD_TIMEOUT_MS 结算（载荷形状见 src/session.ts 的 1.16.0 段）。
METHOD_REQUIRED_MINOR[RPC.session.open] = 16;
METHOD_REQUIRED_MINOR[RPC.session.intervene] = 16;
METHOD_REQUIRED_MINOR[RPC.session.interventions] = 16;
METHOD_REQUIRED_MINOR[RPC.session.answer] = 16;

export type RpcMethodName =
  | 'hello'
  | 'ping'
  | (typeof GROUP_RPC)[keyof typeof GROUP_RPC]
  | (typeof WORKSPACE_RPC)[keyof typeof WORKSPACE_RPC]
  | (typeof TASK_RPC)[keyof typeof TASK_RPC]
  | (typeof VIEW_RPC)[keyof typeof VIEW_RPC]
  | (typeof SESSION_RPC)[keyof typeof SESSION_RPC];

export interface HelloReq {
  protoVer: string;
  /** 同步改名（1.8.0 M5.0 §5，可选）：与 hub 记录不同且未占用 → hub 同事务刷
   *  nodes.name + 本人 owner 资源的 author，presence 广播用新名；已占用 → hello
   *  拒绝（name_conflict）；缺省/相同 → 行为不变（旧 studio 不带该字段零影响）。 */
  nodeName?: string;
}
/** onlineNodes：hello 成功时的在线节点快照（后续增量走 node.online/offline 事件） */
export interface HelloRes { hubId: string; protoVer: string; serverTime: number; onlineNodes: Array<{ nodeId: string; nodeName: string }> }

export interface PingReq { ts: number }
export interface PongRes { ts: number; serverTime: number }

export interface EnrollReq { enrollmentToken: string; nodeName: string }
export interface EnrollRes { nodeId: string; deviceToken: string }
