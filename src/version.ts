// 协议版本纪律：semver；不兼容变更 bump major（重打 tag、studio 跟进 pin）。
// 1.16.0（远端会话步 2 请求转发 + 步 3 直接新建，spec momo-studio
// docs/specs/2026-12-30-remote-session-step2-step3-design.md §3）：
// SESSION_RPC 增 session.open / session.intervene / session.interventions / session.answer
// （open 经 hub 转发到子节点建会，其余三个在 hub 本地落 session_interventions 表）+
// METHOD_REQUIRED_MINOR 四方法登记 16（send/stop/events 仍 15；SESSION_RPC_REQUIRED_MINOR
// 仍为 15——它是步 1 三方法的门槛）+ SessionOpenTarget / SessionOpenReq/Res、
// SessionInterveneReq/Res、SessionInterventionsReq/Res、SessionAnswerReq/Res + 线上上限
// 三常量（SESSION_OPEN_TITLE 200 / SESSION_OPEN_WORKSPACE 255 / SESSION_OPEN_MEMBERS 8）+
// EVT 增 session.intervention / session.interventionAnswered 两事件（载荷接口落
// 在 hub 侧 packages/hub/src/session.ts 的 SessionInterventionEvent /
// SessionInterventionAnsweredEvent 导出——studio 侧目前自行声明载荷类型）+ InterventionAnswer 增可选 scope?（四粒度代答
// once/session/workspace/forever，旧端缺省不带键按 'session' 处理）+ GroupMember 增
// 可选 allowsView?（「允许本组查看」开关投影，仅在线成员、未上报省略键）。除四个新
// 方法门槛外全部为可选字段/新增成员（旧节点对未知方法回 unsupported_method 可读降级），
// major 不动。
// 1.15.0（远端会话 session.* 三方法，spec momo-studio docs/specs/2026-12-27-remote-session-hub-1.15-design.md §4）：
// SESSION_RPC 增 session.send/session.stop/session.events（发起方→hub→目标节点定向转发：控制两线 +
// events 分页拉取）+ SessionFromNode {fromNodeId?}（hub 转发权威置位，覆盖客户端携带值）+
// SessionSendReq/Res、SessionStopReq/Res、SessionEventsReq/Res、SessionEventWire、SessionMessageHead
// （bodyTruncated?）、SessionRemoteAgent + 七个线上上限常量（SEND_BODY 32KiB / EVENTS_PAGE 500 条·2MiB·
// 信封 2.5MiB / HEAD_BODY 512KiB / EVENT_WIRE 2MiB / AGENTS 64）+ 转发超时两常量（events 30s、
// send·stop 15s）+ METHOD_REQUIRED_MINOR 三方法登记 15（低版本调用方由分发守卫回
// unsupported_method{requiredMinor:15}，既有条目零改动由快照锁钉住）。studio 镜像 hub/session-wire.ts
// 字段与本文件逐字一致；hub 路由与实现在设计稿 §5。major 不动。
// 1.14.0（验收继续 + 结构化交付物，spec moo-studio docs/specs/2026-11-18-acceptance-decision-ux-design.md §7）：
// TASK_RPC 增 task.continue（TaskContinueReq {taskId, requirement 1..4000}/TaskContinueRes {runNo}）、
// EVT 增 task.continued {taskId, runNo, requirement}；TaskReportPayload 增可选 deliverable（16 KiB 上限，
// hub 优先消费、缺省回落 reason-JSON 通道）。全部向后兼容新增（旧节点对未知字段/事件容忍，major 不动）。
// 1.13.0（远端会话帧投影，spec moo-studio docs/specs/2026-11-17-remote-session-view-redesign-design.md §4/§6）：
// view 会话查看新增「帧」投影形态——ViewFrame 类型族（frameId/seq/at/role/kind 五必键，
// kind ∈ text|tool|user|steer；text 帧带可选 streaming 标志，tool 帧带 ViewToolFrame 结构化
// 载荷）+ ViewFramePage（view.messages 的帧页响应形态）+ ViewTailFramesPayload（view.tail
// 上行的帧形态，与既有 events 形态并存）+ ViewSessionSummary 增可选 delegationId?（执行方
// sessions→tasks 联表回带——发起方定位链从标题猜改为精确匹配）+ ViewSubscribeReq/Res 增可选
// wire?: 2（逐订阅协商：请求声明 + 响应回显，leader 以回显为渲染路径判据）+ 新常量
// VIEW_FRAME_REQUIRED_MINOR=13（载荷能力门，沿 TASK_STEER 先例不入 METHOD_REQUIRED_MINOR
// ——无新 RPC 方法，旧节点对未知字段剥除、旧投影逐字节不变），hub 对 view 载荷透传零改动，
// major 不动。
// 1.12.0（task.steer 发起方指令通道，spec moo-studio docs/specs/2026-11-13-task-human-loop-lifecycle-design.md §8.2 steer 槽位）：
// TASK_RPC 增 task.steer（TaskSteerReq {taskId, message（trim 后 1..4000 字）}/
// TaskSteerRes {ok:true}）+ 事件 task.steered（TaskSteeredEvent {taskId, message}
// 定向→执行节点）+ METHOD_REQUIRED_MINOR['task.steer']=12 + 新常量
// TASK_STEER_REQUIRED_MINOR=12（已发布 1.11.0 pin 的节点没有该 handler，并入 11
// 会 unknown_method 歧义——独立 minor 12 无歧义可读降级）+ hub 行为三裁定：
// 来源 = by_node_id 单点权威（peer 组发起方允许 steer——任务指令非人工请求
// 转发，§8.6「不转发」仅限人工请求内容）；账本非终态放行且含 submitted
//（打回前补指令合法且有用）但不迁账本态（纯指令非状态事件，无幂等键）；
// worker 离线即拒 node_offline（指令时效性强，缓存重发语义弱）——除版本门与
// 新方法门槛外无既有载荷改动（1.11 peer 调任何已登记方法、发任何既有载荷
// 不受影响），major 不动。
// 1.11.0（任务生命周期 v2，spec moo-studio docs/specs/2026-11-13-task-human-loop-lifecycle-design.md §8）：
// 账本状态机增 submitted 态（run 完成提交、发起方验收的中间态——report 上报驱动进入，
// accept/reject 决定终局）+ 干预类型族（InterventionKind/InterventionStatus/InterventionAnswer/
// InterventionRequest/InterventionRecord）+ 干预四 RPC（task.intervene/task.accept/task.reject/
// task.interventions，minor 11 门槛登记）+ 干预五事件（task.intervention/task.interventionAnswered/
// task.submitted/task.accepted/task.rejected 及载荷接口）+ TaskAnswerReq 增可选 interventionId?/
// answer?（结构化答复：定位干预行 first_wins，旧 decision 写授权语义与可选性零变化）
// + TaskAnswerRes.disposition 增 'answered' + DelegationTask/TaskReportPayload/TaskRecord 增可选
// runNo?（1 起缺省 1，打回 +1）/TaskRecord 另增 submittedAt?/acceptedAt?/TaskReportPayload.status
// 增 'submitted' + TASK_HITL_REQUIRED_MINOR=11（载荷能力门，同 team/draft 门机制，不入
// METHOD_REQUIRED_MINOR）+ 错误码四枚（not_submitted/intervention_not_found/intervention_stale/
// forbidden_responder，只增不改义）——除版本门与新方法门槛外全部为可选字段/枚举扩值/新增
// 成员（1.10 peer 调任何已登记方法、发任何既有载荷不受影响），major 不动。
// 1.10.0（工作组平行模式，spec moo-studio docs/specs/2026-11-05-workgroup-peer-mode-design.md）：
// 组模型增可选 mode?（'leader-follower' 缺省 | 'peer'——group.create 载荷与 GroupInfo
// 投影；peer 组建组必带组长绑定空间）+ 绑定三 RPC（group.bind/group.unbind/
// group.setMirrorAccept，minor 10 门槛登记）+ GroupMember 增可选 bound?/
// boundWorkspaceName?/acceptsMirror?（group.list 投影）+ DelegationTask 增可选
// draft?:true 与 priority?（peer 组仅接受 draft 任务书——载荷白名单：draft 在场时
// agentSlug/team/dependsOn/permissionTier 任一键整包拒；lf 组拒 draft，模式纯净）
// + PEER_DELEGATION_REQUIRED_MINOR=10（draft 载荷能力非新方法，同 team 门机制）
// + task.report 载荷 status 增 'pending'（进度拍值——不改账本状态只转 progress，承载
// 草稿生命周期拍）+ progress.kind 枚举扩 'received'|'arranged'（草稿已接收/已安排）
// + MirrorRequest/MirrorApplyPayload 增可选 applyTo?:'binding'|'name'（peer 组镜像由 hub
// 权威置 'binding'——落目标绑定空间；lf 缺省 'name' 语义不变）+ GroupChangedEvent.kind
// 扩 'bound'（绑定/换绑/开关翻转组内广播）——除版本门外全部为可选字段/枚举扩值，
// hub 守卫按组模式分流（peer 组 task.delegate 放开为任意成员、task.cancel 放开为
// 发起者、view.* 全拒），major 不动。
// 1.9.0（M5.3 外派团队执行）：DelegationTask 增可选 team?（成员名单快照：members
// 2..8 项、每项 {name: 1..64, isLeader}、恰好 1 个 leader、与 agentSlug 互斥——
// 非法整包拒 bad_request，沿 dependsOn 先例；hub 不持久化，随 task.assigned 透传）
// + GroupMember 增可选 protoVer?（group.list 在线成员携带 hello 上报的协议版本
// ——studio 派发闸 / routingPrecheck nodeCaps 数据源）+ TEAM_DELEGATION_REQUIRED_MINOR
// =9（team 段为载荷能力非新方法，门槛在 hub handleDelegate 按目标节点 protoVer
// 权威门禁，不入 METHOD_REQUIRED_MINOR）——除版本门外全部为可选字段，无新 RPC
// 方法、无 METHOD_REQUIRED_MINOR 门槛登记（无 team 段的旧任务书零变化，1.8 peer
// 调任何已登记方法不受影响），major 不动。
// 1.8.0（M5.0 资源归属权威）：HubResourceMeta.ownerNodeId?（目录项归属投影——studio
//  「已发布」徽标与发布/下架按钮收敛的判定输入）+ ResourcePublishedEvent.ownerNodeId?
//  （发布事件携归属，studio 目录增量合并保留该字段）+ hello 载荷可选 nodeName?
//  （同步改名：不同且未占用 → 同事务刷 nodes.name + 本人 owner 资源 author）+ 错误码
//  name_conflict（hello 改名撞名拒绝，只增不改义）——除 name_conflict 外全部为可选
//  字段/事件载荷，无新 RPC 方法、无 METHOD_REQUIRED_MINOR 门槛登记（未知字段剥除对
//  旧节点天然宽容，1.7 peer 调任何已登记方法不受影响），major 不动。HTTP 403
//  not_owner 为 publish/unpublish 端点错误体扩展，不走 ws 错误码表。
// 1.7.0（M4.3 委派依赖透传）：DelegationTask 增可选 dependsOn?（leader 本地
//  任务 id 清单，纯透传不校验存在性——本地 id 跨节点无意义，worker 零消费；
//  hub 只做形状校验，非法整包拒）+ task.assigned 事件随 task 对象透传（既有
//  结构零改动）——可选字段，无新 RPC 方法、无 METHOD_REQUIRED_MINOR 门槛登记
//  （未知字段剥除对旧节点天然宽容，1.6 peer 调任何已登记方法不受影响），major 不动。
// 1.6.0（M4.2 多组终态）：view 订阅组锚定（订阅记录存显式 groupId +
//  view.appended 推送透传 groupId?）+ TaskRecord 增可选 groupId?（delegations
//  .group_id 既有列直接投影，零迁移）——全部为可选字段，无新 RPC 方法、无
//  METHOD_REQUIRED_MINOR 门槛登记（未知字段剥除对旧节点天然宽容，1.5 peer 调
//  任何已登记方法不受影响），major 不动。
// 1.5.0（M3.4 资源生命周期）：快照引用 SnapshotResourceRef.version?（B13 版本钉死，可选
// 透传）+ 目录 HubCatalog.revision（B10 持久化修订号）+ resource.unpublished 撤回事件（B12）
// ——全部为可选字段/事件，无新 RPC 方法、无 METHOD_REQUIRED_MINOR 门槛登记（事件与字段对
// 旧节点天然宽容：未知事件忽略、未知字段剥除），major 不动。
// 1.4.0（M3.2 远端可见性）：view.workspaces（远端空间清单）/ view.files（只读
// 文件树）两 RPC + 全部 view.* 请求可选 groupId（缺省 commonGroupId 旧路径）+
// view.files 限额常量——全部向后兼容新增（MC7：未知 method/字段容忍已验，major 不动）。
// 1.3.0（M3.1 HITL L2 远程代答）：task.answer RPC + waiting 一等态 + 决策列四字段
//  + task.answered 事件 + not_waiting/node_unsupported/answer_timeout 三错误码——
//  全部向后兼容新增（MC7：未知 method/字段容忍已验，major 不动）。
// 1.2.0（M2 工作组）：组/镜像/委派/查看 RPC 与事件、四错误码、快照 manifest 校验——
//  全部向后兼容新增（MC7：未知 method/字段容忍已验，major 不动）。
// 1.13.1（终审 C3b）：ViewMessagesReq 增可选 afterSeq?（wire:2 帧形态断线补拉
// 方向——fromSeq 向后翻页无法表达「取 seq 之后」；hub 对 view 载荷透传零改动）。
export const PROTOCOL_VERSION = '1.16.0';

export function majorOf(v: string): number | null {
  const m = /^(\d+)\./.exec(v);
  return m ? Number(m[1]) : null;
}

/** minor 提取：取 `major.minor` 的次段；无该段（如 `'1'`、`'x'`）返回 null。 */
export function minorOf(v: string): number | null {
  const m = /^(\d+)\.(\d+)/.exec(v);
  return m ? Number(m[2]) : null;
}

/** major 相等即兼容（minor/patch 向前兼容由「未知字段容忍」保证）。 */
export function isCompatible(client: string, server: string): boolean {
  const a = majorOf(client);
  const b = majorOf(server);
  return a !== null && b !== null && a === b;
}

/**
 * 能力门槛判定（M3.0 §3.1 语义分层）：minor = 向后兼容的新增（新方法、新可选字段），
 * 同一 major 内 minor 越高能力越多。peer 与本协议包 major 相等且 peer minor ≥
 * requiredMinor 即视为支持该能力；任何非法版本串（major/minor 解析失败）一律 false。
 */
export function protocolSupports(peerVersion: string, requiredMinor: number): boolean {
  const peerMajor = majorOf(peerVersion);
  const peerMinor = minorOf(peerVersion);
  const selfMajor = majorOf(PROTOCOL_VERSION);
  return peerMajor !== null && peerMinor !== null && selfMajor !== null
    && peerMajor === selfMajor && peerMinor >= requiredMinor;
}
