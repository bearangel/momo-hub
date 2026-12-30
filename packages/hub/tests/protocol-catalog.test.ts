// RPC/事件目录与版本协商契约锁。
import { describe, expect, it } from 'vitest';
import { METHOD_REQUIRED_MINOR, PROTOCOL_VERSION, SESSION_RPC, isCompatible, majorOf, RPC, EVT } from 'momo-hub-protocol';

// 1.15.0 之前的既有门槛全表快照（基线 a036434，改前由 dist 产物打印取得，键按字典序）——
// session.* 七方法登记之外，任何既有键的增删或值漂移都会在这里红。
const METHOD_REQUIRED_MINOR_BASELINE: Record<string, number> = {
  'group.bind': 10,
  'group.create': 2,
  'group.invite': 2,
  'group.join': 2,
  'group.leave': 2,
  'group.list': 2,
  'group.setMirrorAccept': 10,
  'group.transfer': 2,
  'group.unbind': 10,
  'hello': 2,
  'ping': 2,
  'task.accept': 11,
  'task.answer': 3,
  'task.cancel': 2,
  'task.continue': 14,
  'task.delegate': 2,
  'task.intervene': 11,
  'task.interventions': 11,
  'task.list': 2,
  'task.reject': 11,
  'task.steer': 12,
  'view.consent': 2,
  'view.files': 4,
  'view.messages': 2,
  'view.sessions': 2,
  'view.subscribe': 2,
  'view.tail': 2,
  'view.tasks': 2,
  'view.unsubscribe': 2,
  'view.workspace': 2,
  'view.workspaces': 4,
  'workspace.mirror': 2,
  'workspace.snapshots': 2,
};

describe('版本协商', () => {
  it('major 相等即兼容；不等不兼容；畸形版本号不兼容', () => {
    expect(isCompatible('1.0.0', '1.9.9')).toBe(true);
    expect(isCompatible('1.0.0', '2.0.0')).toBe(false);
    expect(isCompatible('abc', '1.0.0')).toBe(false);
    expect(majorOf('3.2.1')).toBe(3);
    expect(majorOf('x')).toBeNull();
  });
  it('PROTOCOL_VERSION 起点 1.x', () => {
    expect(majorOf(PROTOCOL_VERSION)).toBe(1);
  });
});

describe('目录常量', () => {
  it('RPC/EVT 方法名稳定（wire 契约，改名即破坏性）', () => {
    expect(RPC.hello).toBe('hello');
    expect(RPC.ping).toBe('ping');
    expect(EVT.nodeOnline).toBe('node.online');
    expect(EVT.nodeOffline).toBe('node.offline');
  });
});

describe('既有门槛快照锁（1.15.0 前）', () => {
  it('METHOD_REQUIRED_MINOR 去掉七个 session.* 键后与改前全表逐项相等', () => {
    const current: Record<string, number> = { ...METHOD_REQUIRED_MINOR };
    for (const m of Object.values(SESSION_RPC)) delete current[m];
    // 键集先行（新增/丢失非 session 键给出更直观的 diff），再逐项比值
    expect(Object.keys(current).sort()).toEqual(Object.keys(METHOD_REQUIRED_MINOR_BASELINE).sort());
    expect(current).toEqual(METHOD_REQUIRED_MINOR_BASELINE);
  });
  it('1.16.0 四个新方法都在 SESSION_RPC 里（快照剔除随 SESSION_RPC 自动覆盖，防回退）', () => {
    const rpcValues = Object.values(SESSION_RPC);
    for (const m of ['session.open', 'session.intervene', 'session.interventions', 'session.answer']) {
      expect(rpcValues, `四新方法 ${m} 必须登记在 SESSION_RPC，否则快照剔除漏掉它、基线比对误绿`).toContain(m);
    }
  });
});
