// 1.15.0 / 1.16.0 协议增量契约锁：session.* 七方法名、门槛与线上上限常量
// （spec momo-studio docs/specs/2026-12-27-remote-session-hub-1.15-design.md §4 与
// docs/specs/2026-12-30-remote-session-step2-step3-design.md §3）。
// 末尾另有一组协议源码形态锁（session.* 导出名集合与声明顺序——没有运行时可观测面，按源码锁定）。
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { describe, expect, it } from 'vitest';
import * as protocol from 'momo-hub-protocol';
import {
  METHOD_REQUIRED_MINOR, PROTOCOL_VERSION, RPC, SESSION_RPC, SESSION_RPC_REQUIRED_MINOR,
  SESSION_AGENTS_MAX, SESSION_CONTROL_FORWARD_TIMEOUT_MS, SESSION_EVENT_WIRE_MAX,
  SESSION_EVENTS_FORWARD_TIMEOUT_MS, SESSION_EVENTS_PAGE_BYTES_MAX, SESSION_EVENTS_PAGE_ENVELOPE_MAX,
  SESSION_EVENTS_PAGE_MAX, SESSION_HEAD_BODY_MAX, SESSION_OPEN_MEMBERS_MAX, SESSION_OPEN_TITLE_MAX,
  SESSION_OPEN_WORKSPACE_MAX, SESSION_SEND_BODY_MAX,
  protocolSupports,
} from 'momo-hub-protocol';

describe('session.* 协议增量（1.15.0 + 1.16.0）', () => {
  it('PROTOCOL_VERSION 升到 1.16.0', () => { expect(PROTOCOL_VERSION).toBe('1.16.0'); });
  it('session.* 七方法名稳定；三老方法门槛 15、四新方法门槛 16', () => {
    expect(RPC.session).toEqual({
      send: 'session.send', stop: 'session.stop', events: 'session.events',
      open: 'session.open', intervene: 'session.intervene', interventions: 'session.interventions', answer: 'session.answer',
    });
    expect(SESSION_RPC_REQUIRED_MINOR).toBe(15);
    // 步 1 三方法门槛 15（SESSION_RPC_REQUIRED_MINOR 即它们的门槛）
    for (const m of [SESSION_RPC.send, SESSION_RPC.stop, SESSION_RPC.events]) {
      expect(METHOD_REQUIRED_MINOR[m]).toBe(15);
    }
    // 1.16.0 四新方法门槛各 16
    for (const m of [SESSION_RPC.open, SESSION_RPC.intervene, SESSION_RPC.interventions, SESSION_RPC.answer]) {
      expect(METHOD_REQUIRED_MINOR[m]).toBe(16);
    }
    expect(protocolSupports('1.14.0', SESSION_RPC_REQUIRED_MINOR)).toBe(false);
    expect(protocolSupports('1.15.0', SESSION_RPC_REQUIRED_MINOR)).toBe(true);
    // 四新方法的门槛判定：1.15 调用方不可用、1.16 调用方可读升级
    expect(protocolSupports('1.15.0', 16)).toBe(false);
    expect(protocolSupports('1.16.0', 16)).toBe(true);
  });
  it('线上上限常量与设计稿一致', () => {
    expect(SESSION_EVENTS_PAGE_MAX).toBe(500);
    expect(SESSION_EVENTS_PAGE_BYTES_MAX).toBe(2 * 1024 * 1024);
    expect(SESSION_EVENTS_PAGE_ENVELOPE_MAX).toBe(2_621_440);
    expect(SESSION_HEAD_BODY_MAX).toBe(512 * 1024);
    expect(SESSION_EVENT_WIRE_MAX).toBe(2 * 1024 * 1024);
    expect(SESSION_AGENTS_MAX).toBe(64);
    expect(SESSION_SEND_BODY_MAX).toBe(32 * 1024);
    expect(SESSION_EVENTS_FORWARD_TIMEOUT_MS).toBe(30_000);
    expect(SESSION_CONTROL_FORWARD_TIMEOUT_MS).toBe(15_000);
    // 1.16.0 步 3（直接新建）三个新上限
    expect(SESSION_OPEN_TITLE_MAX).toBe(200);
    expect(SESSION_OPEN_WORKSPACE_MAX).toBe(255);
    expect(SESSION_OPEN_MEMBERS_MAX).toBe(8);
  });
});

// ────────────────────────────────────────────────────────────────────────────
// 协议源码形态锁：session.* 的导出名集合与声明顺序没有运行时可观测面，按源码锁定。
// 读的是仓根 src/（协议单源；hub 测试消费的 dist 是它的编译产物）。
// ────────────────────────────────────────────────────────────────────────────

const protocolSource = (file: string): string => readFileSync(join(__dirname, '../../../src', file), 'utf8');

describe('协议源码形态锁', () => {
  it('session.* 的线上上限常量恰是这十个、转发超时常量恰是这两个（两类各自成集合，不混计）', () => {
    const upperBounds = Object.keys(protocol).filter((k) => /^SESSION_.*_MAX$/.test(k)).sort();
    const forwardTimeouts = Object.keys(protocol).filter((k) => /^SESSION_.*_FORWARD_TIMEOUT_MS$/.test(k)).sort();
    expect(upperBounds).toEqual([
      'SESSION_AGENTS_MAX', 'SESSION_EVENTS_PAGE_BYTES_MAX', 'SESSION_EVENTS_PAGE_ENVELOPE_MAX',
      'SESSION_EVENTS_PAGE_MAX', 'SESSION_EVENT_WIRE_MAX', 'SESSION_HEAD_BODY_MAX',
      'SESSION_OPEN_MEMBERS_MAX', 'SESSION_OPEN_TITLE_MAX', 'SESSION_OPEN_WORKSPACE_MAX',
      'SESSION_SEND_BODY_MAX',
    ]);
    expect(forwardTimeouts).toEqual(['SESSION_CONTROL_FORWARD_TIMEOUT_MS', 'SESSION_EVENTS_FORWARD_TIMEOUT_MS']);
  });

  it('src/session.ts 的导出顺序与设计稿 §4.2 + 步 2/步 3 增量逐字对应：§4.2 的常量与类型按原序出现，1.16.0 的三常量接在 §4.2 常量段之后、六组新类型接在 SessionEventsRes 之后，两个转发超时常量恒排最后', () => {
    const designOrder = [
      'SESSION_RPC', 'SESSION_RPC_REQUIRED_MINOR', 'SESSION_SEND_BODY_MAX', 'SESSION_EVENTS_PAGE_MAX',
      'SESSION_EVENTS_PAGE_BYTES_MAX', 'SESSION_EVENTS_PAGE_ENVELOPE_MAX', 'SESSION_HEAD_BODY_MAX',
      'SESSION_EVENT_WIRE_MAX', 'SESSION_AGENTS_MAX', 'SESSION_OPEN_TITLE_MAX', 'SESSION_OPEN_WORKSPACE_MAX',
      'SESSION_OPEN_MEMBERS_MAX', 'SessionRemoteAgent', 'SessionFromNode', 'SessionSendReq',
      'SessionSendRes', 'SessionStopReq', 'SessionStopRes', 'SessionEventsReq', 'SessionEventWire',
      'SessionMessageHead', 'SessionEventsRes', 'SessionOpenTarget', 'SessionOpenReq', 'SessionOpenRes',
      'SessionInterveneReq', 'SessionInterveneRes', 'SessionInterventionsReq', 'SessionInterventionsRes',
      'SessionAnswerReq', 'SessionAnswerRes',
    ];
    const exported = [...protocolSource('session.ts').matchAll(/^export (?:const|interface|type) (\w+)/gm)].map((m) => m[1] ?? '');
    // 精确集合 + 顺序：多一个导出、少一个、顺序变都红（不再先过滤再比）
    expect(exported).toEqual([...designOrder, 'SESSION_EVENTS_FORWARD_TIMEOUT_MS', 'SESSION_CONTROL_FORWARD_TIMEOUT_MS']);
    const at = (name: string): number => exported.indexOf(name);
    expect(at('SESSION_EVENTS_FORWARD_TIMEOUT_MS'), 'SESSION_EVENTS_FORWARD_TIMEOUT_MS 应在 SessionEventsRes 之后').toBeGreaterThan(at('SessionEventsRes'));
    expect(at('SESSION_CONTROL_FORWARD_TIMEOUT_MS'), 'SESSION_CONTROL_FORWARD_TIMEOUT_MS 应在 SessionEventsRes 之后').toBeGreaterThan(at('SessionEventsRes'));
  });
});
