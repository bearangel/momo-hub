// 1.15.0 协议增量契约锁：session.* 三方法名、门槛与线上上限常量
// （spec momo-studio docs/specs/2026-12-27-remote-session-hub-1.15-design.md §4）。
// 末尾另有一组协议源码形态锁（注释里的个数与声明顺序——没有运行时可观测面，按源码锁定）。
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { describe, expect, it } from 'vitest';
import * as protocol from 'momo-hub-protocol';
import {
  METHOD_REQUIRED_MINOR, PROTOCOL_VERSION, RPC, SESSION_RPC, SESSION_RPC_REQUIRED_MINOR,
  SESSION_AGENTS_MAX, SESSION_CONTROL_FORWARD_TIMEOUT_MS, SESSION_EVENT_WIRE_MAX,
  SESSION_EVENTS_FORWARD_TIMEOUT_MS, SESSION_EVENTS_PAGE_BYTES_MAX, SESSION_EVENTS_PAGE_ENVELOPE_MAX,
  SESSION_EVENTS_PAGE_MAX, SESSION_HEAD_BODY_MAX, SESSION_SEND_BODY_MAX,
  protocolSupports,
} from 'momo-hub-protocol';

describe('session.* 协议增量（1.15.0）', () => {
  it('PROTOCOL_VERSION 升到 1.15.0', () => { expect(PROTOCOL_VERSION).toBe('1.15.0'); });
  it('session.* 三方法名稳定，门槛 15', () => {
    expect(RPC.session).toEqual({ send: 'session.send', stop: 'session.stop', events: 'session.events' });
    expect(SESSION_RPC_REQUIRED_MINOR).toBe(15);
    for (const m of Object.values(SESSION_RPC)) expect(METHOD_REQUIRED_MINOR[m]).toBe(15);
    expect(protocolSupports('1.14.0', SESSION_RPC_REQUIRED_MINOR)).toBe(false);
    expect(protocolSupports('1.15.0', SESSION_RPC_REQUIRED_MINOR)).toBe(true);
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
  });
});

// ────────────────────────────────────────────────────────────────────────────
// 协议源码形态锁：注释里记的个数与声明顺序没有运行时可观测面，按源码锁定。
// 读的是仓根 src/（协议单源；hub 测试消费的 dist 是它的编译产物）。
// ────────────────────────────────────────────────────────────────────────────

const protocolSource = (file: string): string => readFileSync(join(__dirname, '../../../src', file), 'utf8');

/** 中文数词转数值——version.ts 的版本说明用中文数词记个数。 */
const CN_NUMERAL: Record<string, number> = { 一: 1, 二: 2, 两: 2, 三: 3, 四: 4, 五: 5, 六: 6, 七: 7, 八: 8, 九: 9, 十: 10 };

describe('协议源码形态锁', () => {
  it('version.ts 版本说明记的「N 个线上上限常量」「转发超时 N 常量」同实际导出数一致（上限常量与转发超时是两类，不混计）', () => {
    const note = protocolSource('version.ts');
    const upperBounds = Object.keys(protocol).filter((k) => /^SESSION_.*_MAX$/.test(k)).sort();
    const forwardTimeouts = Object.keys(protocol).filter((k) => /^SESSION_.*_FORWARD_TIMEOUT_MS$/.test(k)).sort();
    expect(upperBounds).toEqual([
      'SESSION_AGENTS_MAX', 'SESSION_EVENTS_PAGE_BYTES_MAX', 'SESSION_EVENTS_PAGE_ENVELOPE_MAX',
      'SESSION_EVENTS_PAGE_MAX', 'SESSION_EVENT_WIRE_MAX', 'SESSION_HEAD_BODY_MAX', 'SESSION_SEND_BODY_MAX',
    ]);
    expect(forwardTimeouts).toEqual(['SESSION_CONTROL_FORWARD_TIMEOUT_MS', 'SESSION_EVENTS_FORWARD_TIMEOUT_MS']);
    const boundsNote = /([一二两三四五六七八九十]+)个线上上限常量/.exec(note);
    const timeoutNote = /转发超时([一二两三四五六七八九十]+)常量/.exec(note);
    expect(boundsNote, 'version.ts 的版本说明里应有「N 个线上上限常量」').not.toBeNull();
    expect(timeoutNote, 'version.ts 的版本说明里应有「转发超时 N 常量」').not.toBeNull();
    expect(CN_NUMERAL[boundsNote![1]!], '线上上限常量个数').toBe(upperBounds.length);
    expect(CN_NUMERAL[timeoutNote![1]!], '转发超时常量个数').toBe(forwardTimeouts.length);
  });

  it('src/session.ts 的导出顺序与设计稿 §4.2 逐字对应：§4.2 的常量与类型按原序出现，两个转发超时常量排在 SessionEventsRes 之后（§4.2 那一段在文件里连续）', () => {
    const designOrder = [
      'SESSION_RPC', 'SESSION_RPC_REQUIRED_MINOR', 'SESSION_SEND_BODY_MAX', 'SESSION_EVENTS_PAGE_MAX',
      'SESSION_EVENTS_PAGE_BYTES_MAX', 'SESSION_EVENTS_PAGE_ENVELOPE_MAX', 'SESSION_HEAD_BODY_MAX',
      'SESSION_EVENT_WIRE_MAX', 'SESSION_AGENTS_MAX', 'SessionRemoteAgent', 'SessionFromNode', 'SessionSendReq',
      'SessionSendRes', 'SessionStopReq', 'SessionStopRes', 'SessionEventsReq', 'SessionEventWire',
      'SessionMessageHead', 'SessionEventsRes',
    ];
    const exported = [...protocolSource('session.ts').matchAll(/^export (?:const|interface) (\w+)/gm)].map((m) => m[1] ?? '');
    expect(exported.filter((n) => designOrder.includes(n))).toEqual(designOrder);
    const at = (name: string): number => exported.indexOf(name);
    expect(at('SESSION_EVENTS_FORWARD_TIMEOUT_MS'), 'SESSION_EVENTS_FORWARD_TIMEOUT_MS 应在 SessionEventsRes 之后').toBeGreaterThan(at('SessionEventsRes'));
    expect(at('SESSION_CONTROL_FORWARD_TIMEOUT_MS'), 'SESSION_CONTROL_FORWARD_TIMEOUT_MS 应在 SessionEventsRes 之后').toBeGreaterThan(at('SessionEventsRes'));
  });
});
