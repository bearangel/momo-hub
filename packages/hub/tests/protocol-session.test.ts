// 1.15.0 协议增量契约锁：session.* 三方法名、门槛与线上上限常量
// （spec momo-studio docs/specs/2026-12-27-remote-session-hub-1.15-design.md §4）。
import { describe, expect, it } from 'vitest';
import {
  METHOD_REQUIRED_MINOR, PROTOCOL_VERSION, RPC, SESSION_RPC, SESSION_RPC_REQUIRED_MINOR,
  SESSION_AGENTS_MAX, SESSION_CONTROL_FORWARD_TIMEOUT_MS, SESSION_EVENT_WIRE_MAX,
  SESSION_EVENTS_FORWARD_TIMEOUT_MS, SESSION_EVENTS_PAGE_BYTES_MAX, SESSION_EVENTS_PAGE_ENVELOPE_MAX,
  SESSION_EVENTS_PAGE_MAX, SESSION_HEAD_BODY_MAX, SESSION_SEND_BODY_MAX,
} from 'momo-hub-protocol';

describe('session.* 协议增量（1.15.0）', () => {
  it('PROTOCOL_VERSION 升到 1.15.0', () => { expect(PROTOCOL_VERSION).toBe('1.15.0'); });
  it('session.* 三方法名稳定，门槛 15', () => {
    expect(RPC.session).toEqual({ send: 'session.send', stop: 'session.stop', events: 'session.events' });
    expect(SESSION_RPC_REQUIRED_MINOR).toBe(15);
    for (const m of Object.values(SESSION_RPC)) expect(METHOD_REQUIRED_MINOR[m]).toBe(15);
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
