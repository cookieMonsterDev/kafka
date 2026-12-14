// @vitest-environment happy-dom
import { act, cleanup, renderHook } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { MessageRecord } from '../../shared/contracts/message';
import { startMessageTail, type MessageTailHandlers } from './message-tail';
import { useMessageTail } from './sse';

vi.mock('./message-tail', () => ({ startMessageTail: vi.fn() }));

const startMessageTailMock = vi.mocked(startMessageTail);
const stopTail = vi.fn();
let handlers: MessageTailHandlers | undefined;

function record(offset: number): MessageRecord {
  return {
    partition: 0,
    offset: String(offset),
    timestamp: '1700000000000',
    key: null,
    value: null,
    headers: {},
    size: 0,
  };
}

function receive(...offsets: number[]): void {
  for (const offset of offsets) handlers?.onMessage(record(offset));
}

function offsetsOf(messages: readonly MessageRecord[]): string[] {
  return messages.map((message) => message.offset);
}

/** Runs one animation frame inside `act`, so React applies the batched state update. */
function nextFrame(): void {
  act(() => {
    vi.advanceTimersToNextFrame();
  });
}

beforeEach(() => {
  vi.useFakeTimers({ toFake: ['requestAnimationFrame', 'cancelAnimationFrame', 'performance'] });
  startMessageTailMock.mockImplementation((_url, tailHandlers) => {
    handlers = tailHandlers;
    return stopTail;
  });
});

afterEach(() => {
  cleanup();
  vi.useRealTimers();
  vi.clearAllMocks();
  handlers = undefined;
});

describe('useMessageTail', () => {
  it('applies the messages received during a frame together at the next frame', () => {
    let renders = 0;
    const { result } = renderHook(() => {
      renders += 1;
      return useMessageTail('/api/tail');
    });
    const rendersBefore = renders;

    receive(1, 2, 3);
    expect(result.current.messages).toEqual([]);

    nextFrame();
    expect(offsetsOf(result.current.messages)).toEqual(['1', '2', '3']);
    expect(renders - rendersBefore).toBe(1);
  });

  it('keeps only the newest maxMessages', () => {
    const { result } = renderHook(() => useMessageTail('/api/tail', { maxMessages: 3 }));

    receive(1, 2);
    nextFrame();
    receive(3, 4, 5, 6, 7);
    nextFrame();

    expect(offsetsOf(result.current.messages)).toEqual(['5', '6', '7']);
  });

  it('clear() also drops messages waiting for the next frame', () => {
    const { result } = renderHook(() => useMessageTail('/api/tail'));
    receive(1);
    nextFrame();

    receive(2);
    act(() => {
      result.current.clear();
    });
    nextFrame();

    expect(result.current.messages).toEqual([]);
  });

  it('stops the tail and the pending frame on unmount', () => {
    const { unmount } = renderHook(() => useMessageTail('/api/tail'));
    receive(1);

    expect(vi.getTimerCount()).toBe(1);

    unmount();

    expect(stopTail).toHaveBeenCalledOnce();
    expect(vi.getTimerCount()).toBe(0);
  });

  it('stays disconnected without a URL', () => {
    renderHook(() => useMessageTail(null));

    expect(startMessageTailMock).not.toHaveBeenCalled();
  });
});
