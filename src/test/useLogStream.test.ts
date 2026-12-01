import { renderHook, act } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import {
  computeBackoffWithJitter,
  FLUSH_INTERVAL_MS,
  MAX_CLIENT_BUFFER,
  useLogStream,
} from '@/hooks/useLogStream';

class MockEventSource {
  static instances: MockEventSource[] = [];
  url: string;
  onopen: ((ev: Event) => void) | null = null;
  onerror: ((ev: Event) => void) | null = null;
  closed = false;
  private listeners = new Map<string, Array<(ev: Event) => void>>();

  constructor(url: string) {
    this.url = url;
    MockEventSource.instances.push(this);
  }

  addEventListener(type: string, cb: (ev: Event) => void) {
    const list = this.listeners.get(type) ?? [];
    list.push(cb);
    this.listeners.set(type, list);
  }

  removeEventListener(type: string, cb: (ev: Event) => void) {
    const list = this.listeners.get(type) ?? [];
    this.listeners.set(
      type,
      list.filter((item) => item !== cb),
    );
  }

  dispatchCustomEvent(type: string, data: unknown, lastEventId?: string) {
    const event = new MessageEvent(type, {
      data: JSON.stringify(data),
      lastEventId: lastEventId ?? '',
    });
    for (const cb of this.listeners.get(type) ?? []) {
      cb(event);
    }
  }

  triggerOpen() {
    this.onopen?.(new Event('open'));
  }

  triggerError() {
    this.onerror?.(new Event('error'));
  }

  close() {
    this.closed = true;
  }
}

function makeApiLog(seq: number) {
  return {
    id: `live-${seq}`,
    seq,
    timestamp: '2026-12-01 12:00:00',
    service: 'APIGateway',
    log_level: 'INFO',
    message: `Request ${seq} ok`,
    prediction: 'Normal',
    confidence: 0.2,
    source: 'ML',
    detection_reason: 'Normal',
  };
}

describe('useLogStream', () => {
  beforeEach(() => {
    vi.useFakeTimers();
    MockEventSource.instances = [];
    vi.stubGlobal('EventSource', MockEventSource);
    vi.stubGlobal(
      'fetch',
      vi.fn().mockRejectedValue(new Error('backend offline')),
    );
  });

  afterEach(() => {
    vi.unstubAllGlobals();
    vi.useRealTimers();
  });

  it('batches incoming log events and flushes at most every 250ms', () => {
    let renderCount = 0;
    const { result } = renderHook(() => {
      renderCount += 1;
      return useLogStream({ enabled: true });
    });

    const es = MockEventSource.instances[0];
    act(() => {
      es.triggerOpen();
    });
    const rendersAfterOpen = renderCount;

    act(() => {
      for (let i = 1; i <= 25; i++) {
        es.dispatchCustomEvent('log', makeApiLog(i), String(i));
      }
    });

    // Before the 250ms flush window completes, entries should not have updated per-line
    expect(result.current.entries).toHaveLength(0);

    act(() => {
      vi.advanceTimersByTime(FLUSH_INTERVAL_MS);
    });

    expect(result.current.entries).toHaveLength(25);
    expect(result.current.entries[0].id).toBe('live-1');
    expect(result.current.entries[24].id).toBe('live-25');
    expect(renderCount - rendersAfterOpen).toBe(1);
  });

  it('computes exponential backoff with jitter and falls back to polling after 3 failures', async () => {
    vi.spyOn(Math, 'random').mockReturnValue(0.5); // jitter factor = 1.0
    expect(computeBackoffWithJitter(0)).toBe(500);
    expect(computeBackoffWithJitter(1)).toBe(1000);
    expect(computeBackoffWithJitter(2)).toBe(2000);
    expect(computeBackoffWithJitter(10)).toBe(15000);

    const { result } = renderHook(() => useLogStream({ enabled: true }));
    const es1 = MockEventSource.instances[0];
    act(() => {
      es1.triggerOpen();
      es1.dispatchCustomEvent('log', makeApiLog(42), '42');
      vi.advanceTimersByTime(FLUSH_INTERVAL_MS);
    });

    // Failure 1 -> reconnecting after 500ms with last_event_id=42
    act(() => {
      es1.triggerError();
    });
    expect(result.current.status).toBe('reconnecting');

    act(() => {
      vi.advanceTimersByTime(500);
    });
    expect(MockEventSource.instances).toHaveLength(2);
    const es2 = MockEventSource.instances[1];
    expect(es2.url).toContain('last_event_id=42');

    // Failure 2 -> reconnecting after 1000ms
    act(() => {
      es2.triggerError();
    });
    expect(result.current.status).toBe('reconnecting');

    act(() => {
      vi.advanceTimersByTime(1000);
    });
    expect(MockEventSource.instances).toHaveLength(3);
    const es3 = MockEventSource.instances[2];

    // Failure 3 -> degrades to offline polling fallback
    await act(async () => {
      es3.triggerError();
      await Promise.resolve();
    });

    expect(result.current.status).toBe('offline');
    expect(result.current.isPollingFallback).toBe(true);
    expect(fetch).toHaveBeenCalled();
  });

  it('buffers new events while paused and merges them on resume', () => {
    const { result } = renderHook(() => useLogStream({ enabled: true }));
    const es = MockEventSource.instances[0];

    act(() => {
      es.triggerOpen();
      es.dispatchCustomEvent('log', makeApiLog(1), '1');
      vi.advanceTimersByTime(FLUSH_INTERVAL_MS);
    });
    expect(result.current.entries).toHaveLength(1);

    act(() => {
      result.current.pause();
    });
    expect(result.current.status).toBe('paused');

    act(() => {
      es.dispatchCustomEvent('log', makeApiLog(2), '2');
      es.dispatchCustomEvent('log', makeApiLog(3), '3');
      vi.advanceTimersByTime(FLUSH_INTERVAL_MS);
    });

    // Visible entries remain frozen while paused, new count increments
    expect(result.current.entries).toHaveLength(1);
    expect(result.current.pausedNewCount).toBe(2);

    act(() => {
      result.current.resume();
    });

    expect(result.current.status).toBe('live');
    expect(result.current.pausedNewCount).toBe(0);
    expect(result.current.entries.map((e) => e.id)).toEqual([
      'live-1',
      'live-2',
      'live-3',
    ]);
  });

  it('caps the client buffer at 2000 entries', () => {
    const { result } = renderHook(() => useLogStream({ enabled: true }));
    const es = MockEventSource.instances[0];

    act(() => {
      es.triggerOpen();
      for (let i = 1; i <= MAX_CLIENT_BUFFER + 150; i++) {
        es.dispatchCustomEvent('log', makeApiLog(i), String(i));
      }
      vi.advanceTimersByTime(FLUSH_INTERVAL_MS);
    });

    expect(result.current.entries).toHaveLength(MAX_CLIENT_BUFFER);
    expect(result.current.entries[0].id).toBe('live-151');
    expect(result.current.entries[MAX_CLIENT_BUFFER - 1].id).toBe(
      `live-${MAX_CLIENT_BUFFER + 150}`,
    );
  });
});
