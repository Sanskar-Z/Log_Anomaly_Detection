import { useCallback, useEffect, useRef, useState } from 'react';
import {
  apiLogToLogEntry,
  fetchLogs,
  fetchStats,
  getStreamLogsUrl,
  type ApiLogEntry,
  type StreamStatsEvent,
} from '@/api/logApi';
import { LogEntry, StreamConnectionStatus } from '@/types/dataTypes';

export const MAX_CLIENT_BUFFER = 2000;
export const FLUSH_INTERVAL_MS = 250;
export const MAX_SSE_FAILURES = 3;
export const POLL_FALLBACK_INTERVAL_MS = 3000;

export interface UseLogStreamOptions {
  enabled?: boolean;
  minLevel?: string;
  onlyAnomalies?: boolean;
  initialEntries?: LogEntry[];
  onHighConfidenceAnomaly?: (entry: LogEntry) => void;
}

export interface UseLogStreamResult {
  status: StreamConnectionStatus;
  entries: LogEntry[];
  stats: StreamStatsEvent | null;
  linesPerSec: number;
  droppedCount: number;
  modelLoaded: boolean | null;
  pausedNewCount: number;
  isPollingFallback: boolean;
  pause: () => void;
  resume: () => void;
  clear: () => void;
}

export function computeBackoffWithJitter(attempt: number, baseMs = 500, maxMs = 15000): number {
  const exp = Math.min(maxMs, baseMs * Math.pow(2, Math.max(0, attempt)));
  const jitter = 0.75 + Math.random() * 0.5;
  return Math.round(exp * jitter);
}

function appendCappedEntries(existing: LogEntry[], incoming: LogEntry[]): LogEntry[] {
  if (incoming.length === 0) return existing;
  const seen = new Set(existing.map((e) => e.id));
  const merged = [...existing];
  for (const entry of incoming) {
    if (!seen.has(entry.id)) {
      seen.add(entry.id);
      merged.push(entry);
    }
  }
  if (merged.length > MAX_CLIENT_BUFFER) {
    return merged.slice(merged.length - MAX_CLIENT_BUFFER);
  }
  return merged;
}

export function useLogStream(options: UseLogStreamOptions = {}): UseLogStreamResult {
  const {
    enabled = true,
    minLevel,
    onlyAnomalies = false,
    initialEntries,
    onHighConfidenceAnomaly,
  } = options;

  const [status, setStatus] = useState<StreamConnectionStatus>(
    enabled ? 'connecting' : 'offline',
  );
  const [entries, setEntries] = useState<LogEntry[]>(() =>
    initialEntries ? initialEntries.slice(-MAX_CLIENT_BUFFER) : [],
  );
  const [stats, setStats] = useState<StreamStatsEvent | null>(null);
  const [linesPerSec, setLinesPerSec] = useState(0);
  const [droppedCount, setDroppedCount] = useState(0);
  const [modelLoaded, setModelLoaded] = useState<boolean | null>(null);
  const [pausedNewCount, setPausedNewCount] = useState(0);
  const [isPollingFallback, setIsPollingFallback] = useState(false);

  const isPausedRef = useRef(false);
  const pendingLogsRef = useRef<LogEntry[]>([]);
  const pausedBufferRef = useRef<LogEntry[]>([]);
  const flushTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const reconnectTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const pollTimerRef = useRef<ReturnType<typeof setInterval> | null>(null);
  const eventSourceRef = useRef<EventSource | null>(null);
  const lastEventIdRef = useRef<number | null>(null);
  const failuresRef = useRef(0);
  const lastSeededRef = useRef<LogEntry[] | undefined>(initialEntries);
  const onAnomalyRef = useRef(onHighConfidenceAnomaly);
  onAnomalyRef.current = onHighConfidenceAnomaly;

  const flushPending = useCallback(() => {
    flushTimerRef.current = null;
    const batch = pendingLogsRef.current;
    if (batch.length === 0) return;
    pendingLogsRef.current = [];

    if (isPausedRef.current) {
      const nextPaused = appendCappedEntries(pausedBufferRef.current, batch);
      pausedBufferRef.current = nextPaused;
      setPausedNewCount((prev) => prev + batch.length);
      return;
    }

    setEntries((prev) => appendCappedEntries(prev, batch));
  }, []);

  const scheduleFlush = useCallback(() => {
    if (flushTimerRef.current !== null) return;
    flushTimerRef.current = setTimeout(flushPending, FLUSH_INTERVAL_MS);
  }, [flushPending]);

  const pause = useCallback(() => {
    isPausedRef.current = true;
    setStatus('paused');
  }, []);

  const resume = useCallback(() => {
    isPausedRef.current = false;
    const buffered = pausedBufferRef.current;
    pausedBufferRef.current = [];
    setPausedNewCount(0);
    if (buffered.length > 0) {
      setEntries((prev) => appendCappedEntries(prev, buffered));
    }
    setStatus(isPollingFallback ? 'offline' : eventSourceRef.current ? 'live' : 'connecting');
  }, [isPollingFallback]);

  const clear = useCallback(() => {
    pendingLogsRef.current = [];
    pausedBufferRef.current = [];
    setPausedNewCount(0);
    setEntries([]);
  }, []);

  useEffect(() => {
    if (
      initialEntries &&
      initialEntries.length > 0 &&
      initialEntries !== lastSeededRef.current
    ) {
      lastSeededRef.current = initialEntries;
      setEntries((prev) =>
        prev.length === 0
          ? initialEntries.slice(-MAX_CLIENT_BUFFER)
          : appendCappedEntries(prev, initialEntries),
      );
    }
  }, [initialEntries]);

  useEffect(() => {
    if (!enabled) {
      if (eventSourceRef.current) {
        eventSourceRef.current.close();
        eventSourceRef.current = null;
      }
      if (reconnectTimerRef.current) {
        clearTimeout(reconnectTimerRef.current);
        reconnectTimerRef.current = null;
      }
      if (pollTimerRef.current) {
        clearInterval(pollTimerRef.current);
        pollTimerRef.current = null;
      }
      if (flushTimerRef.current) {
        clearTimeout(flushTimerRef.current);
        flushTimerRef.current = null;
      }
      setIsPollingFallback(false);
      setStatus('offline');
      return;
    }

    let cancelled = false;

    const stopPolling = () => {
      if (pollTimerRef.current) {
        clearInterval(pollTimerRef.current);
        pollTimerRef.current = null;
      }
      setIsPollingFallback(false);
    };

    const startPollingFallback = () => {
      if (pollTimerRef.current) return;
      setIsPollingFallback(true);
      if (!isPausedRef.current) {
        setStatus('offline');
      }

      const pollOnce = async () => {
        if (cancelled) return;
        try {
          const [logsRes, statsRes] = await Promise.all([fetchLogs(), fetchStats()]);
          if (cancelled) return;
          const mapped = (logsRes.logs ?? []).map(apiLogToLogEntry);
          const maxSeq = mapped.reduce(
            (max, item) => (item.seq != null && item.seq > max ? item.seq : max),
            lastEventIdRef.current ?? 0,
          );
          if (maxSeq > 0) {
            lastEventIdRef.current = maxSeq;
          }
          if (isPausedRef.current) {
            pausedBufferRef.current = mapped.slice(-MAX_CLIENT_BUFFER);
          } else {
            setEntries(mapped.slice(-MAX_CLIENT_BUFFER));
          }
          setStats(statsRes);
          if (statsRes.lines_per_sec != null) {
            setLinesPerSec(statsRes.lines_per_sec);
          }
          // Backend is reachable again -> promote back to live SSE without page refresh
          stopPolling();
          failuresRef.current = 0;
          connectSse();
        } catch {
          // Stay in offline polling fallback until backend recovers
        }
      };

      void pollOnce();
      pollTimerRef.current = setInterval(() => {
        void pollOnce();
      }, POLL_FALLBACK_INTERVAL_MS);
    };

    const connectSse = () => {
      if (cancelled) return;
      if (eventSourceRef.current) {
        eventSourceRef.current.close();
        eventSourceRef.current = null;
      }

      if (!isPausedRef.current) {
        setStatus(failuresRef.current > 0 ? 'reconnecting' : 'connecting');
      }

      const url = getStreamLogsUrl({
        minLevel,
        onlyAnomalies,
        lastEventId: lastEventIdRef.current,
      });
      const es = new EventSource(url);
      eventSourceRef.current = es;

      es.onopen = () => {
        if (cancelled) return;
        failuresRef.current = 0;
        stopPolling();
        if (!isPausedRef.current) {
          setStatus('live');
        }
      };

      es.addEventListener('log', (event: Event) => {
        if (cancelled) return;
        const msgEvent = event as MessageEvent<string>;
        if (msgEvent.lastEventId) {
          const parsedId = Number(msgEvent.lastEventId);
          if (Number.isFinite(parsedId)) {
            lastEventIdRef.current = parsedId;
          }
        }
        try {
          const payload = JSON.parse(msgEvent.data) as ApiLogEntry;
          const entry = apiLogToLogEntry(payload);
          if (entry.seq != null) {
            lastEventIdRef.current = entry.seq;
          }
          pendingLogsRef.current.push(entry);
          scheduleFlush();

          if (
            entry.prediction === 'Anomaly' &&
            (entry.confidence ?? 0) >= 0.75 &&
            onAnomalyRef.current
          ) {
            onAnomalyRef.current(entry);
          }
        } catch {
          // Ignore malformed event payload
        }
      });

      es.addEventListener('stats', (event: Event) => {
        if (cancelled) return;
        const msgEvent = event as MessageEvent<string>;
        try {
          const payload = JSON.parse(msgEvent.data) as StreamStatsEvent;
          setStats(payload);
          if (payload.lines_per_sec != null) {
            setLinesPerSec(payload.lines_per_sec);
          }
          if (payload.dropped != null) {
            setDroppedCount(payload.dropped);
          }
          if (payload.model_loaded !== undefined) {
            setModelLoaded(payload.model_loaded);
          }
        } catch {
          // Ignore malformed stats payload
        }
      });

      es.addEventListener('heartbeat', () => {
        if (cancelled) return;
        failuresRef.current = 0;
      });

      es.onerror = () => {
        if (cancelled) return;
        es.close();
        if (eventSourceRef.current === es) {
          eventSourceRef.current = null;
        }
        failuresRef.current += 1;

        if (failuresRef.current >= MAX_SSE_FAILURES) {
          startPollingFallback();
          return;
        }

        if (!isPausedRef.current) {
          setStatus('reconnecting');
        }
        const delay = computeBackoffWithJitter(failuresRef.current - 1);
        reconnectTimerRef.current = setTimeout(() => {
          reconnectTimerRef.current = null;
          connectSse();
        }, delay);
      };
    };

    connectSse();

    return () => {
      cancelled = true;
      if (eventSourceRef.current) {
        eventSourceRef.current.close();
        eventSourceRef.current = null;
      }
      if (reconnectTimerRef.current) {
        clearTimeout(reconnectTimerRef.current);
        reconnectTimerRef.current = null;
      }
      if (pollTimerRef.current) {
        clearInterval(pollTimerRef.current);
        pollTimerRef.current = null;
      }
      if (flushTimerRef.current) {
        clearTimeout(flushTimerRef.current);
        flushTimerRef.current = null;
      }
    };
  }, [enabled, minLevel, onlyAnomalies, scheduleFlush]);

  return {
    status,
    entries,
    stats,
    linesPerSec,
    droppedCount,
    modelLoaded,
    pausedNewCount,
    isPollingFallback,
    pause,
    resume,
    clear,
  };
}
