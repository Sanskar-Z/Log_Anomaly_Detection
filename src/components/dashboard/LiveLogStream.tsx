import { useEffect, useMemo, useRef, useState } from 'react';
import {
  ArrowDown,
  Pause,
  Play,
  Radio,
  Search,
  Send,
  ShieldAlert,
  Trash2,
} from 'lucide-react';
import { LogEntry, StreamConnectionStatus } from '@/types/dataTypes';
import { cn } from '@/lib/utils';

interface LiveLogStreamProps {
  status: StreamConnectionStatus;
  entries: LogEntry[];
  linesPerSec: number;
  droppedCount: number;
  modelLoaded: boolean | null;
  pausedNewCount: number;
  isPollingFallback: boolean;
  backendAvailable: boolean;
  onPause: () => void;
  onResume: () => void;
  onClear: () => void;
  onSendTestLines: (lines: string[]) => Promise<void>;
}

const levelColors: Record<LogEntry['level'], string> = {
  INFO: 'text-primary',
  WARN: 'text-accent',
  ERROR: 'text-destructive',
  DEBUG: 'text-muted-foreground',
};

const levelBg: Record<LogEntry['level'], string> = {
  INFO: 'bg-primary/10',
  WARN: 'bg-accent/10',
  ERROR: 'bg-destructive/10',
  DEBUG: 'bg-muted',
};

const ROW_HEIGHT = 52;
const VIEWPORT_HEIGHT = 480;
const OVERSCAN = 8;

function getStatusDisplay(
  status: StreamConnectionStatus,
  isPollingFallback: boolean,
): { label: string; dotClass: string; badgeClass: string } {
  switch (status) {
    case 'live':
      return {
        label: 'Live',
        dotClass: 'bg-success animate-pulse',
        badgeClass: 'bg-success/15 text-success border-success/30',
      };
    case 'connecting':
      return {
        label: 'Connecting',
        dotClass: 'bg-primary animate-pulse',
        badgeClass: 'bg-primary/15 text-primary border-primary/30',
      };
    case 'reconnecting':
      return {
        label: 'Reconnecting',
        dotClass: 'bg-accent animate-pulse',
        badgeClass: 'bg-accent/15 text-accent border-accent/30',
      };
    case 'paused':
      return {
        label: 'Paused',
        dotClass: 'bg-accent',
        badgeClass: 'bg-accent/15 text-accent border-accent/30',
      };
    case 'offline':
    default:
      return {
        label: isPollingFallback ? 'Offline (Polling /logs)' : 'Offline',
        dotClass: 'bg-destructive',
        badgeClass: 'bg-destructive/15 text-destructive border-destructive/30',
      };
  }
}

export function LiveLogStream({
  status,
  entries,
  linesPerSec,
  droppedCount,
  modelLoaded,
  pausedNewCount,
  isPollingFallback,
  backendAvailable,
  onPause,
  onResume,
  onClear,
  onSendTestLines,
}: LiveLogStreamProps) {
  const [search, setSearch] = useState('');
  const [levelFilter, setLevelFilter] = useState<string>('ALL');
  const [anomalyOnly, setAnomalyOnly] = useState(false);
  const [autoScroll, setAutoScroll] = useState(true);
  const [scrollTop, setScrollTop] = useState(0);
  const [testLine, setTestLine] = useState('');
  const [sending, setSending] = useState(false);
  const [sendError, setSendError] = useState<string | null>(null);

  const viewportRef = useRef<HTMLDivElement>(null);

  const filtered = useMemo(() => {
    const query = search.trim().toLowerCase();
    return entries.filter((entry) => {
      if (levelFilter !== 'ALL' && entry.level !== levelFilter) return false;
      if (anomalyOnly && entry.prediction !== 'Anomaly') return false;
      if (query) {
        const hay = `${entry.raw} ${entry.component} ${entry.detection_reason ?? ''}`.toLowerCase();
        if (!hay.includes(query)) return false;
      }
      return true;
    });
  }, [entries, levelFilter, anomalyOnly, search]);

  useEffect(() => {
    if (!autoScroll || !viewportRef.current) return;
    const el = viewportRef.current;
    el.scrollTop = el.scrollHeight;
    setScrollTop(el.scrollTop);
  }, [filtered.length, autoScroll]);

  const handleScroll = (e: React.UIEvent<HTMLDivElement>) => {
    const el = e.currentTarget;
    setScrollTop(el.scrollTop);
    const distanceFromBottom = el.scrollHeight - el.scrollTop - el.clientHeight;
    if (distanceFromBottom > 36 && autoScroll) {
      setAutoScroll(false);
    } else if (distanceFromBottom <= 36 && !autoScroll) {
      setAutoScroll(true);
    }
  };

  const jumpToLatest = () => {
    setAutoScroll(true);
    if (viewportRef.current) {
      viewportRef.current.scrollTop = viewportRef.current.scrollHeight;
      setScrollTop(viewportRef.current.scrollTop);
    }
  };

  const handleSend = async (lines: string[]) => {
    if (lines.length === 0 || sending) return;
    setSending(true);
    setSendError(null);
    try {
      await onSendTestLines(lines);
    } catch (err) {
      setSendError(err instanceof Error ? err.message : 'Failed to ingest line');
    } finally {
      setSending(false);
    }
  };

  const handleFormSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    const trimmed = testLine.trim();
    if (!trimmed) return;
    await handleSend([trimmed]);
    setTestLine('');
  };

  const statusMeta = getStatusDisplay(status, isPollingFallback);

  const totalHeight = filtered.length * ROW_HEIGHT;
  const startIndex = Math.max(0, Math.floor(scrollTop / ROW_HEIGHT) - OVERSCAN);
  const visibleCount = Math.ceil(VIEWPORT_HEIGHT / ROW_HEIGHT) + OVERSCAN * 2;
  const endIndex = Math.min(filtered.length, startIndex + visibleCount);
  const visibleSlice = filtered.slice(startIndex, endIndex);

  return (
    <div className="space-y-4">
      {/* Status & Controls Bar */}
      <div className="glass-card rounded-lg border border-border p-4 flex flex-wrap items-center justify-between gap-3">
        <div className="flex flex-wrap items-center gap-3">
          <div
            className={cn(
              'inline-flex items-center gap-2 px-3 py-1 rounded-full border text-xs font-medium',
              statusMeta.badgeClass,
            )}
          >
            <span className={cn('w-2 h-2 rounded-full', statusMeta.dotClass)} />
            {statusMeta.label}
          </div>

          <div className="flex items-center gap-1.5 px-3 py-1 rounded-md bg-secondary text-xs font-mono text-foreground">
            <Radio className="w-3.5 h-3.5 text-primary" />
            <span>{linesPerSec.toFixed(1)}</span>
            <span className="text-muted-foreground">lines/s</span>
          </div>

          {modelLoaded !== null && (
            <span
              className={cn(
                'px-2.5 py-1 rounded-md text-xs font-mono border',
                modelLoaded
                  ? 'bg-primary/10 text-primary border-primary/20'
                  : 'bg-accent/10 text-accent border-accent/20',
              )}
            >
              {modelLoaded ? 'ML + Rules' : 'Rules-only fallback'}
            </span>
          )}

          {droppedCount > 0 && (
            <span className="px-2.5 py-1 rounded-md text-xs font-mono bg-destructive/10 text-destructive border border-destructive/20">
              {droppedCount} dropped
            </span>
          )}
        </div>

        <div className="flex items-center gap-2">
          {status === 'paused' ? (
            <button
              onClick={onResume}
              className="inline-flex items-center gap-1.5 px-3 py-1.5 rounded-md bg-primary/20 text-primary hover:bg-primary/30 text-xs font-medium transition-colors"
            >
              <Play className="w-3.5 h-3.5" />
              Resume
              {pausedNewCount > 0 && (
                <span className="ml-1 px-1.5 py-0.5 rounded-full bg-primary text-primary-foreground text-[10px] font-mono">
                  +{pausedNewCount}
                </span>
              )}
            </button>
          ) : (
            <button
              onClick={onPause}
              className="inline-flex items-center gap-1.5 px-3 py-1.5 rounded-md bg-secondary text-foreground hover:bg-secondary/80 text-xs font-medium transition-colors"
            >
              <Pause className="w-3.5 h-3.5" />
              Pause
            </button>
          )}
          <button
            onClick={onClear}
            className="inline-flex items-center gap-1.5 px-3 py-1.5 rounded-md bg-secondary text-muted-foreground hover:text-foreground text-xs font-medium transition-colors"
          >
            <Trash2 className="w-3.5 h-3.5" />
            Clear
          </button>
        </div>
      </div>

      {/* Filters */}
      <div className="flex flex-wrap gap-3 items-center">
        <div className="relative flex-1 min-w-[220px]">
          <Search className="absolute left-3 top-1/2 -translate-y-1/2 w-4 h-4 text-muted-foreground" />
          <input
            value={search}
            onChange={(e) => setSearch(e.target.value)}
            placeholder="Filter live stream by message, service, or reason..."
            className="w-full bg-secondary border border-border rounded-md pl-10 pr-4 py-2 text-sm text-foreground placeholder:text-muted-foreground focus:outline-none focus:ring-1 focus:ring-primary"
          />
        </div>

        <div className="flex gap-1">
          {['ALL', 'ERROR', 'WARN', 'INFO', 'DEBUG'].map((level) => (
            <button
              key={level}
              onClick={() => setLevelFilter(level)}
              className={cn(
                'px-3 py-2 text-xs font-mono rounded-md transition-all',
                levelFilter === level
                  ? 'bg-primary/20 text-primary'
                  : 'bg-secondary text-muted-foreground hover:text-foreground',
              )}
            >
              {level}
            </button>
          ))}
        </div>

        <button
          onClick={() => setAnomalyOnly((prev) => !prev)}
          className={cn(
            'inline-flex items-center gap-1.5 px-3 py-2 text-xs font-medium rounded-md border transition-all',
            anomalyOnly
              ? 'bg-destructive/15 text-destructive border-destructive/30'
              : 'bg-secondary text-muted-foreground border-transparent hover:text-foreground',
          )}
        >
          <ShieldAlert className="w-3.5 h-3.5" />
          Anomalies only
        </button>
      </div>

      {/* Windowed Terminal Feed */}
      <div className="relative glass-card rounded-lg border border-border overflow-hidden">
        <div className="grid grid-cols-[150px_64px_120px_1fr_210px] gap-3 px-4 py-2.5 bg-muted/50 text-xs font-medium text-muted-foreground uppercase tracking-wider border-b border-border">
          <span>Timestamp</span>
          <span>Level</span>
          <span>Service</span>
          <span>Message</span>
          <span>Detection</span>
        </div>

        <div
          ref={viewportRef}
          onScroll={handleScroll}
          style={{ height: VIEWPORT_HEIGHT }}
          className="overflow-y-auto scrollbar-thin relative font-mono"
        >
          {filtered.length === 0 ? (
            <div className="h-full flex flex-col items-center justify-center text-center px-6 text-sm text-muted-foreground">
              <Radio className="w-8 h-8 mb-2 opacity-50" />
              <p>
                {entries.length === 0
                  ? 'Waiting for live log events. Send a test line below or run simulate_stream.py.'
                  : 'No live logs match the active filters.'}
              </p>
            </div>
          ) : (
            <div style={{ height: totalHeight, position: 'relative' }}>
              {visibleSlice.map((entry, idx) => {
                const isAnomaly = entry.prediction === 'Anomaly';
                const rowIndex = startIndex + idx;
                return (
                  <div
                    key={entry.id}
                    style={{
                      position: 'absolute',
                      top: rowIndex * ROW_HEIGHT,
                      left: 0,
                      right: 0,
                      height: ROW_HEIGHT,
                    }}
                    className={cn(
                      'grid grid-cols-[150px_64px_120px_1fr_210px] gap-3 px-4 items-center text-xs border-b border-border/50 hover:bg-secondary/50 transition-colors',
                      isAnomaly && 'bg-destructive/5 border-l-2 border-l-destructive',
                    )}
                  >
                    <span className="text-muted-foreground truncate">
                      {entry.timestamp || '—'}
                    </span>
                    <span>
                      <span
                        className={cn(
                          'px-1.5 py-0.5 rounded text-[10px] font-semibold',
                          levelBg[entry.level],
                          levelColors[entry.level],
                        )}
                      >
                        {entry.level}
                      </span>
                    </span>
                    <span className="text-secondary-foreground truncate">
                      {entry.component}
                    </span>
                    <span className="text-foreground truncate" title={entry.raw}>
                      {entry.raw}
                    </span>
                    <div className="flex flex-col min-w-0">
                      <span
                        className={cn(
                          'font-medium truncate',
                          isAnomaly ? 'text-destructive' : 'text-success',
                        )}
                      >
                        {entry.prediction ?? '—'}
                        {entry.confidence != null && (
                          <span className="text-muted-foreground ml-1">
                            ({(entry.confidence * 100).toFixed(0)}%)
                          </span>
                        )}
                        {entry.source && (
                          <span className="text-muted-foreground ml-1.5 text-[10px]">
                            [{entry.source}]
                          </span>
                        )}
                      </span>
                      {entry.detection_reason && isAnomaly && (
                        <span
                          className="text-[10px] text-muted-foreground truncate"
                          title={entry.detection_reason}
                        >
                          {entry.detection_reason}
                        </span>
                      )}
                    </div>
                  </div>
                );
              })}
            </div>
          )}
        </div>

        {!autoScroll && filtered.length > 0 && (
          <button
            onClick={jumpToLatest}
            className="absolute bottom-12 right-4 inline-flex items-center gap-1.5 px-3 py-1.5 rounded-full bg-primary text-primary-foreground text-xs font-medium shadow-lg hover:opacity-90 transition-opacity"
          >
            <ArrowDown className="w-3.5 h-3.5" />
            Jump to latest
          </button>
        )}

        <div className="px-4 py-2 bg-muted/30 text-xs text-muted-foreground border-t border-border flex items-center justify-between">
          <span>
            Showing {filtered.length} of {entries.length} buffered events (cap 2,000)
          </span>
          <span>{autoScroll ? 'Auto-scroll: ON' : 'Auto-scroll: Paused'}</span>
        </div>
      </div>

      {/* Send Test Line Form */}
      <form
        onSubmit={handleFormSubmit}
        className="glass-card rounded-lg border border-border p-4 space-y-3"
      >
        <div className="flex items-center justify-between gap-2">
          <span className="text-xs font-medium text-foreground">
            Inject Test Log Line (<code className="text-primary">POST /stream/ingest</code>)
          </span>
          <div className="flex gap-2">
            <button
              type="button"
              disabled={!backendAvailable || sending}
              onClick={() =>
                handleSend([
                  `${new Date().toISOString().replace('T', ' ').slice(0, 19)} INFO [APIGateway] GET /health 200 OK in 14 ms`,
                ])
              }
              className="px-2.5 py-1 rounded bg-secondary text-xs text-muted-foreground hover:text-foreground disabled:opacity-50"
            >
              Send Normal Sample
            </button>
            <button
              type="button"
              disabled={!backendAvailable || sending}
              onClick={() =>
                handleSend([
                  `${new Date().toISOString().replace('T', ' ').slice(0, 19)} ERROR [DatabaseService] Database connection refused on host 10.0.12.45`,
                ])
              }
              className="px-2.5 py-1 rounded bg-destructive/15 text-xs text-destructive hover:bg-destructive/25 disabled:opacity-50"
            >
              Send Anomaly Sample
            </button>
          </div>
        </div>
        <div className="flex gap-2">
          <input
            value={testLine}
            onChange={(e) => setTestLine(e.target.value)}
            placeholder="e.g. 2026-12-01 12:00:00 ERROR [AuthService] Authentication failed for user admin from 10.0.4.21"
            className="flex-1 bg-secondary border border-border rounded-md px-3 py-2 text-xs font-mono text-foreground placeholder:text-muted-foreground focus:outline-none focus:ring-1 focus:ring-primary"
          />
          <button
            type="submit"
            disabled={!backendAvailable || sending || !testLine.trim()}
            className="inline-flex items-center gap-1.5 px-4 py-2 rounded-md bg-primary text-primary-foreground text-xs font-medium disabled:opacity-50"
          >
            <Send className="w-3.5 h-3.5" />
            {sending ? 'Sending...' : 'Send'}
          </button>
        </div>
        {sendError && <p className="text-xs text-destructive">{sendError}</p>}
      </form>
    </div>
  );
}
