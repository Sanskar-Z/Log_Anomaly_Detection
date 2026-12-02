/**
 * API client for Log Anomaly Detection backend.
 * Uses fetch and EventSource to communicate with FastAPI backend.
 */

import { FeatureVector, LogEntry } from '@/types/dataTypes';

export const API_BASE = import.meta.env.VITE_API_URL || 'http://localhost:8000';

export interface ApiLogEntry {
  id?: string;
  seq?: number;
  timestamp: string;
  service: string;
  log_level: string;
  message: string;
  raw?: string;
  prediction?: string;
  confidence?: number;
  source?: string;
  detection_reason?: string;
  rule_triggered?: boolean;
  component?: string;
  template?: string;
  params?: string[];
}

export interface StatsResponse {
  total_logs: number;
  anomaly_count: number;
  normal_count: number;
  anomaly_percentage: number;
  lines_per_sec?: number;
}

export interface StreamStatsEvent extends StatsResponse {
  dropped?: number;
  model_loaded?: boolean;
}

export interface StreamSourceInfo {
  path: string;
  name: string;
  running: boolean;
}

export interface StreamServerStatus {
  connected_clients: number;
  buffer_size: number;
  buffer_capacity?: number;
  lines_per_sec: number;
  dropped: number;
  model_loaded: boolean;
  mode?: 'hybrid' | 'rules_only';
  sources: StreamSourceInfo[];
}

export interface StreamIngestResponse {
  accepted: number;
  anomalies: number;
}

export interface AnalyzeResponse {
  message: string;
  prediction: string;
  confidence: number;
  source: string;
}

export interface RecentAnomaly {
  message: string;
  prediction: string;
  confidence: number;
  source: string;
  timestamp?: string;
  detection_reason?: string;
  service?: string;
  log_level?: string;
  errorCount?: number;
  avgResponseTime?: number;
  uniqueTemplates?: number;
}

export interface DatasetInfo {
  path: string;
  name: string;
  extension: string;
  size_bytes: number;
  records: number;
}

export interface DatasetInventory {
  datasets: DatasetInfo[];
  split: {
    available: boolean;
    train_path: string;
    test_path: string;
  };
}

export interface DatasetEvaluation {
  test_sources: string[];
  test_records: number;
  labeling: string;
  ml_only: { accuracy: number; precision: number; recall: number; f1_score: number };
  hybrid_ml_rules: { accuracy: number; precision: number; recall: number; f1_score: number };
}

export interface DatasetAnalysisResult {
  message: string;
  paths: string[];
  count: number;
  anomalies: number;
}

export function apiLogToLogEntry(api: ApiLogEntry, i = 0): LogEntry {
  const level = (api.log_level?.toUpperCase() || 'INFO') as LogEntry['level'];
  const validLevels: LogEntry['level'][] = ['INFO', 'WARN', 'ERROR', 'DEBUG'];
  const lvl = validLevels.includes(level) ? level : 'INFO';
  return {
    id: api.id ?? `api-${i}`,
    seq: api.seq,
    timestamp: api.timestamp ?? '',
    level: lvl,
    raw: api.message ?? api.raw ?? '',
    template: api.template ?? api.message ?? '',
    params: api.params ?? [],
    component: api.service ?? api.component ?? 'System',
    prediction:
      api.prediction === 'Anomaly' || api.prediction === 'Normal'
        ? api.prediction
        : undefined,
    confidence: api.confidence,
    source: api.source,
    detection_reason: api.detection_reason,
    rule_triggered: api.rule_triggered,
  };
}

export function getStreamLogsUrl(options?: {
  minLevel?: string;
  onlyAnomalies?: boolean;
  lastEventId?: number | null;
}): string {
  const params = new URLSearchParams();
  if (options?.minLevel && options.minLevel !== 'ALL') {
    params.set('min_level', options.minLevel);
  }
  if (options?.onlyAnomalies) {
    params.set('only_anomalies', 'true');
  }
  if (options?.lastEventId != null && Number.isFinite(options.lastEventId)) {
    params.set('last_event_id', String(options.lastEventId));
  }
  const qs = params.toString();
  return `${API_BASE}/stream/logs${qs ? `?${qs}` : ''}`;
}

async function handleResponse<T>(res: Response): Promise<T> {
  if (!res.ok) {
    const err = await res.text();
    throw new Error(err || `HTTP ${res.status}`);
  }
  return res.json() as Promise<T>;
}

export async function fetchLogs(): Promise<{ logs: ApiLogEntry[] }> {
  const res = await fetch(`${API_BASE}/logs`);
  return handleResponse(res);
}

export async function analyzeLog(message: string): Promise<AnalyzeResponse> {
  const res = await fetch(`${API_BASE}/analyze-log`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ message }),
  });
  return handleResponse(res);
}

export async function fetchStats(): Promise<StatsResponse> {
  const res = await fetch(`${API_BASE}/stats`);
  return handleResponse(res);
}

export async function fetchRecentAnomalies(): Promise<{ anomalies: RecentAnomaly[] }> {
  const res = await fetch(`${API_BASE}/recent-anomalies`);
  return handleResponse(res);
}

export async function fetchFeatures(): Promise<{ features: FeatureVector[] }> {
  const res = await fetch(`${API_BASE}/features`);
  return handleResponse(res);
}

export async function ingestLogs(
  content: string,
  replace = false,
): Promise<{ count: number; anomalies: number }> {
  const url = replace ? `${API_BASE}/ingest?replace=true` : `${API_BASE}/ingest`;
  const res = await fetch(url, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ content }),
  });
  return handleResponse<{ count: number; anomalies: number }>(res);
}

export async function postStreamLines(lines: string[]): Promise<StreamIngestResponse> {
  const res = await fetch(`${API_BASE}/stream/ingest`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ lines }),
  });
  return handleResponse(res);
}

export async function fetchStreamStatus(): Promise<StreamServerStatus> {
  const res = await fetch(`${API_BASE}/stream/status`);
  return handleResponse(res);
}

/** Check if backend is reachable */
export async function checkBackend(): Promise<boolean> {
  try {
    const res = await fetch(`${API_BASE}/stats`, { method: 'GET' });
    return res.ok;
  } catch {
    return false;
  }
}

export async function fetchDatasets(): Promise<DatasetInventory> {
  const res = await fetch(`${API_BASE}/datasets`);
  return handleResponse(res);
}

export async function splitDatasets(testRatio = 0.2): Promise<DatasetInventory> {
  const res = await fetch(`${API_BASE}/datasets/split`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ test_ratio: testRatio, random_state: 42 }),
  });
  await handleResponse(res);
  return fetchDatasets();
}

export async function evaluateDatasets(): Promise<DatasetEvaluation> {
  const res = await fetch(`${API_BASE}/datasets/evaluate`, { method: 'POST' });
  return handleResponse(res);
}

export async function trainOnSplit(): Promise<{ train_records: number }> {
  const res = await fetch(`${API_BASE}/datasets/train`, { method: 'POST' });
  return handleResponse(res);
}

export async function analyzeDatasets(paths: string[]): Promise<DatasetAnalysisResult> {
  const res = await fetch(`${API_BASE}/datasets/analyze`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ paths }),
  });
  return handleResponse(res);
}
