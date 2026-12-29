import { createContext, useContext } from 'react';
import type { QueryResult } from './api';
import type { BuiltinTasks } from './model';
import { maxElements } from './graphExploration.ts';
import { forceVertexLimit } from './graphLayout.ts';
import { t } from './locale.ts';

// Earlier servers omit runtime_limits from the service options.
const defaultLimits = {
  preview_rows: 500,
  canvas_elements: maxElements,
  force_vertices: forceVertexLimit,
  browse_items: 2000,
  sync_history: 20,
  service: { max_timeout_ms: 60000, mcp_max_rows: 500, native_preview_rows: 50 },
  query: { search_page_size: 100 },
  tasks: { max_cases: 16, max_suite_bytes: 1048576 },
  sync: {
    min_interval_seconds: 30, max_interval_seconds: 2592000, min_timeout_seconds: 1,
    max_timeout_seconds: 43200, default_timeout_seconds: 3600, max_columns: 512, max_tables: 256,
  },
};

export type ServiceOptions = {
  timeout_ms: number;
  query_recovery: boolean;
  mutation_receipts: boolean;
  builtin_tasks?: BuiltinTasks;
  runtime_limits?: { [K in keyof typeof defaultLimits]?: Partial<(typeof defaultLimits)[K]> };
};

export function resolveServiceOptions(options?: ServiceOptions) {
  if (!options) return undefined;
  const limits = options.runtime_limits;
  return { ...options, runtime_limits: {
    ...defaultLimits, ...limits,
    service: { ...defaultLimits.service, ...limits?.service },
    query: { ...defaultLimits.query, ...limits?.query },
    tasks: { ...defaultLimits.tasks, ...limits?.tasks },
    sync: { ...defaultLimits.sync, ...limits?.sync },
  } };
}

export const ServiceOptionsContext = createContext<ReturnType<typeof resolveServiceOptions>>(undefined);
export const useServiceOptions = () => useContext(ServiceOptionsContext);
export const useRuntimeLimits = () => useServiceOptions()?.runtime_limits ?? defaultLimits;

export function previewNotice(page: Pick<QueryResult, 'rows' | 'truncated' | 'snapshot_complete'>, canExport: boolean) {
  if (!page.truncated) return '';
  const hint = !canExport ? '' : page.snapshot_complete
    ? t('本次执行的完整结果可下载。')
    : t('可在运行前勾选保留完整结果。');
  if (!page.rows.length) return t('首行超过预览大小上限。请减少返回的列或缩短字段内容。{0}', hint).trimEnd();
  if (page.rows.length === 1) return t('仅显示首行。{0}', hint).trimEnd();
  return t('仅显示前 {0} 行。{1}', page.rows.length, hint).trimEnd();
}
