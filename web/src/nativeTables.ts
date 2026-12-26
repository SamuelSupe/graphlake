import { t } from './locale.ts';
import { record, type YamlDocument } from './model.ts';

const MAX_I64 = 9223372036854775807n;

function serializeJsonValue(value: unknown): string | undefined {
  if (typeof value === 'bigint') return value.toString();
  if (value === null || typeof value === 'boolean' || typeof value === 'string') return JSON.stringify(value);
  if (typeof value === 'number') return Number.isFinite(value) ? JSON.stringify(value) : 'null';
  if (value === undefined || typeof value === 'function' || typeof value === 'symbol') return undefined;
  if (typeof value === 'object') {
    const candidate = value as { toJSON?: unknown };
    if (typeof candidate.toJSON === 'function') {
      return serializeJsonValue(candidate.toJSON());
    }
    if (Array.isArray(value)) {
      return '[' + value.map(item => serializeJsonValue(item) ?? 'null').join(',') + ']';
    }
    const entries: string[] = [];
    for (const [key, item] of Object.entries(value)) {
      const encoded = serializeJsonValue(item);
      if (encoded !== undefined) entries.push(JSON.stringify(key) + ':' + encoded);
    }
    return '{' + entries.join(',') + '}';
  }
  return undefined;
}

export function serializeJson(value: unknown): string {
  return serializeJsonValue(value) ?? 'null';
}

export function parseTimeBound(raw: unknown): bigint | undefined {
  if (typeof raw === 'bigint') {
    return raw >= 0n && raw <= MAX_I64 ? raw : undefined;
  }
  if (typeof raw === 'number') {
    if (!Number.isSafeInteger(raw) || raw < 0) return undefined;
    return BigInt(raw);
  }
  if (typeof raw === 'string') {
    const trimmed = raw.trim();
    if (!/^\d+$/.test(trimmed)) return undefined;
    const parsed = BigInt(trimmed);
    return parsed <= MAX_I64 ? parsed : undefined;
  }
  return undefined;
}

export function updateTimeRange(doc: YamlDocument, entryPath: (string | number)[], bounds: readonly [string, string]): boolean {
  const start = parseTimeBound(bounds[0]);
  const end = parseTimeBound(bounds[1]);
  const rangePath = [...entryPath, 'time_range'];
  if (start !== undefined && end !== undefined) {
    doc.setIn(rangePath, [start, end]);
    return true;
  }
  if (doc.hasIn(rangePath)) doc.deleteIn(rangePath);
  return false;
}

export function validateGuanceTimeRange(value: unknown): [bigint, bigint] | undefined {
  if (!Array.isArray(value) || value.length !== 2) return undefined;
  const start = parseTimeBound(value[0]);
  const end = parseTimeBound(value[1]);
  if (start === undefined || end === undefined || start >= end) return undefined;
  return [start, end];
}

export function nativePreviewPayload(
  source: Record<string, unknown>,
  table: string,
  measurement?: string,
): { body: string; error?: string } {
  const tables = record(source.tables);
  const entry = Object.hasOwn(tables, table) ? tables[table] : undefined;
  const payload: Record<string, unknown> = {
    source: {
      type: source.type,
      connection: source.connection,
      tables: entry !== undefined ? { [table]: entry } : {},
    },
    table,
    ...(measurement ? { measurement } : {}),
  };
  const body = serializeJson(payload);
  if (!measurement && entry !== undefined) {
    const tableConfig = record(entry);
    if (source.type === 'guance' && !validateGuanceTimeRange(tableConfig.time_range)) {
      return { body, error: t('请填写有效的开始和结束时间（Unix 毫秒，且开始时间小于结束时间）。') };
    }
    if (source.type === 'scopedb' && tableConfig.time_range !== undefined) {
      return { body, error: t('ScopeDB 查询表不支持时间范围。') };
    }
  }
  return { body };
}

export function nativeColumnTypes(type: string): readonly string[] {
  if (type === 'scopedb') {
    return ['Utf8', 'Int64', 'UInt64', 'Float64', 'Boolean', 'Date32', 'Timestamp(Nanosecond, None)', 'Decimal128(18, 2)'];
  }
  return ['Utf8', 'Int64', 'UInt64', 'Float64', 'Boolean', 'Date32', 'Timestamp(Microsecond, None)', 'Timestamp(Nanosecond, None)', 'Decimal128(18, 2)'];
}

export function knownNativeTables(source: Record<string, unknown> | undefined): string[] {
  if (!source) return [];
  const configured = Object.keys(record(source.tables));
  if (source.type === 'guance') {
    return [...new Set(['services', 'monitors', 'measurements', ...configured])];
  }
  if (source.type === 'scopedb') {
    return configured;
  }
  return [];
}
