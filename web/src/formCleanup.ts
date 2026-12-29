import type { YamlDocument } from './model.ts';

const storageProviderKeys = [
  'endpoint',
  'region',
  'access_key_env',
  'secret_key_env',
  'session_token_env',
  'account',
  'account_key_env',
  'service_account_env',
] as const;

export function allowedStorageKeys(provider: string): ReadonlySet<string> {
  if (provider === 'azure') return new Set(['account', 'account_key_env', 'endpoint']);
  if (provider === 'gcs') return new Set(['service_account_env']);
  return new Set(['region', 'access_key_env', 'secret_key_env', 'session_token_env', 'endpoint']);
}

export function switchStorageProvider(doc: YamlDocument, path: (string | number)[], provider: string) {
  doc.setIn([...path, 'storage', 'provider'], provider);
  const allowed = allowedStorageKeys(provider);
  for (const key of storageProviderKeys) {
    if (!allowed.has(key) && doc.hasIn([...path, 'storage', key])) {
      doc.deleteIn([...path, 'storage', key]);
    }
  }
}

export type LocalTableSelection = {
  selected: string[];
  keys: string[];
  watermark: string;
  deleted: string;
  lookback: string;
};

export function sanitizeLocalTableSelection(state: LocalTableSelection): LocalTableSelection {
  const selectedSet = new Set(state.selected);
  const keys = state.keys.filter(name => selectedSet.has(name));
  const watermark = state.watermark && selectedSet.has(state.watermark) ? state.watermark : '';
  const incrementalReady = Boolean(watermark) && keys.length > 0;
  const deleted = incrementalReady && state.deleted && selectedSet.has(state.deleted)
    && state.deleted !== watermark && !keys.includes(state.deleted)
    ? state.deleted
    : '';
  const lookback = incrementalReady ? state.lookback : '0';
  return { selected: state.selected, keys, watermark, deleted, lookback };
}

// Empty selects the legacy true/nonzero rule. Invalid input must never select that rule.
export function parseDeletionValue(type: string | undefined, input: string): boolean | number | undefined | null {
  if (input === '') return undefined;
  if (type === 'Boolean') return input === 'true' ? true : input === 'false' ? false : null;
  const integer = /^(U?)Int(8|16|32|64)$/.exec(type ?? '');
  if (!integer || !/^-?[0-9]+$/.test(input)) return null;
  const value = Number(input);
  const bound = 2 ** (Number(integer[2]) - (integer[1] ? 0 : 1));
  return Number.isSafeInteger(value) && value >= (integer[1] ? 0 : -bound) && value < bound ? value : null;
}
