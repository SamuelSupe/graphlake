import { isScalar, parseDocument } from 'yaml';
import { t } from './locale.ts';

export type RolePartition = {
  column: string;
  op: 'eq';
  value: string | number | bigint | boolean;
  raw?: string;
};

export type RoleGrants = Record<string, string[]>;

export type ModelRole<G extends RoleGrants = RoleGrants> = {
  version: string;
  grants: G;
  members: string[];
  partitions?: Record<string, RolePartition>;
};

const MIN_I64 = -(1n << 63n);
const MAX_U64 = (1n << 64n) - 1n;

export function formatPartitionValue(partition: Pick<RolePartition, 'value' | 'raw'>): string {
  if (typeof partition.raw === 'string') return partition.raw;
  return typeof partition.value === 'bigint' ? partition.value.toString() : JSON.stringify(partition.value);
}

export function parseRolesJson<G extends RoleGrants = RoleGrants>(raw: string): Record<string, ModelRole<G>> {
  JSON.parse(raw);
  const doc = parseDocument(raw, { intAsBigInt: true });
  if (doc.errors.length) throw doc.errors[0];
  const parsed = doc.toJS();
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
    throw new Error(t('角色数据格式不正确'));
  }
  const result: Record<string, ModelRole<G>> = {};
  for (const [roleName, entry] of Object.entries(parsed as Record<string, unknown>)) {
    const role = entry as ModelRole<G>;
    const partitions = role?.partitions;
    if (partitions && typeof partitions === 'object' && !Array.isArray(partitions)) {
      const preserved: Record<string, RolePartition> = {};
      for (const [modelId, scope] of Object.entries(partitions)) {
        const scalar = doc.getIn([roleName, 'partitions', modelId, 'value'], true);
        const item = scope.value;
        const numeric = typeof item === 'bigint' || typeof item === 'number';
        const formatted = numeric
          ? (isScalar(scalar) && scalar.source) || item.toString()
          : JSON.stringify(item);
        preserved[modelId] = { ...scope, value: item, raw: formatted };
      }
      result[roleName] = { ...role, partitions: preserved };
    } else {
      result[roleName] = role;
    }
  }
  return result;
}

export function parsePartitionValueToken(modelId: string, rawInput: string): string {
  const trimmed = rawInput.trim();
  let parsedJson: unknown;
  try {
    parsedJson = JSON.parse(trimmed);
  } catch {
    throw new Error(t('请为 {0} 输入 JSON 字符串、数字或布尔值。', modelId));
  }
  if (typeof parsedJson !== 'string' && typeof parsedJson !== 'number' && typeof parsedJson !== 'boolean') {
    throw new Error(t('{0} 的租户值须为字符串、布尔值或有限数字。', modelId));
  }
  if (typeof parsedJson === 'number') {
    if (!Number.isFinite(parsedJson)) {
      throw new Error(t('{0} 的租户值须为字符串、布尔值或有限数字。', modelId));
    }
    const doc = parseDocument(trimmed, { intAsBigInt: true });
    if (!doc.errors.length && isScalar(doc.contents) && typeof doc.contents.value === 'bigint') {
      const exact = doc.contents.value;
      if (exact < MIN_I64 || exact > MAX_U64) {
        throw new Error(t('{0} 的租户值须为字符串、布尔值或 64 位范围内的数字。', modelId));
      }
      return exact.toString();
    }
    return trimmed;
  }
  return JSON.stringify(parsedJson);
}

export function serializeRoleUpdate(input: {
  version?: string;
  grants: RoleGrants;
  members: string[];
  scopes: Record<string, { column: string; value: string }>;
}): string {
  const partitionEntries = Object.entries(input.scopes)
    .filter(([id, term]) => Object.hasOwn(input.grants, id) && input.grants[id].includes('query') && (term.column.trim() || term.value.trim()))
    .map(([id, term]) => {
      const column = term.column.trim();
      if (!column) throw new Error(t('请填写 {0} 的租户字段。', id));
      const valueToken = parsePartitionValueToken(id, term.value);
      return `${JSON.stringify(id)}:{"column":${JSON.stringify(column)},"op":"eq","value":${valueToken}}`;
    });
  const fields: string[] = [];
  if (input.version !== undefined) fields.push(`"version":${JSON.stringify(input.version)}`);
  fields.push(`"grants":${JSON.stringify(input.grants)}`);
  fields.push(`"members":${JSON.stringify(input.members)}`);
  fields.push(`"partitions":{${partitionEntries.join(',')}}`);
  return `{${fields.join(',')}}`;
}

export function serializeRoleRequest(input: {
  remove: boolean;
  version?: string;
  grants: RoleGrants;
  members: string[];
  scopes: Record<string, { column: string; value: string }>;
}): string {
  if (input.remove) return JSON.stringify(input.version);
  return serializeRoleUpdate(input);
}
