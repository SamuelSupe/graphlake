import { t } from './locale.ts';
import { isMap, isScalar, isSeq, parseDocument, stringify } from 'yaml';
import type { ValidationSite } from './api';

export type BuiltinTasks = Record<string, { anchor: string; steps: Record<string, string[]>; fields?: string[] }>;
export type Section = 'sources' | 'nodes' | 'edges';
export type Selection = { section: Section; name: string };
export type ModelMap = Record<string, Record<string, unknown>>;
export type Model = { graph: string; sources: ModelMap; nodes: ModelMap; edges: ModelMap; tasks: string[]; taskDefinitions: ModelMap };
export type Endpoint = { node: string; columns: string[] };
export type YamlDocument = ReturnType<typeof parseDocument>;
export type ValidationTarget = { selection: Selection; control: string; caption: string };

export const modelIdPattern = '[A-Za-z0-9][A-Za-z0-9_\\-]{0,63}';
export const text = (value: unknown) => typeof value === 'string' ? value : '';
export const strings = (value: unknown): string[] => Array.isArray(value) ? value.map(text) : [];
const isRecord = (value: unknown): value is Record<string, unknown> =>
  value !== null && typeof value === 'object' && !Array.isArray(value);
export const record = (value: unknown): Record<string, unknown> => isRecord(value) ? value : {};

export function documentOf(yaml: string) {
  const doc = parseDocument(yaml, { intAsBigInt: true });
  if (doc.errors.length) throw doc.errors[0];
  if (!isMap(doc.contents)) throw new Error(t('配置根节点必须为 YAML 映射'));
  return doc;
}

export function modelOf(yaml: string): Model {
  const value = record(documentOf(yaml).toJS({ maxAliasCount: 50 }));
  const section = (key: Section | 'task_definitions') => {
    const mapping = value[key];
    if (mapping === undefined) return {};
    if (!isRecord(mapping)) throw new Error(t('{0} 必须为 YAML 映射', key));
    return Object.fromEntries(Object.entries(mapping).map(([name, item]) => {
      if (!isRecord(item)) throw new Error(t('{0} 必须为 YAML 映射', key + '.' + name));
      return [name, item];
    }));
  };
  return { graph: text(value.graph), sources: section('sources'), nodes: section('nodes'), edges: section('edges'), tasks: strings(value.tasks), taskDefinitions: section('task_definitions') };
}

export function emptyModel(name: string) {
  const doc = documentOf('graph: ""\nsources: {}\nnodes: {}\nedges: {}\n');
  doc.set('graph', name);
  return doc.toString();
}

export function endpoint(value: unknown): Endpoint {
  const item = record(value);
  return { node: text(item.node), columns: strings(item.columns) };
}

export function edgeNameIssue(model: Pick<Model, 'nodes' | 'edges'>, name: string) {
  if (!name.trim()) return t('请输入边类型名称');
  if (Object.hasOwn(model.nodes, name) || Object.hasOwn(model.edges, name)) return t('名称已存在');
}

export function addEdgeType(doc: YamlDocument, model: Model, name: string, from: string, to: string) {
  const issue = edgeNameIssue(model, name);
  if (issue) throw new Error(issue);
  if (!Object.hasOwn(model.nodes, from) || !Object.hasOwn(model.nodes, to)) throw new Error(t('请选择有效的起点和终点'));
  const end = (node: string) => ({ node, columns: strings(model.nodes[node].key).map(() => '') });
  doc.setIn(['edges', name], { source: '', key: [], from: end(from), to: end(to), properties: [] });
}

export function sourceLabel(value: unknown) {
  const source = text(value);
  return ({
    postgres: 'PostgreSQL', parquet: 'Parquet', csv: 'CSV', jsonl: 'JSON Lines', mysql: 'MySQL', iceberg: 'Iceberg',
    delta: 'Delta Lake', bigquery: 'BigQuery', snowflake: 'Snowflake',
    clickhouse: 'ClickHouse', trino: 'Trino', mongodb: 'MongoDB (Trino)', sqlite: 'SQLite',
    sqlserver: 'SQL Server (Trino)', oracle: 'Oracle (Trino)',
    guance: t('观测云'), scopedb: 'ScopeDB', duckdb: 'DuckDB', doris: 'Apache Doris', starrocks: 'StarRocks', tidb: 'TiDB', oceanbase: 'OceanBase', mariadb: 'MariaDB',
    sqlserver_native: t('SQL Server（直连）'), oracle_native: t('Oracle（直连）'), mongodb_native: t('MongoDB（直连）'), databricks: 'Databricks SQL', object_storage: t('对象存储'),
    elasticsearch: 'Elasticsearch', redshift: 'Redshift', spanner: 'Spanner', sap_hana: 'SAP HANA',
  } as Record<string, string>)[source] ?? source;
}

function sourceMappings(model: Model, source: string) {
  const prefix = source + '.';
  return (['nodes', 'edges'] as const).flatMap(section => Object.entries(model[section]).flatMap(([name, item]) => {
    const tables: { path: [typeof section, string, ...(string | number)[]]; table: string }[] = [];
    const input = (table: unknown, path: (string | number)[]) => {
      if (typeof table === 'string' && table.startsWith(prefix)) tables.push({ path: [section, name, ...path], table });
    };
    input(item.source, ['source']);
    if (Array.isArray(item.inputs)) item.inputs.forEach((entry, index) => input(record(entry).table, ['inputs', index, 'table']));
    return tables;
  }));
}

export function mappedTypes(model: Model, source: string) {
  const types = new Map<string, { section: 'nodes' | 'edges'; name: string }>();
  for (const { path: [section, name] } of sourceMappings(model, source)) {
    types.set(section + ':' + name, { section, name });
  }
  return [...types.values()];
}

export function sourceUsers(model: Model, source: string) {
  return [...new Set(sourceMappings(model, source).map(({ path }) => String(path[1])))];
}

function builtinLabels(doc: YamlDocument, model: Model, schemas: BuiltinTasks) {
  const labels = new Set<string>();
  for (const id of model.tasks) {
    if (!Object.hasOwn(schemas, id)) continue;
    const { anchor, steps } = schemas[id];
    labels.add(anchor);
    const selected = doc.getIn(['task_options', 'steps', id], true);
    const kinds = isSeq(selected) ? strings(selected.toJSON()) : Object.keys(steps);
    for (const kind of kinds) {
      if (Object.hasOwn(steps, kind)) for (const label of steps[kind]) labels.add(label);
    }
  }
  return labels;
}

export function rename(doc: YamlDocument, model: Model, section: Section, before: string, after: string, schemas: BuiltinTasks = {}) {
  const map = doc.get(section, true);
  if (!isMap(map)) throw new Error(t('无法编辑此映射，请使用 YAML'));
  const pair = map.items.find(item => isScalar(item.key) && item.key.value === before);
  if (!pair || !isScalar(pair.key)) throw new Error(t('未找到待重命名的映射'));
  pair.key.value = after;
  if (section === 'sources') {
    for (const { path, table } of sourceMappings(model, before)) {
      const reference = doc.getIn(path, true);
      if (isScalar(reference)) reference.value = after + table.slice(before.length);
      else doc.setIn(path, after + table.slice(before.length));
    }
    return;
  }
  for (const [id, definition] of Object.entries(model.taskDefinitions)) {
    if (section === 'nodes' && definition.anchor === before) doc.setIn(['task_definitions', id, 'anchor'], after);
    if (section === 'edges' && Array.isArray(definition.steps)) definition.steps.forEach((step, index) => {
      const path = record(step).path;
      if (Array.isArray(path)) path.forEach((hop, i) => {
        if (record(hop).edge === before) doc.setIn(['task_definitions', id, 'steps', index, 'path', i, 'edge'], after);
      });
    });
  }
  if (builtinLabels(doc, model, schemas).has(before) && !doc.hasIn(['task_options', 'labels', before])) {
    doc.setIn(['task_options', 'labels', before], after);
  }
  const aliases = doc.getIn(['task_options', 'labels'], true);
  if (isMap(aliases)) for (const item of aliases.items) {
    if (isScalar(item.value) && item.value.value === before) item.value.value = after;
  }
  if (section !== 'nodes') return;
  for (const [name, edge] of Object.entries(model.edges)) {
    for (const side of ['from', 'to']) {
      if (endpoint(edge[side]).node === before) doc.setIn(['edges', name, side, 'node'], after);
    }
  }
}

export function incidentEdgeTypes(model: Model, node: string) {
  return Object.entries(model.edges).filter(([, edge]) =>
    endpoint(edge.from).node === node || endpoint(edge.to).node === node).map(([name]) => name);
}

export function removeGraphType(doc: YamlDocument, model: Model, section: Section, name: string, schemas: BuiltinTasks = {}) {
  if (section !== 'sources') {
    const removed = new Set([name, ...(section === 'nodes' ? incidentEdgeTypes(model, name) : [])]);
    const used = [...builtinLabels(doc, model, schemas)].some(label =>
      removed.has(text(doc.getIn(['task_options', 'labels', label])) || label));
    if (used || Object.values(model.taskDefinitions).some(task =>
      removed.has(text(task.anchor)) || Array.isArray(task.steps) && task.steps.some(step => {
        const path = record(step).path;
        return Array.isArray(path) && path.some(hop => removed.has(text(record(hop).edge)));
      }))) throw new Error(t('请先修改引用该标签或关联边的业务任务。'));
  }
  if (section === 'sources' && sourceUsers(model, name).length) throw new Error(t('请先替换引用此数据源的来源表'));
  if (section === 'nodes') {
    if (Object.keys(model.nodes).length <= 1) throw new Error(t('图模型至少需要一个节点标签'));
    for (const edge of incidentEdgeTypes(model, name)) doc.deleteIn(['edges', edge]);
  }
  doc.deleteIn([section, name]);
}

export const temporalFields = [
  ['valid_from', t('生效时间列')], ['valid_to', t('失效时间列')], ['current_flag', t('当前记录标记列')],
] as const;

export const validationControl = (...parts: (string | number)[]) => JSON.stringify(parts);

export function sourceSignature(model: Model, table: string) {
  const dot = table.indexOf('.');
  if (dot < 1) return undefined;
  const source = Object.hasOwn(model.sources, table.slice(0, dot)) ? model.sources[table.slice(0, dot)] : undefined;
  return source && stringify(source);
}

export function validationTargets(model: Model, location: ValidationSite): ValidationTarget[] {
  const found: ValidationTarget[] = [];
  for (const section of ['nodes', 'edges'] as const) {
    for (const [name, item] of Object.entries(model[section])) {
      const add = (caption: string, ...control: (string | number)[]) => {
        found.push({ selection: { section, name }, control: validationControl(...control), caption: name + ' · ' + caption });
      };
      const fields = [
        { key: 'key', title: t('业务键'), columns: strings(item.key) },
        { key: 'properties', title: t('属性'), columns: strings(item.properties) },
        { key: 'from', title: t('起点映射'), columns: endpoint(item.from).columns },
        { key: 'to', title: t('终点映射'), columns: endpoint(item.to).columns },
      ];
      if (location.kind === 'input_column') {
        if (name === location.label) add(t('来源 {0} · {1}', (location.input + 1), location.column), 'column', location.input, location.column);
        continue;
      }
      if (location.kind === 'field') {
        if (name !== location.label) continue;
        const field = fields.find(value => value.key === location.field);
        if (field && location.index !== null) {
          add(field.title + ' ' + (location.index + 1), field.key, location.index);
          const logical = field.columns[location.index];
          if (logical && Array.isArray(item.inputs)) item.inputs.forEach((_, index) =>
            add(t('来源 {0} · {1}', (index + 1), logical), 'column', index, logical));
        }
        else if (location.field === 'source') {
          if (location.index === null) add(t('来源表'), 'table');
          else add(t('来源表 {0}', (location.index + 1)), 'table', location.index);
        }
        else if (field) add(field.title, field.key);
        else if (location.field === 'scd2') add(t('时态建模'), 'scd2');
        else if (location.field === 'semantics') add(t('业务语义'), 'semantics');
        else add(t('数据映射'), 'mapping');
        continue;
      }
      const { column, table } = location;
      if (item.source === table) {
        const count = found.length;
        if (column !== null) for (const field of fields) {
          field.columns.forEach((value, index) => {
            if (value === column) add(field.title + ' ' + (index + 1), field.key, index);
          });
        }
        if (column !== null) for (const [key, caption] of temporalFields) {
          if (record(item.scd2)[key] === column) add(caption, 'scd2', key);
        }
        if (found.length === count) add(t('来源表'), 'table');
      }
      if (Array.isArray(item.inputs)) item.inputs.map(record).forEach((input, index) => {
        if (input.table !== table) return;
        const count = found.length;
        if (column !== null) {
          const maps = record(input.columns);
          const logical = new Set([...fields.flatMap(field => field.columns), ...temporalFields.map(([key]) => text(record(item.scd2)[key])).filter(Boolean), ...Object.keys(maps)]);
          for (const key of logical) {
            if ((text(maps[key]) || key) === column) add(t('来源 {0} · {1}', (index + 1), key), 'column', index, key);
          }
          if (Array.isArray(input.where)) input.where.map(record).forEach((filter, rule) => {
            if (filter.column === column) add(t('来源 {0} · 过滤列 {1}', (index + 1), (rule + 1)), 'filter', index, rule);
          });
        }
        if (found.length === count) add(t('来源表 {0}', (index + 1)), 'table', index);
      });
    }
  }
  return found;
}

// Keep existing YAML nodes intact when converting a single input or moving one.
export function appendMappingInput(doc: YamlDocument, path: string[]) {
  const inputs = [...path, 'inputs'];
  const sequence = doc.getIn(inputs, true);
  if (isSeq(sequence) && sequence.items.length) {
    sequence.add(doc.createNode({ table: '' }));
  } else {
    const original = doc.getIn([...path, 'source'], true);
    doc.setIn(inputs, doc.createNode([{ table: '' }, { table: '' }]));
    if (original) doc.setIn([...inputs, 0, 'table'], original);
    doc.deleteIn([...path, 'source']);
  }
}
