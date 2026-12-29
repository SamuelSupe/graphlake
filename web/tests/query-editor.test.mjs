import assert from 'node:assert/strict';
import { test } from 'node:test';
import { queryLimitErrors, queryParameterError } from '../src/queryParameters.ts';
import { schemaCompletions, typeSampleQuery } from '../src/queryCompletions.ts';
import { previewNotice, resolveServiceOptions } from '../src/runtimeLimits.ts';

test('pending options keep the canvas unavailable, while a legacy response enables the default limit', () => {
  assert.equal(resolveServiceOptions(undefined), undefined);
  const legacy = { timeout_ms: 2000, query_recovery: true, mutation_receipts: false };
  assert.equal(resolveServiceOptions(legacy).runtime_limits.canvas_elements, 3000);
  const configured = resolveServiceOptions({ ...legacy, runtime_limits: { canvas_elements: 3, force_vertices: 2 } });
  assert.equal(configured.runtime_limits.canvas_elements, 3);
  assert.equal(configured.runtime_limits.force_vertices, 2);
  assert.equal(configured.query_recovery, true);
});

test('a row that cannot fit has a distinct preview notice, with export guidance only for authorized users', () => {
  const page = { truncated: true, rows: [], snapshot_complete: false };
  assert.equal(previewNotice({ ...page, truncated: false }, false), '');
  const firstRow = previewNotice(page, false);
  assert.equal(firstRow, 'The first row exceeds the preview size limit. Select fewer columns or shorten the field values.');
  assert.equal(previewNotice({ ...page, snapshot_complete: true }, false), firstRow);
  assert.ok(previewNotice(page, true).includes('Keep full results'));
  assert.ok(previewNotice({ ...page, snapshot_complete: true }, true).includes('available for download'));
  assert.equal(previewNotice({ ...page, rows: [['x']] }, false), 'Showing only the first row.');
  assert.equal(previewNotice({ ...page, rows: [['x'], ['y']] }, false), 'Showing only the first 2 rows.');
});

test('model completion includes business keys and safely quotes identifiers for each dialect', () => {
  const schema = { graph: 'demo', nodes: { 'User name': { key: ['tenant_id', 'id'], properties: ['display"name'] } },
    edges: { "Paid'By": { key: ['id'], properties: ['amount'], from: { node: 'User name' }, to: { node: 'User name' } } } };
  assert.equal(schemaCompletions(schema, 'cypher').find(item => item.label === 'User name').apply, '`User name`');
  assert.equal(schemaCompletions(schema, 'sql').find(item => item.label === 'display"name').apply, '"display""name"');
  assert.equal(schemaCompletions(schema, 'gremlin').find(item => item.label === "Paid'By").apply, "'Paid\\'By'");
  const fields = schemaCompletions(schema, 'cypher').filter(item => item.type === 'property');
  assert.equal(fields.filter(item => item.label === 'id').length, 1);
  assert.ok(fields.some(item => item.label === 'tenant_id'));
  assert.deepEqual(schemaCompletions(undefined, 'cypher'), []);
});

test('type samples quote model names and bound relationship paths and node results', () => {
  assert.equal(typeSampleQuery('nodes', 'Account'), 'MATCH (n:Account) RETURN n LIMIT 25');
  assert.equal(typeSampleQuery('edges', 'paid` by'), 'MATCH p = ()-[:`paid`` by`]->() RETURN p LIMIT 25');
});

test('Cypher parameter input accepts optional objects and enforces the API byte limit', () => {
  for (const raw of ['', '  ', '{}', '{"ids":[1,2],"tag":null}']) assert.equal(queryParameterError(raw), '');
  for (const raw of ['{', '[]', 'null', '42', '"text"']) assert.ok(queryParameterError(raw));
  const value = '{"x":"' + '界'.repeat(21842) + '"}  ';
  assert.equal(Buffer.byteLength(value), 65536);
  assert.equal(queryParameterError(value), '');
  assert.ok(queryParameterError(value + ' '));
});

test('query and template limits identify the field to correct and allow server defaults', () => {
  const valid = { timeout: false, max_observation_age_seconds: false, max_reconciliation_age_seconds: false };
  assert.deepEqual(queryLimitErrors('', {}), valid);
  assert.deepEqual(queryLimitErrors('60000', { max_observation_age_seconds: 1, max_reconciliation_age_seconds: 2592000 }), valid);
  assert.deepEqual(queryLimitErrors('60001', { max_observation_age_seconds: 0 }), {
    ...valid, timeout: true, max_observation_age_seconds: true,
  });
  assert.deepEqual(queryLimitErrors('1', { max_observation_age_seconds: 60, max_reconciliation_age_seconds: 1.5 }), {
    ...valid, max_reconciliation_age_seconds: true,
  });
});

test('partial runtime settings merge per section and enforce the configured request timeout', () => {
  const service = resolveServiceOptions({ timeout_ms: 60000, runtime_limits: {
    service: { max_timeout_ms: 90000 }, tasks: { max_cases: 2 }, query: { search_page_size: 5 }
  } });
  const { service: limits, tasks, query } = service.runtime_limits;
  assert.equal(limits.mcp_max_rows, 500);
  assert.equal(tasks.max_cases, 2);
  assert.equal(tasks.max_suite_bytes, 1048576);
  assert.equal(query.search_page_size, 5);
  assert.equal(queryLimitErrors('90000', {}, limits.max_timeout_ms).timeout, false);
  assert.equal(queryLimitErrors('90001', {}, limits.max_timeout_ms).timeout, true);
});
