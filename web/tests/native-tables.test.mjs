import assert from 'node:assert/strict';
import { test } from 'node:test';
import { documentOf, modelOf } from '../src/model.ts';
import {
  knownNativeTables,
  nativeColumnTypes,
  nativePreviewPayload,
  serializeJson,
  updateTimeRange,
  validateGuanceTimeRange,
} from '../src/nativeTables.ts';

test('updateTimeRange updates Guance time_range atomically and never emits empty strings or nulls', () => {
  const doc = documentOf(`graph: obs
sources:
  guance_prod:
    type: guance
    connection: PROD
    tables:
      logs:
        query: "L::logs:(id)"
        columns:
          - { name: id, data_type: Utf8, nullable: false }
nodes: {}
edges: {}
`);
  const entry = ['sources', 'guance_prod', 'tables', 'logs'];

  // Filling end time first must not create [null, ts]
  assert.equal(updateTimeRange(doc, entry, ['', '1700003600000']), false);
  assert.equal(modelOf(doc.toString()).sources.guance_prod.tables.logs.time_range, undefined);

  // Filling start time only also keeps time_range omitted
  assert.equal(updateTimeRange(doc, entry, ['1700000000000', '']), false);
  assert.equal(modelOf(doc.toString()).sources.guance_prod.tables.logs.time_range, undefined);

  // Filling both valid bounds writes exact integer tuple, including >2^53 i64 values
  assert.equal(updateTimeRange(doc, entry, ['9007199254740993', '9223372036854775807']), true);
  const yaml = doc.toString();
  assert.doesNotMatch(yaml, /'9007199254740993'|"9007199254740993"/);
  assert.deepEqual(modelOf(yaml).sources.guance_prod.tables.logs.time_range, [9007199254740993n, 9223372036854775807n]);

  // Clearing either bound deletes time_range instead of writing ''
  assert.equal(updateTimeRange(doc, entry, ['9007199254740993', '']), false);
  assert.equal(modelOf(doc.toString()).sources.guance_prod.tables.logs.time_range, undefined);

  // Out-of-i64-range or negative bounds are not written
  assert.equal(updateTimeRange(doc, entry, ['100', '9223372036854775808']), false);
  assert.equal(updateTimeRange(doc, entry, ['-1', '100']), false);
  assert.equal(modelOf(doc.toString()).sources.guance_prod.tables.logs.time_range, undefined);
});

test('serializeJson and nativePreviewPayload preserve exact >2^53 BigInt tokens and guard Object.hasOwn', () => {
  const source = {
    type: 'guance',
    connection: 'PROD',
    tables: {
      events: {
        query: 'L::events:(id)',
        time_range: [9007199254740993n, 9223372036854775807n],
        columns: [{ name: 'id', data_type: 'Int64', nullable: false }],
      },
    },
  };
  const valid = nativePreviewPayload(source, 'events');
  assert.equal(valid.error, undefined);
  assert.match(valid.body, /"time_range":\[9007199254740993,9223372036854775807\]/);
  assert.doesNotMatch(valid.body, /"9007199254740993"/);
  assert.equal(serializeJson({ a: 9007199254740993n, b: [1n, undefined, null], c: undefined }), '{"a":9007199254740993,"b":[1,null,null]}');

  // Prototype keys must not match source.tables
  const proto = nativePreviewPayload(source, 'toString');
  assert.equal(proto.error, undefined);
  assert.match(proto.body, /"tables":\{\}/);

  // Built-in Guance measurement request preserves structure cleanly
  const measurement = nativePreviewPayload(source, 'measurements', 'cpu');
  assert.equal(measurement.error, undefined);
  assert.match(measurement.body, /"measurement":"cpu"/);
  assert.match(measurement.body, /"tables":\{\}/);
});

test('nativePreviewPayload validates Guance and ScopeDB time_range before POST', () => {
  const guanceBase = { type: 'guance', connection: 'PROD', tables: {} };
  for (const bad of [undefined, ['', ''], [null, 100n], [200n, 100n], [100n, 100n], [-1n, 100n], [100n, 9223372036854775808n]]) {
    assert.equal(validateGuanceTimeRange(bad), undefined);
    const res = nativePreviewPayload({
      ...guanceBase,
      tables: { logs: { query: 'L::logs:(id)', ...(bad !== undefined ? { time_range: bad } : {}), columns: [] } },
    }, 'logs');
    assert.ok(res.error, `expected error for time_range=${String(bad)}`);
  }

  // Built-in Guance tables need no time_range
  assert.equal(nativePreviewPayload(guanceBase, 'services').error, undefined);

  // ScopeDB rejects time_range if present
  const scopeBad = nativePreviewPayload({
    type: 'scopedb',
    connection: 'PROD',
    tables: { spans: { query: 'FROM spans SELECT id', time_range: [1n, 2n], columns: [] } },
  }, 'spans');
  assert.ok(scopeBad.error);
});

test('ScopeDB column datalist suggests Timestamp(Nanosecond, None) and knownNativeTables exposes built-ins', () => {
  const scopeTypes = nativeColumnTypes('scopedb');
  assert.ok(scopeTypes.includes('Timestamp(Nanosecond, None)'));
  assert.ok(!scopeTypes.includes('Timestamp(Microsecond, None)'));
  assert.ok(nativeColumnTypes('guance').includes('Timestamp(Microsecond, None)'));

  assert.deepEqual(
    knownNativeTables({ type: 'guance', tables: { logs: {}, services: {} } }),
    ['services', 'monitors', 'measurements', 'logs'],
  );
  assert.deepEqual(knownNativeTables({ type: 'scopedb', tables: { traces: {} } }), ['traces']);
});
