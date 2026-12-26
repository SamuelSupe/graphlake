import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  formatPartitionValue,
  parsePartitionValueToken,
  parseRolesJson,
  serializeRoleRequest,
  serializeRoleUpdate,
} from '../src/rolePartitions.ts';

test('parseRolesJson and serializeRoleUpdate preserve exact 64-bit integer tenant partitions', () => {
  const raw = JSON.stringify({
    analyst: {
      version: 'v1',
      grants: { payments: ['query'], audit: ['auditor'] },
      members: ['alice'],
      partitions: {
        payments: { column: 'tenant_id', op: 'eq', value: '__BIG__' },
      },
    },
    signed: {
      version: 'v2',
      grants: { min_m: ['query'], max_u: ['query'], flt: ['query'], str: ['query'], bool: ['query'] },
      members: [],
      partitions: {
        min_m: { column: 't', op: 'eq', value: '__MIN__' },
        max_u: { column: 't', op: 'eq', value: '__UMAX__' },
        flt: { column: 't', op: 'eq', value: '__FLT__' },
        str: { column: 't', op: 'eq', value: 'acme' },
        bool: { column: 't', op: 'eq', value: true },
      },
    },
  })
    .replace('"__BIG__"', '9007199254740993')
    .replace('"__MIN__"', '-9223372036854775808')
    .replace('"__UMAX__"', '18446744073709551615')
    .replace('"__FLT__"', '1.0');

  const decoded = parseRolesJson(raw);
  assert.equal(decoded.analyst.partitions.payments.value, 9007199254740993n);
  assert.equal(formatPartitionValue(decoded.analyst.partitions.payments), '9007199254740993');
  assert.equal(decoded.signed.partitions.min_m.value, -9223372036854775808n);
  assert.equal(formatPartitionValue(decoded.signed.partitions.min_m), '-9223372036854775808');
  assert.equal(decoded.signed.partitions.max_u.value, 18446744073709551615n);
  assert.equal(formatPartitionValue(decoded.signed.partitions.max_u), '18446744073709551615');
  assert.equal(formatPartitionValue(decoded.signed.partitions.flt), '1.0');
  assert.equal(formatPartitionValue(decoded.signed.partitions.str), '"acme"');
  assert.equal(formatPartitionValue(decoded.signed.partitions.bool), 'true');

  const putBody = serializeRoleUpdate({
    version: decoded.analyst.version,
    grants: decoded.analyst.grants,
    members: decoded.analyst.members,
    scopes: {
      payments: { column: 'tenant_id', value: formatPartitionValue(decoded.analyst.partitions.payments) },
      // Non-query model scope should be ignored on PUT
      audit: { column: '', value: 'not-valid-json' },
    },
  });
  assert.match(putBody, /"value":9007199254740993\}/);
  assert.doesNotMatch(putBody, /"9007199254740993"/);
  assert.doesNotMatch(putBody, /"audit":\{/);

  const reparsed = parseRolesJson(`{"analyst":${putBody}}`);
  assert.equal(reparsed.analyst.partitions.payments.value, 9007199254740993n);
});

test('serializeRoleRequest skips partition validation when removing a role', () => {
  const deleteBody = serializeRoleRequest({
    remove: true,
    version: 'v-broken',
    grants: { payments: ['query'] },
    members: ['alice'],
    scopes: {
      payments: { column: '', value: '{broken json' },
    },
  });
  assert.equal(deleteBody, '"v-broken"');
});

test('parsePartitionValueToken rejects malformed, non-scalar, non-finite, and out-of-64-bit values', () => {
  assert.equal(parsePartitionValueToken('m', '9223372036854775807'), '9223372036854775807');
  assert.equal(parsePartitionValueToken('m', '-9223372036854775808'), '-9223372036854775808');
  assert.equal(parsePartitionValueToken('m', '18446744073709551615'), '18446744073709551615');
  assert.equal(parsePartitionValueToken('m', '1.0'), '1.0');
  assert.equal(parsePartitionValueToken('m', '"tenant"'), '"tenant"');
  assert.equal(parsePartitionValueToken('m', 'false'), 'false');

  for (const invalid of ['', 'unquoted', 'null', '[]', '{}', '1e999', '18446744073709551616', '-9223372036854775809']) {
    assert.throws(() => parsePartitionValueToken('m', invalid), `expected rejection for ${invalid}`);
  }
});
