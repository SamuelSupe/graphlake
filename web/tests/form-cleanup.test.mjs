import assert from 'node:assert/strict';
import { test } from 'node:test';
import { documentOf, modelOf } from '../src/model.ts';
import { parseDeletionValue, sanitizeLocalTableSelection, switchStorageProvider } from '../src/formCleanup.ts';

test('switchStorageProvider clears inapplicable keys across S3, Azure, and GCS transitions', () => {
  const doc = documentOf(`graph: lake
sources:
  obj:
    type: object_storage
    storage:
      provider: s3
      bucket: analytics
      region: us-east-1
      access_key_env: AWS_KEY
      secret_key_env: AWS_SECRET
      session_token_env: AWS_TOKEN
      endpoint: https://s3.example.com
    format: parquet
    tables: {}
nodes: {}
edges: {}
`);

  // S3 -> MinIO retains S3-compatible fields
  switchStorageProvider(doc, ['sources', 'obj'], 'minio');
  let storage = modelOf(doc.toString()).sources.obj.storage;
  assert.deepEqual(storage, {
    provider: 'minio',
    bucket: 'analytics',
    region: 'us-east-1',
    access_key_env: 'AWS_KEY',
    secret_key_env: 'AWS_SECRET',
    session_token_env: 'AWS_TOKEN',
    endpoint: 'https://s3.example.com',
  });

  // MinIO -> Azure clears S3 auth/region keys, retains bucket + endpoint
  switchStorageProvider(doc, ['sources', 'obj'], 'azure');
  doc.setIn(['sources', 'obj', 'storage', 'account'], 'acct');
  doc.setIn(['sources', 'obj', 'storage', 'account_key_env'], 'AZURE_KEY');
  storage = modelOf(doc.toString()).sources.obj.storage;
  assert.deepEqual(storage, {
    provider: 'azure',
    bucket: 'analytics',
    endpoint: 'https://s3.example.com',
    account: 'acct',
    account_key_env: 'AZURE_KEY',
  });

  // Azure -> GCS clears account, account_key_env, and endpoint
  switchStorageProvider(doc, ['sources', 'obj'], 'gcs');
  doc.setIn(['sources', 'obj', 'storage', 'service_account_env'], 'GCS_CREDS');
  storage = modelOf(doc.toString()).sources.obj.storage;
  assert.deepEqual(storage, {
    provider: 'gcs',
    bucket: 'analytics',
    service_account_env: 'GCS_CREDS',
  });

  // GCS -> S3 clears service_account_env
  switchStorageProvider(doc, ['sources', 'obj'], 's3');
  storage = modelOf(doc.toString()).sources.obj.storage;
  assert.deepEqual(storage, {
    provider: 's3',
    bucket: 'analytics',
  });
});

test('sanitizeLocalTableSelection resets lookback and deleted when keys/watermark clear or conflict', () => {
  const base = {
    selected: ['id', 'updated_at', 'is_deleted', 'name'],
    keys: ['id'],
    watermark: 'updated_at',
    deleted: 'is_deleted',
    lookback: '30',
  };

  // Valid incremental config stays intact
  assert.deepEqual(sanitizeLocalTableSelection(base), base);

  // Clearing watermark resets lookback and deleted
  assert.deepEqual(sanitizeLocalTableSelection({ ...base, watermark: '' }), {
    ...base,
    watermark: '',
    deleted: '',
    lookback: '0',
  });

  // Unchecking all keys resets lookback and deleted
  assert.deepEqual(sanitizeLocalTableSelection({ ...base, keys: [] }), {
    ...base,
    keys: [],
    deleted: '',
    lookback: '0',
  });

  // Selecting deleted column as a primary key clears deleted (keeps lookback)
  assert.deepEqual(sanitizeLocalTableSelection({ ...base, keys: ['id', 'is_deleted'] }), {
    ...base,
    keys: ['id', 'is_deleted'],
    deleted: '',
  });

  // Selecting deleted column as watermark clears deleted (keeps lookback)
  assert.deepEqual(sanitizeLocalTableSelection({ ...base, watermark: 'is_deleted' }), {
    ...base,
    watermark: 'is_deleted',
    deleted: '',
  });

  // Deselecting watermark column cascades cleanup
  assert.deepEqual(sanitizeLocalTableSelection({ ...base, selected: ['id', 'is_deleted', 'name'] }), {
    selected: ['id', 'is_deleted', 'name'],
    keys: ['id'],
    watermark: '',
    deleted: '',
    lookback: '0',
  });
});

test('an exact delete value preserves false and zero and never rounds an integer', () => {
  assert.equal(parseDeletionValue('Int64', ''), undefined);
  assert.equal(parseDeletionValue('Boolean', 'false'), false);
  assert.equal(parseDeletionValue('Int32', '0'), 0);
  assert.equal(parseDeletionValue('Int8', '-128'), -128);
  assert.equal(parseDeletionValue('UInt8', '255'), 255);
  for (const [type, input] of [['Boolean', '0'], ['Int32', 'true'], ['UInt8', '-1'], ['Int8', '128'], ['Int64', '9007199254740993'], ['Int32', '1.5'], ['Int32', ' ']]) {
    assert.equal(parseDeletionValue(type, input), null);
  }
});
