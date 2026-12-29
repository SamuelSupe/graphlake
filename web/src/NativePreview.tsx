import { useEffect, useRef, useState } from 'react';
import { useServiceOptions } from './runtimeLimits';
import { api, errorText } from './api';
import { nativePreviewPayload } from './nativeTables';
import { t } from './locale';

type Preview = { columns: string[]; rows: (string | null)[][]; partial: boolean; version: string };
type Measurement = { fields: { name: string; value_type?: string; tags?: string[] }[] };

export function NativePreview({ model, source, table }: { model: string; source: Record<string, unknown>; table: string }) {
  const rows = useServiceOptions()?.runtime_limits.service.native_preview_rows;
  const [result, setResult] = useState<Preview>();
  const [measurement, setMeasurement] = useState('');
  const [fields, setFields] = useState<Measurement['fields']>();
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState('');
  const active = useRef<AbortController | null>(null);
  const preview = nativePreviewPayload(source, table);
  useEffect(() => {
    setResult(undefined); setFields(undefined); setBusy(false); setError('');
    return () => active.current?.abort();
  }, [model, preview.body]);
  async function run(name?: string) {
    const requestPayload = name ? nativePreviewPayload(source, table, name) : preview;
    if (requestPayload.error) {
      setResult(undefined); setFields(undefined); setError(requestPayload.error);
      return;
    }
    active.current?.abort();
    const controller = new AbortController();
    active.current = controller;
    setBusy(true); setError(''); setFields(undefined); setResult(undefined);
    try {
      const url = '/models/' + model + '/native-preview';
      if (name) {
        const data = await api<Measurement>(url, { method: 'POST', signal: controller.signal, body: requestPayload.body });
        if (!controller.signal.aborted) setFields(data.fields);
      } else {
        const data = await api<Preview>(url, { method: 'POST', signal: controller.signal, body: requestPayload.body });
        if (!controller.signal.aborted) setResult(data);
      }
    } catch (cause) { if (!controller.signal.aborted) setError(errorText(cause)); }
    finally { if (!controller.signal.aborted) setBusy(false); }
  }
  return <section className="form-fields" aria-label={t('查询预览')}>
    <button className="button" type="button" disabled={busy} onClick={() => run()}>{busy ? t('正在查询…') : rows ? t('预览前 {0} 行', rows) : t('查询预览')}</button>
    {source.type === 'guance' && table === 'measurements' && <>
      <label>{t('指标集')}<input value={measurement} onChange={e => {setMeasurement(e.target.value); setFields(undefined);}} /></label>
      <button className="button" type="button" disabled={!measurement.trim() || busy} onClick={() => run(measurement.trim())}>{t('读取指标字段')}</button>
    </>}
    {fields && <pre>{JSON.stringify(fields, null, 2)}</pre>}
    {error && <p className="inline-error" role="alert">{error}</p>}
    {result && <><p role="status">{result.partial ? t('部分结果') : t('完整结果')} · {result.rows.length === 1 ? t('1 行') : t('{0} 行', result.rows.length)}</p>
      <div className="source-column-table"><table><thead><tr>{result.columns.map(c => <th scope="col" key={c}>{c}</th>)}</tr></thead>
        <tbody>{result.rows.map((r,i) => <tr key={i}>{r.map((v,j) => <td key={j}>{v ?? 'NULL'}</td>)}</tr>)}</tbody></table></div>
    </>}
  </section>;
}
