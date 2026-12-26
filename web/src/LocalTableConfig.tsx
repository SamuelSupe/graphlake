import { t } from './locale.ts';
import { useRef, useState, type FormEvent } from 'react';
import { ArrowRight, Clock3, Database, KeyRound, ListFilter, RefreshCw, Settings2 } from 'lucide-react';
import { api, errorText, type Column, type SavedModel } from './api';
import { sanitizeLocalTableSelection } from './formCleanup';
import { modelOf } from './model';
import { SourceBrowser } from './SourceBrowser';
import { Modal } from './ui';
import type { LocalTable, Mode } from './LocalTables';

export default function Configure({ saved, table, close, done }: { saved: SavedModel; table?: LocalTable; close: () => void; done: () => void }) {
  const [name, setName] = useState('');
  const [source, setSource] = useState('');
  const [columns, setColumns] = useState<Column[]>([]);
  const [selected, setSelected] = useState<string[]>([]);
  const [keys, setKeys] = useState<string[]>([]);
  const [watermark, setWatermark] = useState('');
  const [deleted, setDeleted] = useState('');
  const [lookback, setLookback] = useState('0');
  const [reconcile, setReconcile] = useState(String(table?.reconcile_interval_seconds ?? ''));
  const [mode, setMode] = useState<Mode>(table?.mode ?? 'full');
  const [periodic, setPeriodic] = useState(Boolean(table?.interval_seconds));
  const [interval, setInterval] = useState(String(table?.interval_seconds ?? 3600));
  const [timeout, setTimeoutValue] = useState(String(table?.timeout_seconds ?? 3600));
  const [loadNow, setLoadNow] = useState(true);
  const [browse, setBrowse] = useState(false);
  const [saving, setSaving] = useState(false);
  const [created, setCreated] = useState(false);
  const [error, setError] = useState('');
  const errorSummary = useRef<HTMLParagraphElement>(null);
  const canIncrement = table ? table.key_columns.length > 0 && Boolean(table.watermark_column) : true;

  function applySelection(patch: Partial<{ selected: string[]; keys: string[]; watermark: string; deleted: string; lookback: string }>) {
    const next = sanitizeLocalTableSelection({ selected, keys, watermark, deleted, lookback, ...patch });
    setSelected(next.selected);
    setKeys(next.keys);
    setWatermark(next.watermark);
    setDeleted(next.deleted);
    setLookback(next.lookback);
  }

  async function submit(event: FormEvent) {
    event.preventDefault(); setError('');
    const effective = sanitizeLocalTableSelection({ selected, keys, watermark, deleted, lookback });
    if (!table && (!source || !effective.selected.length || (mode === 'incremental' || effective.deleted || Number(effective.lookback)) && (!effective.keys.length || !effective.watermark))) {
      setError(t('请选择源表和字段；增量更新还需要主键和增量字段。'));
      requestAnimationFrame(() => errorSummary.current?.focus()); return;
    }
    setSaving(true);
    const base = '/models/' + saved.id + '/local-tables';
    try {
      const settings = { mode, interval_seconds: periodic ? Number(interval) : null, timeout_seconds: Number(timeout), reconcile_interval_seconds: reconcile ? Number(reconcile) : null };
      if (table) await api(base + '/' + table.name, { method: 'PUT', body: JSON.stringify({ revision: table.revision, ...settings }) });
      else {
        if (!created) {
          await api(base, { method: 'POST', body: JSON.stringify({ name, source_table: source, columns: effective.selected, key_columns: effective.keys, watermark_column: effective.watermark || null, lookback: Number(effective.lookback), deleted_column: effective.deleted || null, model_revision: saved.revision, ...settings }) });
          setCreated(true);
        }
        if (loadNow) await api(base + '/' + name + '/load', { method: 'POST', body: JSON.stringify({ mode }) });
      }
      done();
    } catch (cause) { setError(errorText(cause)); requestAnimationFrame(() => errorSummary.current?.focus()); }
    finally { setSaving(false); }
  }

  return <Modal title={table ? t('{0} · 刷新配置', table.name) : t('创建本地表')} description={table ? t('调整更新方式与运行计划，下次任务使用新配置。') : t('选择来源、定义更新方式，并设置副本刷新计划。')} size="medium" close={close}>
    <form className="panel-layout local-table-form" onSubmit={event => void submit(event)}>
      <div className="panel-body">
        {error && <p ref={errorSummary} tabIndex={-1} className="notice error" role="alert">{error}{created && t(' 表已创建，可重试加载或关闭后在列表中操作。')}</p>}
        <fieldset disabled={saving || created} className="sync-form-sections">
          {!table ? <section className="sync-form-section">
            <div className="sync-section-title"><Database size={17} aria-hidden="true" /><h3>{t('来源与字段')}</h3><span>01</span></div>
            <label>{t('本地表名称')}<input required maxLength={48} pattern="[A-Za-z0-9][A-Za-z0-9_\-]*" value={name} placeholder={t('例如 accounts_local')} onChange={e => setName(e.target.value)} data-initial-focus /></label>
            <div className="sync-source-picker"><span className="field-label">{t('外部源表')}</span><button type="button" onClick={() => setBrowse(true)}>
              <Database size={19} aria-hidden="true" /><span><strong>{source || t('选择外部源表')}</strong><small>{source ? t('{0} 个可用字段 · 点击更换来源', columns.length) : t('浏览已配置的数据源、表与字段')}</small></span><ArrowRight size={16} aria-hidden="true" />
            </button></div>
            {columns.length > 0 && <fieldset className="local-column-picker"><legend>{t('加载字段与主键')}</legend><div className="sync-columns-heading"><span>{t('加载字段 · 已选 {0}', selected.length)}</span><span><KeyRound size={12} />{t('主键')}</span></div>{columns.map(column => <div className="sync-column-row" key={column.name}>
              <label><input type="checkbox" checked={selected.includes(column.name)} onChange={e => {
                const nextSelected = e.target.checked ? [...selected, column.name] : selected.filter(name => name !== column.name);
                applySelection({ selected: nextSelected });
              }} /><code>{column.name}</code><small>{column.data_type}</small></label>
              <input type="checkbox" aria-label={t('{0} 作为主键', column.name)} disabled={!selected.includes(column.name)} checked={keys.includes(column.name)} onChange={e => {
                const nextKeys = e.target.checked ? [...keys, column.name] : keys.filter(name => name !== column.name);
                applySelection({ keys: nextKeys });
              }} />
            </div>)}</fieldset>}
          </section> : <div className="sync-config-source"><Database size={18} aria-hidden="true" /><div><span>{t('当前来源')}</span><code>{table.source_table}</code></div><span>{table.columns.length}{t(' 个字段')}</span></div>}
          <section className="sync-form-section">
            <div className="sync-section-title"><ListFilter size={17} aria-hidden="true" /><h3>{t('更新方式')}</h3><span>{table ? '01' : '02'}</span></div>
            <div className="sync-mode-options" role="group" aria-label={t('刷新方式')}>
              <label data-selected={mode === 'full' || undefined}><span><RefreshCw size={17} /><input type="radio" name="sync-mode" value="full" checked={mode === 'full'} onChange={() => setMode('full')} /></span><strong>{t('全量替换')}</strong><small>{t('读取完整源表，替换现有副本')}</small></label>
              {canIncrement && <label data-selected={mode === 'incremental' || undefined}><span><ArrowRight size={17} /><input type="radio" name="sync-mode" value="incremental" checked={mode === 'incremental'} onChange={() => setMode('incremental')} /></span><strong>{t('增量更新')}</strong><small>{t('按水位读取变化，按主键覆盖')}</small></label>}
            </div>
            {!table && <label>{t('增量字段{0}', mode === 'incremental' ? t('（必选）') : t('（可选）'))}<select value={watermark} onChange={e => applySelection({ watermark: e.target.value })}><option value="">{t('选择增量字段')}</option>{selected.map(name => <option key={name}>{name}</option>)}</select></label>}
            {!table && watermark && keys.length > 0 && <div className="sync-timing-fields">
              <label>{t('重读窗口（增量字段单位）')}<input type="number" min={0} max={Number.MAX_SAFE_INTEGER} step={1} required value={lookback} onChange={e => setLookback(e.target.value)} /></label>
              <label>{t('软删除字段')}<select value={deleted} onChange={e => setDeleted(e.target.value)}><option value="">{t('未设置')}</option>{selected.filter(name => name !== watermark && !keys.includes(name)).map(name => <option key={name}>{name}</option>)}</select></label>
            </div>}
            {table?.watermark_column && <p className="sync-config-keys"><KeyRound size={14} /><span>{t('主键 ')}<code>{table.key_columns.join(' + ')}</code></span><span>{t('增量字段 ')}<code>{table.watermark_column}</code></span></p>}
            <p className="field-help">{mode === 'incremental' ? t('软删除字段为 true 或非零整数时删除对应主键。物理删除和窗口外变更由全量对账捕获。') : t('完整反映源表的新增、更新与删除。加载成功后再替换，失败时保留已有副本。')}</p>
          </section>
          <section className="sync-form-section">
            <div className="sync-section-title"><Clock3 size={17} aria-hidden="true" /><h3>{t('运行计划')}</h3><span>{table ? '02' : '03'}</span></div>
            <label className="sync-toggle-row"><span><strong>{t('启用定时刷新')}</strong><small>{t('按固定间隔，自动保持副本更新')}</small></span><input type="checkbox" checked={periodic} onChange={e => setPeriodic(e.target.checked)} /></label>
            <div className="sync-timing-fields">{periodic && <label>{t('刷新间隔')}<span className="sync-input-unit"><input aria-label={t('间隔（秒）')} type="number" min={30} max={2592000} step={1} required value={interval} onChange={e => setInterval(e.target.value)} /><span>{t('秒')}</span></span></label>}
              <label>{t('加载超时')}<span className="sync-input-unit"><input aria-label={t('单次加载超时（秒）')} type="number" min={1} max={43200} step={1} required value={timeout} onChange={e => setTimeoutValue(e.target.value)} /><span>{t('秒')}</span></span></label>
              <label>{t('全量对账间隔')}<span className="sync-input-unit"><input aria-label={t('全量对账间隔（秒）')} type="number" min={30} max={2592000} step={1} placeholder={t('手动触发')} value={reconcile} onChange={e => setReconcile(e.target.value)} /><span>{t('秒')}</span></span></label></div>
            <p className="field-help">{periodic ? t('每次任务结束后开始计时，失败按相同间隔重试；同一张表不会重叠运行。最小间隔为 30 秒。') : t('关闭定时刷新后，可随时手动同步；已运行的任务需要单独取消。')}</p>
            {!table && <label className="sync-toggle-row"><span><strong>{t('创建后立即加载')}</strong><small>{t('在后台准备第一份本地副本')}</small></span><input type="checkbox" checked={loadNow} onChange={e => setLoadNow(e.target.checked)} /></label>}
          </section>
          {table && <p className="sync-footnote"><Settings2 size={14} />{t('来源与字段创建后固定，需要更改时请创建新表。')}</p>}
        </fieldset>
      </div>
      <footer className="panel-footer"><button type="button" className="button" onClick={close}>{t('关闭')}</button><button type="submit" className="button primary" disabled={saving}>{saving ? t('提交中…') : created ? t('重试加载') : table ? t('保存配置') : t('创建本地表')}</button></footer>
    </form>
    {browse && <SourceBrowser id={saved.id} yaml={saved.yaml} model={modelOf(saved.yaml)} close={() => setBrowse(false)} choose={selection => {
      setSource(selection.table); setColumns(selection.columns); setSelected(selection.columns.map(c => c.name)); setKeys([]); setWatermark(''); setDeleted(''); setLookback('0');
    }} />}
  </Modal>;
}
