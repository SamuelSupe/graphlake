import { t } from './locale.ts';
import { useId, useState } from 'react';
import { Plus, X } from 'lucide-react';
import { NativePreview } from './NativePreview';
import { configText } from './connectors';
import { ListField, type Edit } from './Inspector';
import { record, sourceLabel, strings, text } from './model';
import { nativeColumnTypes, parseTimeBound, updateTimeRange } from './nativeTables';
import { NameDialog } from './ui';

export function TextTables({ type, item, path, edit, form, objectKeys = false, modelId, readOnly = false, canPreview = true }: {
  type: string; item: Record<string, unknown>; path: string[]; edit: Edit; form?: string; objectKeys?: boolean; modelId?: string; readOnly?: boolean; canPreview?: boolean;
}) {
  const [adding, setAdding] = useState(false);
  const [draftRanges, setDraftRanges] = useState<Record<string, { synced: string; values: [string, string] }>>({});
  const id = useId();
  const tables = record(item.tables);
  const native = type === 'guance' || type === 'scopedb';
  const mutate: Edit = readOnly ? () => {} : edit;
  return <>
    <p className="muted small" id={id + '-help'}>{native ? t('声明查询返回的列及 Arrow 类型，再将表映射到节点或边。') : type === 'parquet' ? t('从 Parquet 元数据读取列名和类型。') : type === 'csv'
      ? t('UTF-8、逗号分隔，首行为表头。按文件中的顺序声明所有列及类型。')
      : t('UTF-8，每条记录为一个 JSON 对象。声明需要读取的顶层列及类型。')}</p>
    <div className="field-title">{t('表映射')}<button type="button" className="icon-button" disabled={readOnly}
      aria-label={t('添加 {0} 表', sourceLabel(type))} onClick={() => setAdding(true)}><Plus size={17} /></button></div>
    {Object.entries(tables).map(([name, value], tableIndex) => {
      const table = record(value);
      const entry = [...path, 'tables', name];
      const columns = Array.isArray(table.columns) ? table.columns.map(record) : [];
      const yamlRange: [string, string] = Array.isArray(table.time_range)
        ? [configText(table.time_range[0]), configText(table.time_range[1])]
        : ['', ''];
      const yamlKey = yamlRange[0] + ',' + yamlRange[1];
      const draft = Object.hasOwn(draftRanges, name) ? draftRanges[name] : undefined;
      const rangeValues: [string, string] = draft && draft.synced === yamlKey ? draft.values : yamlRange;
      return <div className="source-table form-fields" key={name}>
        <fieldset className="inspector-fields form-fields" disabled={readOnly}>
          <div className="field-title"><code>{name}</code><button type="button" className="icon-button"
            aria-label={t('移除表 {0}', name)} onClick={() => {
              setDraftRanges(old => {
                if (!Object.hasOwn(old, name)) return old;
                const next = { ...old };
                delete next[name];
                return next;
              });
              mutate(doc => doc.deleteIn(entry));
            }}><X size={16} /></button></div>
          {native ? <>
            <label>{type === 'guance' ? 'DQL' : 'ScopeQL'}<textarea className="mono" form={form} required={!!form} rows={3} value={text(table.query)}
              onChange={e => mutate(doc => doc.setIn([...entry, 'query'], e.target.value))} /></label>
            {type === 'guance' && [t('开始时间（Unix 毫秒）'), t('结束时间（Unix 毫秒）')].map((label, i) => <label key={i}>{label}<input form={form} required={!!form} pattern="[0-9]+" inputMode="numeric"
              value={rangeValues[i]} onChange={e => {
                if (readOnly) return;
                const next: [string, string] = i === 0 ? [e.target.value, rangeValues[1]] : [rangeValues[0], e.target.value];
                const committed = parseTimeBound(next[0]) !== undefined && parseTimeBound(next[1]) !== undefined;
                mutate(doc => { updateTimeRange(doc, entry, next); });
                setDraftRanges(old => {
                  if (committed) {
                    if (!Object.hasOwn(old, name)) return old;
                    const updated = { ...old };
                    delete updated[name];
                    return updated;
                  }
                  return { ...old, [name]: { synced: ',', values: next } };
                });
              }} /></label>)}
          </> : <ListField form={form} label={objectKeys ? t('对象路径') : t('文件路径')} placeholder={objectKeys ? t('例如 exports/accounts.parquet') : t('文件路径或 URL')} items={strings(table.files)} change={files => mutate(doc => doc.setIn([...entry, 'files'], files))} />}
          {type !== 'parquet' && columns.map((column, index) => {
            const columnPath = [...entry, 'columns', index];
            const columnId = `${id}-${tableIndex}-${index}`;
            return <div className="source-table form-fields" key={index}>
              <div className="field-title">{t('列 {0}', index + 1)}<button type="button" className="icon-button"
                aria-label={t('移除 {0} 列 {1}', name, index + 1)} onClick={() => mutate(doc => doc.deleteIn(columnPath))}><X size={16} /></button></div>
              <label htmlFor={columnId + '-name'}>{t('列名')}<input form={form} required={!!form} id={columnId + '-name'} className="mono"
                spellCheck={false} autoCapitalize="none" autoCorrect="off" value={text(column.name)}
                aria-describedby={id + '-help'} onChange={event => mutate(doc => doc.setIn([...columnPath, 'name'], event.target.value))} /></label>
              <label htmlFor={columnId + '-type'}>{t('Arrow 类型')}<input form={form} required={!!form} id={columnId + '-type'} className="mono"
                list={id + '-types'} value={text(column.data_type)} spellCheck={false} autoCapitalize="none" autoCorrect="off"
                onChange={event => mutate(doc => doc.setIn([...columnPath, 'data_type'], event.target.value))} /></label>
              <label className="check-label" htmlFor={columnId + '-null'}><input id={columnId + '-null'} type="checkbox"
                checked={column.nullable !== false} onChange={event => mutate(doc => doc.setIn([...columnPath, 'nullable'], event.target.checked))} />{t('允许空值')}</label>
            </div>;
          })}
          {type !== 'parquet' && <button type="button" className="button" onClick={() => mutate(doc => doc.setIn([...entry, 'columns', columns.length],
            { name: '', data_type: 'Utf8', nullable: true }))}><Plus size={16} />{t('添加列')}</button>}
        </fieldset>
        {native && modelId && canPreview && <NativePreview model={modelId} source={item} table={name} />}
      </div>;
    })}
    <datalist id={id + '-types'}>{nativeColumnTypes(type).map(kind => <option key={kind} value={kind} />)}</datalist>
    {adding && !readOnly && <NameDialog title={t('添加 {0} 表', sourceLabel(type))} label={t('表名')} action={t('添加')}
      close={() => setAdding(false)} submit={name => {
        if (native && (!/^[a-zA-Z0-9_$-]+$/.test(name) || type === 'guance' && ['services', 'monitors', 'measurements'].includes(name))) throw new Error(t('无效或保留的关系表名'));
        if (Object.hasOwn(tables, name)) throw new Error(t('表映射已存在'));
        mutate(doc => doc.setIn([...path, 'tables', name], { ...(native ? { query: '' } : { files: [''] }), ...(type === 'parquet' ? {} : { columns: [{ name: 'id', data_type: 'Int64', nullable: false }] }) }));
      }} />}
  </>;
}
