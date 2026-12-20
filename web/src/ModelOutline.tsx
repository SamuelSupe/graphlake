import { useState } from 'react';
import { Box, ChevronDown, Database, GitCommitHorizontal, Plus, Search } from 'lucide-react';
import type { GraphSelection } from './GraphCanvas';
import { t } from './locale';
import { endpoint, strings, type Model, type Selection } from './model';

export function ModelOutline({ model, selected, connecting, select, add, localTables }: {
  model: Model;
  selected?: Selection;
  connecting: boolean;
  select: (selection: GraphSelection) => void;
  add?: (section: GraphSelection['section']) => void;
  localTables?: () => void;
}) {
  const [search, setSearch] = useState('');
  const filter = search.trim().toLowerCase();
  const groups = (['nodes', 'edges'] as const).map(section => ({
    section,
    labels: Object.entries(model[section]).filter(([name]) => name.toLowerCase().includes(filter)),
  }));
  return <aside className="model-outline" aria-label={t('模型结构')}>
    <div className="outline-list">
      <h2>{t('模型结构')}</h2>
      <label className="search"><Search size={15} aria-hidden="true" />
        <input type="search" aria-label={t('搜索节点或边')} placeholder={t('搜索节点或边')} value={search}
          onChange={event => setSearch(event.target.value)} />
      </label>
      {groups.map(({ section, labels }) => {
        if (filter && !labels.length) return null;
        const nodes = section === 'nodes';
        const Icon = nodes ? Box : GitCommitHorizontal;
        const title = nodes ? t('节点标签') : t('边类型');
        const addLabel = t('添加{0}', nodes ? t('节点') : t('边'));
        return <div key={section} className="outline-group">
          <details open>
            <summary><ChevronDown size={14} aria-hidden="true" />{title}<span>{labels.length}</span></summary>
            {!labels.length && <p className="muted small">{t('暂无{0}', title)}</p>}
            {labels.map(([name, item]) => {
              const detail = nodes ? strings(item.key).filter(Boolean).join(' · ')
                : [endpoint(item.from).node, endpoint(item.to).node].filter(Boolean).join(' → ');
              return <button key={name} type="button" className={'outline-item ' + section}
                aria-pressed={selected?.section === section && selected.name === name}
                disabled={connecting && !nodes} onClick={() => select({ section, name })}>
                <Icon size={16} aria-hidden="true" />
                <span><strong title={name}>{name}</strong>{detail && <code title={detail}>{detail}</code>}</span>
              </button>;
            })}
          </details>
          {add && <button type="button" className="icon-button" aria-label={addLabel} title={addLabel}
            disabled={!nodes && !Object.keys(model.nodes).length} onClick={() => { setSearch(''); add(section); }}><Plus size={15} aria-hidden="true" /></button>}
        </div>;
      })}
      {filter && !groups.some(group => group.labels.length) && <p className="muted small" role="status">{t('没有匹配的节点或边')}</p>}
    </div>
    {localTables && <button className="tool-button" onClick={localTables}><Database size={15} aria-hidden="true" />{t('本地表与同步')}</button>}
  </aside>;
}
