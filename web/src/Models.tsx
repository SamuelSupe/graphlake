import { diagnosticText, t } from './locale.ts';
import { lazy, Suspense, useEffect, useLayoutEffect, useRef, useState } from 'react';
import { Activity, ArrowRight, Box, CircleAlert, Database, GitFork, LayoutGrid, List, LoaderCircle, Network, Plus, RefreshCw, Search, Terminal, Upload } from 'lucide-react';
import type { ModelSummary } from './api';
import { AppLink, modelPath } from './AppLink';
import type { Workspace } from './Editor';
import { StatusLabel } from './ui';

const FirstModel = lazy(() => import('./FirstModel'));

const workspaces = {
  graph: { title: t('图模型'), description: '' },
  catalogs: { title: t('数据源'), description: t('选择模型，管理它的数据连接。') },
  query: { title: t('查询'), description: t('选择已发布的模型，开始探索数据。') },
};
const filters = [
  { key: 'all', label: t('全部') },
  { key: 'published', label: t('已发布') },
  { key: 'unpublished', label: t('未发布') },
  { key: 'attention', label: t('需处理') },
] as const;
export type Filter = typeof filters[number]['key'];

const structure = [
  { key: 'sources', label: t('数据源'), Icon: Database },
  { key: 'nodes', label: t('节点标签'), Icon: Box },
  { key: 'edges', label: t('边类型'), Icon: GitFork },
] as const;

function ModelGlyph() {
  return <svg className="model-glyph" viewBox="0 0 32 32" width="32" height="32" fill="none" aria-hidden="true">
    <path d="M6 18 15 6l11 8-6 12L6 18l20-4" stroke="currentColor" strokeWidth="1.55" />
    <g stroke="currentColor" strokeWidth="1.8" fill="var(--surface)">
      <circle cx="15" cy="6" r="3.3" />
      <circle cx="20" cy="26" r="3.3" />
    </g>
    <circle cx="6" cy="18" r="4.4" fill="currentColor" />
    <circle cx="26" cy="14" r="3.9" fill="var(--lake)" />
  </svg>;
}

export type DirectoryState = { search: string; filter: Filter; scroll: number; view?: 'cards' | 'table'; returnFocus?: string };

function matches(model: ModelSummary, filter: Filter) {
  if (filter === 'published') return !!model.active_revision && !model.archive_error;
  if (filter === 'unpublished') return !model.active_revision;
  if (filter === 'attention') return model.status === 'failed' || !!model.archive_error;
  return true;
}

export function Models({ models, error, refreshing, importError, workspace, navigate, canQuery, canRead, memory, health, create, connect, importModel, retry, administrator }: {
  health: () => void;
  memory: DirectoryState;
  administrator: boolean; models?: ModelSummary[]; error: string; refreshing: boolean; importError: string; workspace: Workspace;
  canQuery: (id: string) => boolean; canRead: (id: string) => boolean;
  navigate: (path: string) => void; create: () => void;
  connect: () => void;
  importModel: (file: File) => void; retry: () => void;
}) {
  const [view, setView] = useState(memory.view ?? 'table');
  const [search, updateSearch] = useState(memory.search);
  const setSearch = (value: string) => { memory.search = value; updateSearch(value); };
  const [filter, updateFilter] = useState<Filter>(memory.filter);
  const setFilter = (value: Filter) => { memory.filter = value; updateFilter(value); };
  const searchInput = useRef<HTMLInputElement>(null);
  const ignoreNextSlash = useRef(false);
  const refreshButton = useRef<HTMLButtonElement>(null);
  useLayoutEffect(() => {
    if (!models || !memory.returnFocus) return;
    document.getElementById(memory.returnFocus)?.focus({ preventScroll: true });
    delete memory.returnFocus;
  }, [memory, models]);
  useEffect(() => {
    function onKeyDown(event: KeyboardEvent) {
      if (event.key !== '/' || event.metaKey || event.ctrlKey || event.altKey) return;
      if (document.querySelector('dialog[open]')) return;
      const target = event.target as HTMLElement | null;
      if (target && (target.matches('input, textarea, select') || target.isContentEditable)) return;
      if (!searchInput.current) return;
      event.preventDefault();
      ignoreNextSlash.current = true;
      searchInput.current.focus();
      searchInput.current.select();
    }
    function onKeyUp(event: KeyboardEvent) {
      if (event.key === '/') ignoreNextSlash.current = false;
    }
    window.addEventListener('keydown', onKeyDown);
    window.addEventListener('keyup', onKeyUp);
    return () => {
      window.removeEventListener('keydown', onKeyDown);
      window.removeEventListener('keyup', onKeyUp);
    };
  }, []);

  function follow(path: string) {
    memory.returnFocus = document.activeElement?.id;
    navigate(path);
  }

  const needle = search.trim().toLowerCase();
  const available = models?.filter(model => workspace !== 'query' || matches(model, 'published'));
  const activeFilter = workspace === 'query' ? 'all' : filter;
  const filtered = available?.filter(model => matches(model, activeFilter)
    && (model.name.toLowerCase().includes(needle) || model.id.toLowerCase().includes(needle))) ?? [];
  const statusFilters = filters.map(item => ({ ...item, count: available?.filter(model => matches(model, item.key)).length }));
  const narrowed = !!needle || activeFilter !== 'all';
  const { title, description } = workspaces[workspace];

  function resetFilters() {
    setSearch('');
    setFilter('all');
    searchInput.current?.focus();
  }

  const metrics = [
    { label: t('模型总数'), Icon: Network, value: available?.length },
    ...structure.map(({ key, label, Icon }) => ({ label, Icon, value: available?.reduce((sum, model) => sum + model[key], 0) })),
  ];

  if (administrator && workspace === 'graph' && models?.length === 0 && !error) {
    return <Suspense fallback={<main className="workbench" role="status">{t('正在读取模型…')}</main>}>
      <FirstModel create={create} connect={connect} importModel={importModel} importError={importError}
        health={health} retry={retry} refreshing={refreshing} />
    </Suspense>;
  }

  if (!error && available?.length === 0 && (workspace === 'query' || workspace === 'catalogs' && administrator)) {
    const catalogs = workspace === 'catalogs';
    const Icon = catalogs ? Database : Terminal;
    const readable = models?.filter(model => canRead(model.id)) ?? [];
    const canOpenModel = administrator || readable.length > 0;
    const onlyModel = readable.length === 1 ? readable[0] : undefined;
    return <main className="workbench model-directory">
      <header className="first-heading"><h1>{title}</h1></header>
      <section className="directory-start">
        <span className="model-icon"><Icon size={24} aria-hidden="true" /></span>
        <h2>{catalogs ? t('连接第一个数据源') : t('暂无可查询的模型')}</h2>
        <p>{catalogs ? t('选择数据库或文件，连接将保存在新的模型草稿中。')
          : readable.some(model => model.archive_error) ? t('生效版本无法读取，可打开图模型检查版本状态。')
          : canOpenModel ? t('发布模型后，就能查看真实的节点和关系。') : t('获得已发布模型的查询权限后，可在这里运行查询。')}</p>
        <div className="actions">
          {canOpenModel && (catalogs ? <button className="button primary" onClick={connect}>{t('选择连接器')}</button>
            : <AppLink className="button primary" href={onlyModel ? modelPath(onlyModel.id) : '/'} navigate={follow}>
              {onlyModel ? t('打开 {0}', onlyModel.name) : t('前往图模型')}<ArrowRight size={15} aria-hidden="true" /></AppLink>)}
          <button className="text-button" disabled={refreshing} onClick={retry}><RefreshCw size={15} aria-hidden="true" />{t('刷新模型列表')}</button>
        </div>
      </section>
    </main>;
  }

  return <main className="workbench model-directory">
    <header className="directory-cover">
      <div className="directory-intro">
        <div className="directory-heading"><h1>{title}</h1>{description && <p>{description}</p>}</div>
        {workspace === 'graph' && administrator && <div className="workspace-context">
          <label className="button"><Upload size={16} aria-hidden="true" />{t('导入 YAML')}<input className="sr-only" type="file" accept=".yaml,.yml" onChange={event => {
            const file = event.target.files?.[0]; event.target.value = '';
            if (file) importModel(file);
          }} /></label>
          <button className="button primary" onClick={create}><Plus size={16} aria-hidden="true" />{t('新建模型')}</button>
        </div>}
      </div>
      <dl className="directory-metrics" aria-label={t('可见模型的结构汇总')}>
        {metrics.map(({ label, Icon, value }) => <div key={label}>
          <dt><Icon size={15} aria-hidden="true" />{label}</dt>
          <dd>{value === undefined ? '—' : value.toLocaleString()}</dd>
        </div>)}
      </dl>
    </header>
    <section className="model-library" aria-labelledby="library-heading">
      <div className="library-heading">
        <h2 id="library-heading" className={workspace === 'query' ? '' : 'sr-only'}>{t('模型目录')}</h2>
        {workspace !== 'query' && <div className="model-filters" role="group" aria-label={t('按模型状态筛选')}>
          {statusFilters.map(item => <button key={item.key} aria-pressed={activeFilter === item.key}
            onClick={() => setFilter(item.key)}>{item.label}
            {item.count !== undefined && <span>{item.count}</span>}
          </button>)}
        </div>}
        <div className="directory-search">
          <label className="search"><Search size={16} aria-hidden="true" /><input ref={searchInput} type="search"
            aria-label={t('搜索模型名称或标识')} placeholder={t('搜索模型名称或标识')} value={search}
            onBeforeInput={event => {
              if (ignoreNextSlash.current && event.data === '/') {
                event.preventDefault();
                ignoreNextSlash.current = false;
              }
            }}
            onChange={event => {
              if (ignoreNextSlash.current && event.target.value === '/' && !search) {
                ignoreNextSlash.current = false;
                return;
              }
              ignoreNextSlash.current = false;
              setSearch(event.target.value);
            }}
            onKeyDown={event => {
              ignoreNextSlash.current = false;
              if (event.key === 'Escape') {
                if (search) setSearch('');
                else event.currentTarget.blur();
              }
            }} />{!search && <kbd className="search-kbd" aria-hidden="true">/</kbd>}</label>
          {workspace !== 'query' && <select className="compact-model-filter" aria-label={t('按模型状态筛选')} value={activeFilter}
            onChange={event => setFilter(event.target.value as Filter)}>
            {statusFilters.map(({ key, label, count }) => <option key={key} value={key}>{label}{count !== undefined && ` (${count})`}</option>)}
          </select>}
          <button className="button refresh-models" ref={refreshButton} aria-disabled={refreshing} aria-label={refreshing ? t('正在刷新…') : t('刷新模型列表')}
            title={refreshing ? t('正在刷新…') : t('刷新模型列表')} onClick={() => { if (!refreshing) retry(); }}>
            {refreshing ? <LoaderCircle size={16} aria-hidden="true" /> : <RefreshCw size={16} aria-hidden="true" />}
          </button>
        </div>
        <div className="library-views" role="group" aria-label={t('目录视图')}>
          {([{ mode: 'table', label: t('列表视图'), Icon: List }, { mode: 'cards', label: t('卡片视图'), Icon: LayoutGrid }] as const)
            .map(({ mode, label, Icon }) => <button type="button" key={mode} aria-label={label} title={label} aria-pressed={mode === view}
              onClick={() => { memory.view = mode; setView(mode); }}><Icon size={15} aria-hidden="true" /></button>)}
        </div>
      </div>
      {importError && <p className="notice error listing-notice" role="alert">{importError}</p>}
      {error && models && <p className="notice error listing-notice" role="alert">{t('刷新失败，当前显示上次读取的目录。{0}', error)}</p>}
      {error && !models ? <div className="directory-empty panel-table" role="alert"><CircleAlert size={28} aria-hidden="true" />
        <h2>{t('暂时无法读取模型')}</h2><p>{error}</p><button className="button" disabled={refreshing} onClick={() => { refreshButton.current?.focus(); retry(); }}>{t('重新加载')}</button>
      </div> : !models ? <div className="directory-empty panel-table" role="status">{t('正在读取模型…')}</div>
        : !filtered.length ? <div className="directory-empty panel-table">
          {narrowed ? <Search size={28} aria-hidden="true" /> : <Network size={32} aria-hidden="true" />}
          <h2>{narrowed ? t('没有符合条件的模型') : workspace === 'query' ? t('暂无可查询的模型') : administrator && workspace === 'graph' ? t('创建第一个图模型') : t('暂无图模型')}</h2>
          <p>{narrowed ? t('试试其他名称或标识，或清除筛选查看全部模型。')
            : workspace === 'query' ? t('模型发布后会显示在这里。') : administrator ? t('连接数据源，定义节点和边，再发布模型开始查询。') : t('获得模型访问权限后，可在这里查看模型。')}</p>
          {narrowed ? <button className="button" onClick={resetFilters}>{t('清除筛选')}</button>
            : workspace === 'graph' && administrator && <button className="button primary" onClick={create}><Plus size={16} aria-hidden="true" />{t('新建模型')}</button>}
        </div>
        : <div className="panel-table directory" data-view={view}><table className="models-table" role="table" aria-label={title}>
          <thead role="rowgroup"><tr role="row"><th scope="col">{t('模型')}</th>
            {structure.map(({ key, label }) => <th key={key} scope="col">{label}</th>)}
            <th scope="col">{t('发布状态')}</th><th scope="col">{t('草稿校验')}</th><th scope="col"><span className="sr-only">{t('操作')}</span></th>
          </tr></thead>
          <tbody role="rowgroup">{filtered.map(model => <tr key={model.id} role="row" className="directory-row">
            <th scope="row" role="rowheader" className="directory-name"><AppLink id={'model-name-' + model.id} className="model-name" href={modelPath(model.id, workspace)} navigate={follow}>
              <ModelGlyph /><span>{model.name}<code className="model-id">{model.id}</code></span>
            </AppLink></th>
            {structure.map(({ key, label }) => <td key={key} role="cell" className={'directory-stat directory-' + key}>
              <small className="directory-field-label" aria-hidden="true">{label}</small>
              <strong>{model[key].toLocaleString()}</strong>
            </td>)}
            <td role="cell" className="directory-release">
              <small className="directory-field-label">{t('发布状态')}</small>
              <span className={'release-label ' + (model.archive_error ? 'unavailable' : model.active_revision ? 'published' : '')}>
                <i aria-hidden="true" />{model.archive_error ? t('版本异常') : model.active_revision ? t('已发布') : t('未发布')}
              </span>
              {model.archive_error && <small className="version-hint" title={diagnosticText(model.archive_error)}>{t('打开模型查看异常')}</small>}
            </td>
            <td role="cell" className="directory-status"><small className="directory-field-label">{t('草稿校验')}</small><StatusLabel status={model.status} /></td>
            <td role="cell" className="directory-actions"><div className="model-actions">
              {workspace === 'graph' && canQuery(model.id) && matches(model, 'published') && <AppLink id={'model-query-' + model.id} className="text-button" aria-label={t('查询 {0}', model.name)} href={modelPath(model.id, 'query')} navigate={follow}><Terminal size={15} aria-hidden="true" />{t('查询')}</AppLink>}
              <AppLink id={'model-open-' + model.id} className="text-button" aria-label={(workspace === 'query' ? t('查询 ') : t('打开 ')) + model.name} href={modelPath(model.id, workspace)} navigate={follow}>{workspace === 'query' ? t('查询') : t('打开')} <ArrowRight size={16} aria-hidden="true" /></AppLink>
            </div></td>
          </tr>)}</tbody>
        </table></div>}
      {available && <div className="directory-footer"><span role="status">{refreshing ? t('正在刷新…') : t('显示 {0} / {1} 个模型', filtered.length, available.length)}</span>
        <div className="actions">
          {narrowed && filtered.length > 0 && <button className="text-button" onClick={resetFilters}>{t('清除筛选')}</button>}
          {workspace === 'graph' && administrator && <button className="text-button" onClick={health}><Activity size={16} aria-hidden="true" />{t('运行健康')}</button>}
        </div>
      </div>}
    </section>
  </main>;
}
