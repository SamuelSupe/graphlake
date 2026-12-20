import type { ReactNode } from 'react';
import { ArrowLeft, Database, Network, Terminal } from 'lucide-react';
import { AppLink, modelPath } from './AppLink';
import type { Workspace } from './Editor';
import { t } from './locale.ts';
import './modelWorkspace.css';

export function ModelWorkspaceHeader({ workspace, name, modelId, revision, archiveError, back, switcher, rename, status, navigation }: {
  workspace: string;
  name: string;
  modelId?: string;
  revision?: string | null;
  archiveError?: boolean;
  back: () => void;
  switcher?: ReactNode;
  rename?: ReactNode;
  status?: ReactNode;
  navigation?: { current: Workspace; catalogs: boolean; query: boolean; sourceCount?: number; goTo: (workspace: Workspace) => void };
}) {
  const showTabs = Boolean(modelId && navigation && (navigation.catalogs || navigation.query));
  return <header className="model-workspace-header">
    <div className="model-identity">
      <button className="icon-button model-back" type="button" aria-label={workspace + ' · ' + t('返回模型列表')} title={t('返回模型列表')} onClick={back}>
        <ArrowLeft size={17} aria-hidden="true" />
      </button>
      <div className="model-identity-name">
        <h1 title={name}>{name}</h1>
        {modelId && modelId !== name && <code title={modelId}>{modelId}</code>}
      </div>
      {rename}
      <div className="model-heading-status">
        {(archiveError || revision !== undefined) && <span className={'release-label ' + (archiveError ? 'unavailable' : revision ? 'published' : '')}>
          <i aria-hidden="true" />{archiveError ? t('版本存储异常') : revision ? t('已发布') : t('未发布')}
          {revision && !archiveError && <code title={revision}>{revision.slice(0, 10)}</code>}
        </span>}
        {status}
      </div>
    </div>
    {showTabs && navigation && <nav className="model-section-nav" aria-label={t('模型工作区')}>
      <AppLink className="model-section-link" href={modelPath(modelId!)} navigate={() => navigation.goTo('graph')} aria-current={navigation.current === 'graph' ? 'page' : undefined}>
        <Network size={15} aria-hidden="true" /><span>{t('图模型')}</span>
      </AppLink>
      {navigation.catalogs && <AppLink className="model-section-link" href={modelPath(modelId!, 'catalogs')} navigate={() => navigation.goTo('catalogs')} aria-current={navigation.current === 'catalogs' ? 'page' : undefined}>
        <Database size={15} aria-hidden="true" /><span>{t('数据源')}</span>
        {navigation.sourceCount !== undefined && <span className="tab-count">{navigation.sourceCount}</span>}
      </AppLink>}
      {navigation.query && <AppLink className="model-section-link" href={modelPath(modelId!, 'query')} navigate={() => navigation.goTo('query')} aria-current={navigation.current === 'query' ? 'page' : undefined}>
        <Terminal size={15} aria-hidden="true" /><span>{t('查询')}</span>
      </AppLink>}
    </nav>}
    {switcher}
  </header>;
}
