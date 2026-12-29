import { t } from './locale.ts';
import { useServiceOptions } from './runtimeLimits';
import { useEffect, useRef, useState, type FormEvent } from 'react';
import { api, ApiError, errorText } from './api';
import type { McpConfig, McpSnapshot } from './mcp';
import { useSettingsRead } from './useSettingsRead';

function editableSnapshot(snapshot: McpSnapshot): McpSnapshot {
  const { config } = snapshot;
  // Older configurations can keep capability flags set under the master switch.
  if (config.enabled) return snapshot;
  return { ...snapshot, config: { ...config, query: false, modeling: false, publish: false } };
}

export default function McpServiceSettings({ locked, visible, onDirty }: {
  locked: boolean; visible: boolean; onDirty: (value: boolean) => void;
}) {
  const limits = useServiceOptions()?.runtime_limits;
  const effectiveRows = limits && Math.min(limits.preview_rows, limits.service.mcp_max_rows);
  const [snapshot, setSnapshot] = useState<McpSnapshot>();
  const [config, setConfig] = useState<McpConfig>();
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState('');
  const [conflict, setConflict] = useState(false);
  const [message, setMessage] = useState('');
  const errorRef = useRef<HTMLDivElement>(null);
  const dirty = !!(snapshot && config && (Object.keys(config) as (keyof McpConfig)[]).some(key => config[key] !== snapshot.config[key]));

  const { loading, reload } = useSettingsRead<McpSnapshot>('/mcp/settings', !locked && (visible || !!snapshot), !snapshot, value => {
    const editable = editableSnapshot(value);
    setSnapshot(editable); setConfig(editable.config); setError(''); setConflict(false);
  }, setError);
  const blocked = locked || busy || loading;
  useEffect(() => { onDirty(dirty); }, [dirty, onDirty]);

  function change<K extends keyof McpConfig>(key: K, value: McpConfig[K]) {
    setConfig(current => current && { ...current, [key]: value, ...(key === 'modeling' && !value ? { publish: false } : {}) });
    setMessage('');
    if (!conflict) setError('');
  }
  async function save(event: FormEvent) {
    event.preventDefault();
    if (!snapshot || !config || blocked || !dirty || conflict) return;
    setBusy(true); setError(''); setMessage('');
    try {
      const next = await api<McpSnapshot>('/mcp/settings', {
        method: 'PUT', headers: { 'If-Match': '"' + snapshot.revision + '"' },
        body: JSON.stringify({ ...config, enabled: config.query || config.modeling }),
      });
      setSnapshot(next); setConfig(next.config); setMessage(t('MCP 配置已保存并立即生效。'));
    } catch (cause) {
      const changed = cause instanceof ApiError && cause.code === 'mcp_conflict';
      setConflict(changed);
      setError(changed ? '' : errorText(cause));
      requestAnimationFrame(() => errorRef.current?.focus());
    } finally { setBusy(false); }
  }
  function refresh() {
    if (blocked) return;
    setMessage('');
    void reload();
  }
  return <>
      {!snapshot || !config ? <section className="settings-card">
        {error ? <><p className="notice error" role="alert">{error}</p><button type="button" className="button" disabled={blocked} onClick={refresh}>{loading ? t('正在刷新…') : t('重试读取 MCP 配置')}</button></>
          : <p role="status">{t('正在读取 MCP 配置…')}</p>}
      </section> : <>
        <form className="settings-card mcp-form" method="post" action="/api/v1/mcp/settings" aria-labelledby="mcp-title" onSubmit={save} aria-busy={busy || loading}>
          <div><h2 id="mcp-title">{t('MCP 服务')}</h2><p className="settings-hint">{t('查询和建模可独立启停，保存后生效。各服务按用户的模型权限提供工具。')}</p></div>
          <fieldset className="settings-fields" disabled={blocked}>
            <legend>{t('查询 MCP')}</legend>
            <div className="mcp-capability">
              <input id="mcp-query" type="checkbox" name="query" checked={config.query} aria-describedby="mcp-query-help" onChange={event => change('query', event.target.checked)} />
              <div><label htmlFor="mcp-query">{t('启用查询服务')}</label><p id="mcp-query-help" className="settings-hint"><code>/mcp/query</code>{t(' · 只读查询已发布模型，支持 Cypher、SQL 和 Gremlin。')}</p></div>
            </div>
            <div className="settings-grid">
              <div className="mcp-field"><label htmlFor="mcp-max-rows">{t('最多返回行数（必填）')}</label><input id="mcp-max-rows" type="number" name="max_rows" min="1" max={limits?.service.mcp_max_rows} step="1" required aria-describedby="mcp-rows-help" value={Number.isNaN(config.max_rows) ? '' : config.max_rows} onChange={event => change('max_rows', event.target.valueAsNumber)} /><small id="mcp-rows-help" className="settings-hint">{limits && t('1–{0} 行，超出时标记截断', limits.service.mcp_max_rows)}</small></div>
              <div className="mcp-field"><label htmlFor="mcp-timeout">{t('查询超时（毫秒，必填）')}</label><input id="mcp-timeout" type="number" name="timeout_ms" min="1" max={limits?.service.max_timeout_ms} step="1" required aria-describedby="mcp-timeout-help" value={Number.isNaN(config.timeout_ms) ? '' : config.timeout_ms} onChange={event => change('timeout_ms', event.target.valueAsNumber)} /><small id="mcp-timeout-help" className="settings-hint">{limits && t('1–{0} 毫秒，服务上限 {1} 毫秒', limits.service.max_timeout_ms, snapshot.server_timeout_ms)}</small></div>
            </div>
            {effectiveRows !== undefined && config.max_rows > effectiveRows && <p className="settings-hint">{t('受预览上限限制，查询最多返回 {0} 行。', effectiveRows)}</p>}
            {config.timeout_ms > snapshot.server_timeout_ms && <p className="settings-hint">{t('受服务上限限制，实际超时为 {0} 毫秒。', snapshot.server_timeout_ms)}</p>}
          </fieldset>
          <fieldset className="settings-fields" disabled={blocked}>
            <legend>{t('建模 MCP')}</legend>
            <div className="mcp-capability">
              <input id="mcp-modeling" type="checkbox" name="modeling" checked={config.modeling} aria-describedby="mcp-modeling-help" onChange={event => change('modeling', event.target.checked)} />
              <div><label htmlFor="mcp-modeling">{t('启用建模服务')}</label><p id="mcp-modeling-help" className="settings-hint"><code>/mcp/modeling</code>{t(' · 读取、创建、校验和保存模型草稿。新建须预授权目标标识并复用已批准的数据源和物理表。')}</p></div>
            </div>
            <div className="mcp-capability">
              <input id="mcp-publish" type="checkbox" name="publish" checked={config.publish} disabled={!config.modeling} aria-describedby="mcp-publish-help" onChange={event => change('publish', event.target.checked)} />
              <div><label htmlFor="mcp-publish">{t('允许发布模型')}</label><p id="mcp-publish-help" className="settings-hint">{t('需先启用建模，并授予独立的发布角色。发布会切换后续查询使用的版本；关闭时可在图模型页面人工发布。')}</p></div>
            </div>
          </fieldset>
          {(conflict || error) && <div ref={errorRef} tabIndex={-1} className="notice error" role="alert">
            {conflict && <p>{t('配置已被其他页面更新。你的修改仍保留，请先重新加载最新配置再编辑。')}</p>}
            {error && <p>{error}</p>}
          </div>}
          {message && <p className="notice" role="status">{message}</p>}
          <div className="settings-actions">
            <button type="submit" className="button primary" disabled={blocked || !dirty || conflict}>{busy ? t('正在保存…') : t('保存 MCP 配置')}</button>
            <button type="button" className="button" aria-disabled={blocked} onClick={() => {
              if (blocked) return;
              if (!dirty || conflict) refresh();
              else { setConfig(snapshot.config); setMessage(''); setError(''); }
            }}>{loading ? t('正在刷新…') : conflict ? t('放弃修改并重新加载') : dirty ? t('撤销修改') : t('重新加载')}</button>
          </div>
        </form>
      </>}
  </>;
}
