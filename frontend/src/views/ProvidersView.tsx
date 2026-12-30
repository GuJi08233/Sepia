import { useEffect, useState } from 'react'
import { Filter, Pencil, Plus, Search, Trash2 } from 'lucide-react'
import { openAIEndpointPolicies, protocolOf, useWorkspace, useTranslation, type Provider } from '../workspace'
import { ApiError, api, providerInput, type ApiProvider } from '../api'
import { ProviderDialog, ProviderMark } from '../components/Provider'
import { ChannelGroupsDialog } from '../components/ChannelGroupsDialog'
import { DialogActions, Modal, SectionHeading, StatusDot, StatusText, Toggle } from '../components/UI'
import { Dropdown } from '../components/Dropdown'
import { useProviderEditor } from '../use-provider-editor'
import { enabledFirst } from '../management-list'

export function ProvidersView() {
  const { providers, notify, routes, channelGroups, run, session, plugins } = useWorkspace()
  const canEdit = Boolean(session?.can_edit)
  const t = useTranslation()

  const groupLabel = (id: string) =>
    id === 'official'
      ? t('officialChannels')
      : id === 'free'
        ? t('freeChannels')
        : id === 'team'
          ? t('teamChannels')
          : channelGroups.find((item) => item.id === id)?.name || t('noGroup')

  const protocolLabel = (provider: Provider) => {
    const protocol = protocolOf(provider)
    if (protocol === 'anthropic') return t('anthropicCompatible')
    if (protocol === 'gemini') return t('geminiCompatible')
    return `${t('openaiCompatible')} · ${t(openAIEndpointPolicies[protocol])}`
  }

  const [deleting, setDeleting] = useState<Provider | null>(null)
  const [removing, setRemoving] = useState(false)
  const [query, setQuery] = useState('')
  const [filter, setFilter] = useState('All')
  const [groupFilter, setGroupFilter] = useState('all')
  const [groupsOpen, setGroupsOpen] = useState(false)
  // A filter left on a group that was deleted would show an empty list
  // with no way to tell why; fall back to every group.
  useEffect(() => {
    if (groupFilter !== 'all' && !channelGroups.some((item) => item.id === groupFilter)) setGroupFilter('all')
  }, [channelGroups, groupFilter])

  const filtered = enabledFirst(
    providers.filter(
      (p) =>
        p.name.toLowerCase().includes(query.toLowerCase()) &&
        (filter === 'All' || (filter === 'Active' ? p.enabled : !p.enabled)) &&
        (groupFilter === 'all' || p.group === groupFilter),
    ),
    (provider) => provider.enabled,
  )

  const { editor, open, close, save } = useProviderEditor(canEdit, async ({ provider, keys, removedKeyIds, existing }, isCurrent) => {
    const input = providerInput(provider, keys, existing ? removedKeyIds : undefined)
    try {
      await run(() =>
        api(existing ? `/api/v1/providers/${provider.id}` : '/api/v1/providers', {
          method: existing ? 'PUT' : 'POST',
          body: JSON.stringify(input),
        }), ['providers', 'routes'], isCurrent,
      )
    } catch (cause) {
      if (!isCurrent()) throw cause
      // The gateway commits a new provider before its follow-up steps (the
      // monitor row and the runtime snapshot refresh) run, and answers 500
      // when one of those fails although the provider already exists. This
      // dialog would otherwise stay in its "new provider" state, so a retry
      // either posts the provider a second time or fails on the name it now
      // shares. Re-read the list: a provider of the submitted name means the
      // create went through and only the follow-up did not.
      const message = cause instanceof Error ? cause.message : String(cause)
      const created =
        !existing && cause instanceof ApiError && cause.status === 500
          ? await api<ApiProvider[]>('/api/v1/providers').then(
              (list) => list.find((item) => item.name === provider.name),
              () => undefined,
            )
          : undefined
      if (!created) throw cause
      await run(async () => undefined, ['providers', 'routes'], isCurrent)
      return message
    }
    return t(existing ? 'providerUpdated' : 'providerConnected', { name: provider.name })
  })
  const editing = editor?.provider

  const removeProvider = async () => {
    if (!deleting || removing) return
    setRemoving(true)
    try {
      await run(() =>
        api(`/api/v1/providers/${deleting.id}`, { method: 'DELETE' }), ['providers', 'routes', 'keys'],
      )
      notify(t('providerRemoved', { name: deleting.name }))
      setDeleting(null)
    } catch (cause) {
      notify(cause instanceof Error ? cause.message : String(cause))
    } finally {
      setRemoving(false)
    }
  }

  const enabledCount = providers.filter((p) => p.enabled).length
  const totalModels = providers.reduce((sum, p) => sum + p.models, 0)

  return (
    <>
      <SectionHeading
        eyebrow={t('providers')}
        title={t('providers')}
        description={t('providersSubtitle')}
        action={
          <button
            type="button"
            className="button primary"
            disabled={!canEdit}
            onClick={() => open()}
          >
            <Plus size={16} />
            {t('addProvider')}
          </button>
        }
      />

      <section className="management-panel glass-panel">
        <div className="toolbar-row provider-toolbar">
          <label className="search-field">
            <Search size={15} />
            <input
              type="search"
              aria-label={t('findProvider')}
              placeholder={t('findProvider')}
              value={query}
              onChange={(event) => setQuery(event.target.value)}
            />
          </label>
          <Dropdown
            className="filter-select"
            variant="compact"
            icon={<Filter size={14} />}
            label={t('allGroups')}
            value={groupFilter}
            options={[
              { value: 'all', label: t('allGroups') },
              ...channelGroups.map((item) => ({ value: item.id, label: groupLabel(item.id) })),
            ]}
            onChange={setGroupFilter}
            onCreate={() => setGroupsOpen(true)}
          />
          <div className="filter-tabs">
            {['All', 'Active', 'Paused'].map((item) => (
              <button
                type="button"
                key={item}
                aria-pressed={filter === item}
                className={filter === item ? 'active' : ''}
                onClick={() => setFilter(item)}
              >
                {item === 'All' ? t('all') : item === 'Active' ? t('active') : t('pausedFilter')}
              </button>
            ))}
          </div>
          <span className="toolbar-count tabular">
            {enabledCount > 0 && <StatusDot />}
            {t('providerSummary', { enabled: enabledCount, total: providers.length, models: totalModels })}
          </span>
        </div>

        {filtered.length ? (
            <table className="management-table providers-table">
              <thead>
                <tr>
                  <th className="provider-identity">{t('channelColumn')}</th>
                  <th className="provider-connection">{t('providerConnection')}</th>
                  <th>{t('modelsColumn')}</th>
                  <th>{t('keysColumn')}</th>
                  <th>{t('requestCount')}</th>
                  <th>{t('attempts')}</th>
                  <th className="provider-success">{t('successRate')}</th>
                  <th className="provider-latency">{t('avgLatency')}</th>
                  <th className="management-actions">{t('actions')}</th>
                </tr>
              </thead>
              <tbody>
                {filtered.map((provider) => (
                  <tr key={provider.id} className={provider.enabled ? '' : 'is-disabled'}>
                    <td className="provider-identity">
                      <div className="overview-channel">
                        <ProviderMark {...provider} />
                        <div>
                          <strong title={provider.name}>{provider.name}</strong>
                          <div className="management-meta">
                            <StatusText tone={provider.enabled ? 'positive' : 'neutral'}>
                              {provider.enabled ? t('enabled') : t('paused')}
                            </StatusText>
                            <span title={groupLabel(provider.group)}>{groupLabel(provider.group)}</span>
                          </div>
                        </div>
                      </div>
                    </td>
                    <td className="provider-connection">
                      {protocolLabel(provider)}
                      {provider.monitor?.enabled && (
                        <span className="management-meta">
                          <StatusText tone={provider.monitor.status === 'online' ? 'positive' : provider.monitor.status === 'offline' ? 'danger' : 'neutral'}>
                            {provider.monitor.status === 'online' ? t('providerHealthOnline') : provider.monitor.status === 'offline' ? t('providerHealthOffline') : t('providerHealthUnknown')}
                          </StatusText>
                          {provider.monitor.lastLatencyMs !== null && ` · ${provider.monitor.lastLatencyMs} ms`}
                        </span>
                      )}
                      {provider.pluginId && (
                        <span className="management-meta" title={provider.pluginId}>
                          {plugins.find((plugin) => plugin.id === provider.pluginId)?.name || provider.pluginId}
                        </span>
                      )}
                      <code className="provider-endpoint" title={provider.endpoint}>
                        {provider.endpoint || '—'}
                      </code>
                    </td>
                    <td data-label={t('modelsColumn')}>{provider.models}</td>
                    <td data-label={t('keysColumn')}>{provider.keyCount ?? 0}</td>
                    <td data-label={t('requestCount')}>{provider.requests}</td>
                    <td data-label={t('attempts')}>{provider.attempts}</td>
                    <td data-label={t('successRate')}>{provider.success}</td>
                    <td data-label={t('avgLatency')}>
                      {provider.latency ? `${provider.latency} ms` : '—'}
                    </td>
                    <td className="management-actions">
                      <div className="row-actions">
                        <button
                          type="button"
                          className="icon-button"
                          disabled={!canEdit}
                          aria-label={t('editNamed', { name: provider.name })}
                          title={t('editNamed', { name: provider.name })}
                          onClick={() => open(provider)}
                        >
                          <Pencil size={15} />
                        </button>
                        <Toggle
                          checked={provider.enabled}
                          label={t('toggleNamed', { name: provider.name })}
                          disabled={!canEdit}
                          onChange={() =>
                            run(() =>
                              api(`/api/v1/providers/${provider.id}/enabled`, {
                                method: 'POST',
                                body: JSON.stringify({ enabled: !provider.enabled }),
                              }), ['providers', 'routes'],
                            ).catch((cause) =>
                              notify(cause instanceof Error ? cause.message : String(cause)),
                            )
                          }
                        />
                        <button
                          type="button"
                          className="icon-button danger-icon"
                          aria-label={t('removeNamed', { name: provider.name })}
                          title={t('removeProvider')}
                          disabled={!canEdit}
                          onClick={() => setDeleting(provider)}
                        >
                          <Trash2 size={15} />
                        </button>
                      </div>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
        ) : providers.length === 0 ? (
          <div className="empty-state">
            <strong>{t('noProvidersConfigured')}</strong>
            <p>{t('noProvidersConfiguredHint')}</p>
          </div>
        ) : (
          <div className="empty-state">
            {t('noProviderMatch')}
            <button
              type="button"
              className="button text-button"
              onClick={() => {
                setQuery('')
                setFilter('All')
                setGroupFilter('all')
              }}
            >
              {t('clearFilters')}
            </button>
          </div>
        )}
      </section>

      <ProviderDialog
        key={editor?.id}
        open={canEdit && !!editor}
        saving={!!editor?.saving}
        onClose={close}
        provider={editing}
        onSave={save}
        onTest={async (provider, keyId, secret, signal) =>
          (
            await api<{ models: string[] }>(`/api/v1/providers/${provider.id}/test`, {
              method: 'POST',
              signal,
              body: JSON.stringify({
                protocol: provider.type,
                endpoint: provider.endpoint,
                secret,
                key_id: secret ? undefined : keyId,
                // Honor the dialog's current pool selection (null = direct).
                proxy_pool_id: provider.proxyPoolId ?? null,
                // Omitted only when the caller provided no draft; an explicit
                // empty array clears stored headers for this test.
                ...(provider.headers !== undefined ? { headers: provider.headers } : {}),
              }),
            })
          ).models
        }
        onDelete={
          editing && canEdit
            ? () => {
                if (close()) setDeleting(editing)
              }
            : undefined
        }
      />

      <Modal
        open={canEdit && !!deleting}
        onClose={() => { if (!removing) setDeleting(null) }}
        title={t('removeNamed', { name: deleting?.name || '' })}
        description={t('removeProviderWarning')}
      >
        <div className="delete-warning">
          <Trash2 size={17} />
          {
            routes.filter(
              (r) =>
                r.candidates?.some((candidate) => candidate.provider === deleting?.name),
            ).length
          }{' '}
          {t('routesReference')}
        </div>
        <form
          onSubmit={(e) => {
            e.preventDefault()
            void removeProvider()
          }}
        >
          <DialogActions
            onClose={() => { if (!removing) setDeleting(null) }}
            label={removing ? t('loading') : t('confirmRemoveProvider')}
            disabled={removing}
            danger
          />
        </form>
      </Modal>

      {groupsOpen && <ChannelGroupsDialog onClose={() => setGroupsOpen(false)} />}
    </>
  )
}
