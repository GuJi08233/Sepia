import { useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react'
import {
  Activity,
  ArrowDown,
  ArrowUp,
  Check,
  ChevronDown,
  ChevronRight,
  Copy,
  GripVertical,
  Layers,
  Pencil,
  Play,
  Plus,
  RefreshCw,
  Search,
  Sparkles,
  Trash2,
  X,
} from 'lucide-react'
import {
  useWorkspace,
  useTranslation,
  type Provider,
  type RouteCandidate,
  type RouteRule,
} from '../workspace'
import { api, routeInput } from '../api'
import { copyText } from '../clipboard'
import { DialogActions, Field, InfoTip, Modal, Toggle, SectionHeading, StatusText } from '../components/UI'
import { Dropdown } from '../components/Dropdown'
import { RouteChain } from '../components/RouteChain'
import { latestSuccessfulRouteRequest, routeDisplayCandidates } from '../route-display'
import { AiRouteDialog } from '../components/AiRouteDialog'
import ModelGroupsDialog from '../components/ModelGroupsDialog'
import { RewriteEditor } from '../components/RewriteEditor'
import { rewriteOf, validateRewrite, type RewriteConfig } from '../rewrite'
import {
  ROUTE_STRATEGY_IDS,
  normalizeRouteStrategy,
  strategyDescriptionKey,
  strategyLabelKey,
  strategyUsesWeights,
  clampWeight,
  attemptBudgetValue,
  parseAttemptBudget,
  type RouteStrategyId,
} from '../route-strategy'
import { resolveThemeMode, systemPrefersLight } from '../theme'
import { RouteCards } from '../components/RouteCards'
import { enabledFirst } from '../management-list'
import { type RouteUpdateQueue, type RouteEdit } from '../route-persist'

type ProbeResult = {
  ok: boolean
  latency_ms: number
  endpoint: string | null
  error: string | null
  reply: string | null
}
type RouteTestResponse = {
  route: string
  candidates: {
    provider_id: number
    provider: string | null
    model: string
    enabled: boolean
    result: ProbeResult
  }[]
}

let candidateSequence = 0
const slugify = (value: string, fallback = 'route') =>
  value
    .trim()
    .toLowerCase()
    .replace(/[^a-z0-9.]+/g, '-')
    .replace(/^[.-]|[.-]$/g, '') || fallback
const modelsForProvider = (provider?: Provider) => provider?.modelsList || []
const makeCandidate = (provider: Provider, model: string): RouteCandidate => ({
  id: `candidate-${++candidateSequence}`,
  providerId: provider.id,
  provider: provider.name,
  model,
  enabled: true,
  weight: 1,
})
const routeCandidates = routeDisplayCandidates

function useRouteMeta() {
  const t = useTranslation()
  const strategyName = (value: string) => t(strategyLabelKey(value))
  return { t, strategyName }
}

function RouteForm({ route, queue, onClose }: {
  route: RouteRule | null
  queue: RouteUpdateQueue
  onClose: () => void
}) {
  const { providers, run, notify } = useWorkspace()
  const { t } = useRouteMeta()
  const enabledProviders = providers.filter((provider) => provider.enabled)
  const providerFor = (id: number) => enabledProviders.find((item) => item.id === id)

  const [name, setName] = useState(route?.name || '')
  const [slug, setSlug] = useState(route?.slug || (route ? slugify(route.name) : 'new-route'))
  const [candidates, setCandidates] = useState<RouteCandidate[]>(() =>
    route
      ? routeCandidates(route)
          .filter((candidate) => candidate.enabled)
          .map((candidate) => ({ ...candidate }))
      : [],
  )
  const [expandedProvider, setExpandedProvider] = useState(enabledProviders[0]?.name || '')
  const [modelQuery, setModelQuery] = useState('')
  const [patterns, setPatterns] = useState<string[]>(route?.patterns ?? [])
  const [patternDraft, setPatternDraft] = useState('')
  const [modelListing, setModelListing] = useState(route ? (route.listMembers === false ? 'group' : 'members') : 'group')
  const [strategy, setStrategy] = useState<RouteStrategyId>(normalizeRouteStrategy(route?.strategy))
  const [active, setActive] = useState(route?.active ?? true)
  const [maxAttempts, setMaxAttempts] = useState(attemptBudgetValue(route?.maxAttempts))
  const [modelGroupsOpen, setModelGroupsOpen] = useState(false)
  const [rewrite, setRewrite] = useState<RewriteConfig>(() => rewriteOf(route))

  const updateCandidate = (id: string, patch: Partial<RouteCandidate>) =>
    setCandidates((current) =>
      current.map((candidate) => (candidate.id === id ? { ...candidate, ...patch } : candidate)),
    )

  const changeCandidateProvider = (candidate: RouteCandidate, providerId: number) => {
    const provider = providerFor(providerId)
    if (!provider) return
    updateCandidate(candidate.id, {
      providerId: provider.id,
      provider: provider.name,
      model: candidate.providerId === provider.id ? candidate.model : modelsForProvider(provider)[0] || '',
    })
  }

  const toggleCandidate = (provider: Provider, model: string) =>
    setCandidates((current) => {
      const existing = current.find(
        (candidate) => candidate.providerId === provider.id && candidate.model === model,
      )
      if (existing) return current.filter((candidate) => candidate.id !== existing.id)
      return [...current, makeCandidate(provider, model)]
    })

  const dragCandidate = (event: React.DragEvent, index: number) => {
    event.dataTransfer.effectAllowed = 'move'
    event.dataTransfer.setData('text/plain', String(index))
  }

  const dropCandidate = (event: React.DragEvent, index: number) => {
    event.preventDefault()
    const source = Number(event.dataTransfer.getData('text/plain'))
    if (!Number.isInteger(source) || source === index) return
    setCandidates((current) => {
      const next = [...current]
      const [candidate] = next.splice(source, 1)
      next.splice(index, 0, candidate)
      return next
    })
  }

  const moveCandidate = (index: number, direction: -1 | 1) =>
    setCandidates((current) => {
      const target = index + direction
      if (target < 0 || target >= current.length) return current
      const next = [...current]
      const [candidate] = next.splice(index, 1)
      next.splice(target, 0, candidate)
      return next
    })

  const addPattern = () => {
    const pattern = patternDraft.trim()
    if (!pattern) {
      notify(t('patternRequired'))
      return
    }
    if (patterns.includes(pattern)) {
      notify(t('patternExists'))
      return
    }
    setPatterns((current) => [...current, pattern])
    setPatternDraft('')
  }

  const save = async (event: React.FormEvent) => {
    event.preventDefault()
    const enabled = candidates.filter((candidate) => candidate.enabled && candidate.model)
    if (!enabled.length) {
      notify(t('routeNeedsModel'))
      return
    }
    const rewriteIssues = validateRewrite(rewrite)
    if (rewriteIssues.length) {
      notify(t(rewriteIssues[0].key, rewriteIssues[0].values))
      return
    }
    const saved: RouteRule = {
      id: route?.id || Date.now(),
      name: name.trim(),
      slug: slug.trim() || slugify(name),
      description: route?.description || '',
      strategy,
      active,
      requests: route?.requests || '0',
      candidates: enabled.map((candidate) => ({
        ...candidate,
        weight: clampWeight(candidate.weight || 1),
      })),
      patterns,
      listMembers: modelListing === 'members',
      isDefault: route?.isDefault || false,
      maxAttempts: parseAttemptBudget(maxAttempts),
      ...rewrite,
    }
    if (route) {
      const form = event.currentTarget
      queue.enqueue(route, saved, (earlierWriteFailed) => {
        // An earlier dialog's save must not close a newly opened editor.
        if (!form.isConnected) return
        // The workspace shows one toast. Keep the earlier failure visible.
        if (!earlierWriteFailed) notify(t('routeUpdated'))
        onClose()
      })
      return
    }
    try {
      await run(() =>
        api('/api/v1/routes', {
          method: 'POST',
          body: JSON.stringify(routeInput(saved, providers)),
        }), ['routes'],
      )
      notify(t('routeCreated'))
      onClose()
    } catch (cause) {
      notify(cause instanceof Error ? cause.message : String(cause))
    }
  }

  return (
    <>
    <form className="route-editor" onSubmit={save}>
      <section className="route-editor-section">
        <div className="route-editor-section-title">
          <h3>{t('routeGroup')}</h3>
        </div>
        <div className="route-group-grid">
          <div className="route-group-identity">
            <Field
              label={t('routeName')}
              value={name}
              onChange={(value) => {
                setName(value)
                if (!route) setSlug(slugify(value, 'new-route'))
              }}
              required
              placeholder={t('routeNamePlaceholder')}
            />
            <Field
              label={t('routeId')}
              value={slug}
              onChange={setSlug}
              required
              placeholder="auto-route"
              hint={t('agentModelId')}
            />
          </div>
          <div className="route-group-options">
            <div className="route-group-field">
              <span>{t('routingStrategy')}<InfoTip text={`${t(strategyDescriptionKey(strategy))} ${t('strategyFailoverNote')}`} /></span>
              <Dropdown
                variant="compact"
                label={t('routingStrategy')}
                value={strategy}
                options={ROUTE_STRATEGY_IDS.map((id) => ({
                  value: id,
                  label: t(strategyLabelKey(id)),
                  title: t(strategyDescriptionKey(id)),
                }))}
                onChange={(value) => setStrategy(normalizeRouteStrategy(value))}
              />
            </div>
            <div className="route-group-field">
              <span>{t('modelList')}<InfoTip text={t('modelListHint')} /></span>
              <Dropdown
                variant="compact"
                label={t('modelList')}
                value={modelListing}
                options={[
                  { value: 'members', label: t('listMemberModels') },
                  { value: 'group', label: t('listGroupOnly') },
                ]}
                onChange={setModelListing}
              />
            </div>
          </div>
        </div>
        <div className="route-group-field route-group-budget">
          <span>{t('routeMaxAttempts')}<InfoTip text={t('routeMaxAttemptsHint')} /></span>
          <Dropdown
            variant="compact"
            label={t('routeMaxAttempts')}
            value={maxAttempts}
            options={[
              { value: 'inherit', label: t('routeMaxAttemptsInherit') },
              { value: '0', label: t('unlimitedAttempts') },
              ...Array.from({ length: 64 }, (_, index) => ({ value: String(index + 1), label: String(index + 1) })),
            ]}
            onChange={setMaxAttempts}
          />
        </div>

        <div className="route-group-patterns">
          <div className="route-group-label-row">
            <span className="route-group-label">{t('matchPatterns')}<InfoTip text={t('patternHint')} /></span>
            <div className="route-pattern-actions">
              <button type="button" className="button secondary compact" onClick={() => setModelGroupsOpen(true)}>
                <Layers size={13} />
                {t('modelGroupManage')}
              </button>
              <button type="button" className="button secondary compact" onClick={addPattern}>
                <Plus size={13} />
                {t('addPattern')}
              </button>
            </div>
          </div>
          <div className="pattern-input-row">
            <input
              className="field"
              value={patternDraft}
              onChange={(event) => setPatternDraft(event.target.value)}
              onKeyDown={(event) => {
                if (event.key === 'Enter') {
                  event.preventDefault()
                  addPattern()
                }
              }}
              placeholder={t('patternPlaceholder')}
              aria-label={t('patternPlaceholder')}
            />
          </div>
          {!!patterns.length && (
            <div className="model-chip-list">
              {patterns.map((pattern) => (
                <span className="model-chip" key={pattern}>
                  <code className="mono">{pattern}</code>
                  <button
                    type="button"
                    onClick={() =>
                      setPatterns((current) => current.filter((item) => item !== pattern))
                    }
                    aria-label={t('removePattern', { name: pattern })}
                  >
                    <X size={12} />
                  </button>
                </span>
              ))}
            </div>
          )}
        </div>
      </section>

      <section className="route-editor-section route-candidate-section">
        <div className="route-editor-section-title">
          <h3>{t('candidateModels')}<InfoTip text={t('candidateOrderHint')} /></h3>
          <span className="tabular">{candidates.length}</span>
        </div>
        <div className="route-candidate-workspace">
          <div className="candidate-catalog">
            <label className="candidate-search">
              <Search size={14} />
              <input
                value={modelQuery}
                onChange={(event) => setModelQuery(event.target.value)}
                placeholder={t('searchModels')}
                aria-label={t('searchModels')}
              />
            </label>
            <div className="candidate-provider-list">
              {enabledProviders.length ? (
                enabledProviders.map((provider) => {
                  const models = modelsForProvider(provider).filter((model) =>
                    model.toLowerCase().includes(modelQuery.trim().toLowerCase()),
                  )
                  const expanded = expandedProvider === provider.name
                  return (
                    <div
                      className={`candidate-provider ${expanded ? 'expanded' : ''}`}
                      key={provider.id}
                    >
                      <button
                        type="button"
                        className="candidate-provider-toggle"
                        aria-expanded={expanded}
                        onClick={() => setExpandedProvider(expanded ? '' : provider.name)}
                      >
                        <span>{provider.name}</span>
                        <small className="tabular">
                          {models.length}/{modelsForProvider(provider).length}
                        </small>
                        <ChevronDown size={13} />
                      </button>
                      {expanded && (
                        <div className="candidate-provider-models">
                          {models.length ? (
                            models.map((model) => {
                              const selected = candidates.some(
                                (candidate) =>
                                  candidate.providerId === provider.id && candidate.model === model,
                              )
                              return (
                                <button
                                  type="button"
                                  className={selected ? 'selected' : ''}
                                  aria-pressed={selected}
                                  key={model}
                                  onClick={() => toggleCandidate(provider, model)}
                                >
                                  <span className="mono" title={model}>
                                    {model}
                                  </span>
                                  {selected && <Check size={13} />}
                                </button>
                              )
                            })
                          ) : (
                            <span className="candidate-no-models">{t('noMatchingModels')}</span>
                          )}
                        </div>
                      )}
                    </div>
                  )
                })
              ) : (
                <span className="candidate-no-models">{t('noEnabledProviders')}</span>
              )}
            </div>
            <button
              type="button"
              className="add-candidate-button"
              disabled={!enabledProviders.some((provider) => modelsForProvider(provider).length)}
              onClick={() => {
                const next = enabledProviders
                  .flatMap((provider) =>
                    modelsForProvider(provider).map((model) => ({ provider, model })),
                  )
                  .find(
                    ({ provider, model }) =>
                      !candidates.some(
                        (candidate) =>
                          candidate.providerId === provider.id && candidate.model === model,
                      ),
                  )
                if (next) toggleCandidate(next.provider, next.model)
              }}
            >
              <Plus size={13} />
              {t('addAnotherModel')}
            </button>
          </div>

          <div className="candidate-selection">
            <div className="candidate-selection-heading">
              <strong>{t('selectedModels')}</strong>
              <span className="tabular">{candidates.length}</span>
              <button
                type="button"
                disabled={!candidates.length}
                onClick={() => setCandidates([])}
              >
                <Trash2 size={13} />
                {t('clear')}
              </button>
            </div>
            <div className="route-candidate-editor">
              {candidates.map((candidate, index) => (
                <div
                  className="route-candidate-row"
                  key={candidate.id}
                  onDragOver={(event) => event.preventDefault()}
                  onDrop={(event) => dropCandidate(event, index)}
                >
                  <span className="route-candidate-index tabular">{index + 1}</span>
                  <span
                    className="candidate-drag-handle"
                    draggable
                    onDragStart={(event) => dragCandidate(event, index)}
                    aria-label={t('moveCandidateUp', { name: candidate.model })}
                  >
                    <GripVertical size={15} />
                  </span>
                  <div className="candidate-card-copy">
                    <Dropdown
                      className="candidate-dropdown"
                      variant="compact"
                      label={t('candidateModel', { number: index + 1 })}
                      value={candidate.model}
                      options={modelsForProvider(providerFor(candidate.providerId)).map((model) => ({
                        value: model,
                        label: model,
                      }))}
                      onChange={(value) => updateCandidate(candidate.id, { model: value })}
                    />
                    <Dropdown
                      className="candidate-provider-dropdown"
                      variant="compact"
                      label={t('candidateProvider', { number: index + 1 })}
                      value={String(candidate.providerId)}
                      placeholder={candidate.provider}
                      options={enabledProviders.map((provider) => ({
                        value: String(provider.id),
                        label: provider.name,
                      }))}
                      onChange={(value) => changeCandidateProvider(candidate, Number(value))}
                    />
                  </div>
                  {strategyUsesWeights(strategy) && (
                    <label className="candidate-weight">
                      <span>{t('candidateWeight')}<InfoTip size={12} text={t('strategyWeightHint')} /></span>
                      <input
                        type="number"
                        min={1}
                        max={100}
                        value={candidate.weight}
                        aria-label={t('candidateWeightNamed', { name: candidate.model })}
                        onChange={(event) => {
                          const raw = event.target.value
                          if (raw === '') return
                          const parsed = Number(raw)
                          if (Number.isFinite(parsed)) {
                            updateCandidate(candidate.id, { weight: Math.round(parsed) })
                          }
                        }}
                        onBlur={() =>
                          updateCandidate(candidate.id, { weight: clampWeight(candidate.weight) })
                        }
                      />
                    </label>
                  )}
                  <div className="candidate-actions">
                    <button
                      type="button"
                      className="icon-button"
                      disabled={index === 0}
                      onClick={() => moveCandidate(index, -1)}
                      aria-label={t('moveCandidateUp', { name: candidate.model })}
                    >
                      <ArrowUp size={13} />
                    </button>
                    <button
                      type="button"
                      className="icon-button"
                      disabled={index === candidates.length - 1}
                      onClick={() => moveCandidate(index, 1)}
                      aria-label={t('moveCandidateDown', { name: candidate.model })}
                    >
                      <ArrowDown size={13} />
                    </button>
                    <button
                      type="button"
                      className="icon-button danger-icon"
                      onClick={() =>
                        setCandidates((current) =>
                          current.filter((item) => item.id !== candidate.id),
                        )
                      }
                      aria-label={t('removeCandidate', { name: candidate.model })}
                    >
                      <X size={14} />
                    </button>
                  </div>
                </div>
              ))}
            </div>
            {!candidates.length && (
              <div className="candidate-selection-empty">{t('routeNeedsModel')}</div>
            )}
          </div>
        </div>
      </section>

      <section className="route-editor-section route-rewrite-section">
        <RewriteEditor value={rewrite} onChange={setRewrite} />
      </section>
      <div className="switch-row">
        <span>{t('enableRoute')}</span>
        <Toggle checked={active} onChange={() => setActive(!active)} label={t('enableRoute')} />
      </div>
      <DialogActions onClose={onClose} label={route ? t('saveRoute') : t('createRoute')} />
    </form>
    <ModelGroupsDialog open={modelGroupsOpen} onClose={() => setModelGroupsOpen(false)} />
    </>
  )
}

export function RoutingView() {
  const { routes, run, notify, requests, settings, session, routeQueue: queue, routeOverlays } = useWorkspace()
  const canEdit = Boolean(session?.can_edit)
  const { t, strategyName } = useRouteMeta()
  const [editing, setEditing] = useState<RouteRule | null>(null)
  const [open, setOpen] = useState(false)
  const [deleting, setDeleting] = useState<RouteRule | null>(null)
  const [deleteBusy, setDeleteBusy] = useState(false)
  const [aiOpen, setAiOpen] = useState(false)
  const testRequest = useRef<AbortController | null>(null)
  const [test, setTest] = useState<{
    route: RouteRule
    stage?: 'saving' | 'probing'
    results?: RouteTestResponse
    error?: string
  } | null>(null)
  const testing = test?.route
  const testStage = test?.stage
  const [query, setQuery] = useState('')
  const [selectedId, setSelectedId] = useState<number>()
  const octopus = settings.themeSkin === 'octopus'

  const visibleRoutes = useMemo(
    () => routes.filter((route) => !queue.isDeleted(route.id)).map((route) => routeOverlays.get(route.id) ?? route),
    [queue, routes, routeOverlays],
  )

  const filtered = useMemo(
    () =>
      enabledFirst(
        visibleRoutes.filter((route) =>
          `${route.name} ${route.slug || ''} ${route.patterns.join(' ')} ${routeDisplayCandidates(
            route,
          )
            .map((candidate) => `${candidate.provider} ${candidate.model}`)
            .join(' ')}`
            .toLowerCase()
            .includes(query.toLowerCase()),
        ),
        (route) => route.active,
      ),
    [visibleRoutes, query],
  )

  const selectedRoute = filtered.find((route) => route.id === selectedId) || filtered[0]
  const selectRoute = (route: RouteRule) => setSelectedId(route.id)
  const routeListRef = useRef<HTMLDivElement>(null)
  const [listFade, setListFade] = useState({ top: false, bottom: false })
  const updateListFade = () => {
    const el = routeListRef.current
    if (!el) return
    setListFade({
      top: el.scrollTop > 4,
      bottom: el.scrollTop + el.clientHeight < el.scrollHeight - 4,
    })
  }
  // The list scrolls inside a fixed-height box; the edge fades show that more
  // rows exist above/below instead of cutting a row in half at the boundary.
  useEffect(() => {
    updateListFade()
  }, [filtered])
  useEffect(() => {
    routeListRef.current
      ?.querySelector('.route-list-item.selected')
      ?.scrollIntoView({ block: 'nearest' })
  }, [selectedId, filtered])

  useEffect(() => {
    if (selectedId && !filtered.some((route) => route.id === selectedId)) {
      setSelectedId(undefined)
    }
  }, [filtered, selectedId])

  const updateRoute = (id: number, enabled: boolean) => {
    if (!canEdit) return
    setSelectedId(id)
    const route = visibleRoutes.find((item) => item.id === id)
    if (route) queue.enqueue(route, { active: enabled })
  }

  const close = () => {
    setOpen(false)
    setEditing(null)
  }

  const closeDelete = () => {
    if (!deleteBusy) setDeleting(null)
  }

  const removeRoute = async (event: React.FormEvent) => {
    event.preventDefault()
    if (!canEdit || !deleting || deleteBusy || queue.isDeleting(deleting.id)) return
    setDeleteBusy(true)
    try {
      const removed = await queue.remove(deleting.id, () =>
        run(() => api(`/api/v1/routes/${deleting.id}`, { method: 'DELETE' }), ['routes']),
        async () => {
          const rows = await api<Array<{ id: number }>>('/api/v1/routes')
          return rows.some((row) => row.id === deleting.id)
        },
      )
      if (removed) {
        setDeleting(null)
        notify(t('routeRemoved'))
      }
    } catch (cause) {
      notify(cause instanceof Error ? cause.message : String(cause))
    } finally {
      setDeleteBusy(false)
    }
  }

  useLayoutEffect(() => {
    if (!canEdit) setTest(null)
    return () => {
      testRequest.current?.abort()
      testRequest.current = null
    }
  }, [canEdit])

  const closeTest = () => {
    testRequest.current?.abort()
    testRequest.current = null
    setTest(null)
  }

  const runRouteTest = async (route: RouteRule) => {
    if (!canEdit) return
    // Each attempt owns the whole dialog, even when reopening the same route.
    testRequest.current?.abort()
    const request = new AbortController()
    testRequest.current = request
    let target = queue.peek(route)
    setTest({ route: target, stage: 'saving' })
    try {
      const latest = await queue.routeForTest(route)
      if (testRequest.current !== request) return
      if (!latest) {
        setTest({ route: target, error: t('routeTestUnconfirmed') })
        return
      }
      target = latest
      setTest({ route: target, stage: 'probing' })
      const results = await api<RouteTestResponse>(`/api/v1/routes/${target.id}/test`, {
        method: 'POST', signal: request.signal,
      })
      if (testRequest.current === request) setTest({ route: target, results })
    } catch (cause) {
      if (testRequest.current === request) {
        setTest({ route: target, error: cause instanceof Error ? cause.message : String(cause) })
      }
    } finally {
      if (testRequest.current === request) testRequest.current = null
    }
  }

  const persistRoute = (route: RouteRule, edit: RouteEdit) => {
    if (!canEdit) return
    const latest = queue.peek(route)
    const patch = typeof edit === 'function' ? edit(latest) : edit
    if (!Object.keys(patch).length) return
    const next = { ...latest, ...patch }
    // Candidate edits may legally empty a route (update_route accepts zero
    // candidates); only strategy/weight edits go through the same guard.
    if (!routeDisplayCandidates(next).length && !patch.candidates) {
      notify(t('routeNeedsModel'))
      return
    }
    queue.enqueue(latest, patch)
  }

  const copyRouteName = (route: RouteRule) => {
    const name = route.name || route.slug || ''
    void copyText(name).then((copied) => notify(t(copied ? 'routeNameCopied' : 'clipboardUnavailable')))
  }

  return (
    <>
      <SectionHeading
        eyebrow={t('routing')}
        title={t('routing')}
        description={t('routingSubtitle')}
        action={
          <>
            <button type="button" className="button secondary" disabled={!canEdit} onClick={() => setAiOpen(true)}>
              <Sparkles size={16} />
              {t('aiGenerateTitle')}
            </button>
            <button type="button" className="button primary" disabled={!canEdit} onClick={() => setOpen(true)}>
              <Plus size={16} />
              {t('createRoute')}
            </button>
          </>
        }
      />

      {octopus ? (
        <>
          <div className="route-cards-search">
            <div className="search-field">
              <Search size={15} />
              <input
                aria-label={t('searchRouteProviderModel')}
                placeholder={t('searchRouteProviderModel')}
                value={query}
                onChange={(event) => setQuery(event.target.value)}
              />
            </div>
          </div>
          {filtered.length ? (
            <RouteCards
              routes={filtered}
              canEdit={canEdit}
              isDark={resolveThemeMode(settings.themeMode, systemPrefersLight()) === 'dark'}
              onToggle={(route, enabled) => updateRoute(route.id, enabled)}
              onEdit={(route) => {
                setEditing(route)
                setOpen(true)
              }}
              onDelete={setDeleting}
              onTest={(route) => void runRouteTest(route)}
              onCopy={copyRouteName}
              onPersist={persistRoute}
            />
          ) : (
            <div className="empty-state glass-panel">
              {t('noRouteMatch')}
              <button type="button" className="button text-button" onClick={() => setQuery('')}>
                {t('clearSearch')}
              </button>
            </div>
          )}
        </>
      ) : filtered.length && selectedRoute ? (
        <div className="route-workspace">
          <section className="route-list glass-panel" aria-label={t('routeList')}>
            <div className="route-list-heading">
              <h2>{t('routeList')}</h2>
              <span className="tabular">{filtered.length}</span>
            </div>
            <div className="route-list-search">
              <div className="search-field">
                <Search size={15} />
                <input
                  aria-label={t('searchRouteProviderModel')}
                  placeholder={t('searchRouteProviderModel')}
                  value={query}
                  onChange={(event) => setQuery(event.target.value)}
                />
                {query && (
                  <button
                    type="button"
                    className="icon-button"
                    onClick={() => setQuery('')}
                    aria-label={t('clearSearch')}
                  >
                    <X size={13} />
                  </button>
                )}
              </div>
            </div>

            <div
              className={`route-list-items ${listFade.top ? 'fade-top' : ''} ${listFade.bottom ? 'fade-bottom' : ''}`}
              ref={routeListRef}
              onScroll={updateListFade}
            >
              {filtered.map((route) => (
                <button
                  type="button"
                  className={`route-list-item ${selectedRoute.id === route.id ? 'selected' : ''}`}
                  key={route.id}
                  onClick={() => selectRoute(route)}
                >
                  <span className="route-list-name">
                    {route.name || route.slug}
                    <ChevronRight size={15} />
                  </span>
                  <code className="mono">{route.slug}</code>
                  <span className="route-list-meta tabular">
                    <span>
                      {t('candidatesCount', { count: routeDisplayCandidates(route).length })}
                    </span>
                    <span aria-hidden="true">·</span>
                    <StatusText tone={route.active ? 'positive' : 'neutral'}>
                      {route.active ? t('routeActive') : t('routePaused')}
                    </StatusText>
                  </span>
                </button>
              ))}
            </div>
          </section>

          <section
            className={`route-detail glass-panel ${!selectedRoute.active ? 'is-paused' : ''}`}
          >
            <div className="route-detail-head">
              <div>
                <div className="route-detail-title">
                  <h2>{selectedRoute.name || selectedRoute.slug}<InfoTip text={t('routePreviewHint')} /></h2>
                  <StatusText tone={selectedRoute.active ? 'positive' : 'neutral'}>
                    {selectedRoute.active ? t('routeActive') : t('routePaused')}
                  </StatusText>
                </div>
                {selectedRoute.description && <p>{selectedRoute.description}</p>}
                <code className="mono">
                  {selectedRoute.slug} · {strategyName(selectedRoute.strategy)}
                </code>
              </div>
              <Toggle
                disabled={!canEdit}
                checked={selectedRoute.active}
                onChange={() => updateRoute(selectedRoute.id, !selectedRoute.active)}
                label={t('toggleNamed', { name: selectedRoute.name })}
              />
            </div>

            <div className="route-match">
              <span>{t('whenModelMatches')}</span>
              <code className="mono">
                {selectedRoute.patterns.join(' · ') || t('noMatchPatterns')}
              </code>
            </div>

            <RouteChain
              route={selectedRoute}
              latestRequest={latestSuccessfulRouteRequest(selectedRoute, requests)}
              canEdit={canEdit}
              onPersist={persistRoute}
            />

            <div className="route-detail-foot">
              <span className="tabular">
                <Activity size={14} />
                {selectedRoute.requests} {t('requestsRouted')}
              </span>
              <div className="card-actions">
                <button
                  type="button"
                  className="button secondary"
                  disabled={!canEdit}
                  onClick={() => void runRouteTest(selectedRoute)}
                >
                  <Play size={14} />
                  {t('testRoute')}
                </button>
                <button
                  type="button"
                  className="icon-button"
                  onClick={() => copyRouteName(selectedRoute)}
                  aria-label={t('copyRouteName')}
                >
                  <Copy size={15} />
                </button>
                <button
                  type="button"
                  className="icon-button"
                  onClick={() => {
                    setEditing(selectedRoute)
                    setOpen(true)
                  }}
                  disabled={!canEdit}
                  aria-label={t('editNamed', { name: selectedRoute.name })}
                >
                  <Pencil size={15} />
                </button>
                <button
                  type="button"
                  className="icon-button danger-icon"
                  onClick={() => setDeleting(selectedRoute)}
                  disabled={!canEdit}
                  aria-label={t('deleteNamed', { name: selectedRoute.name })}
                >
                  <Trash2 size={15} />
                </button>
              </div>
            </div>
          </section>
        </div>
      ) : (
        <div className="empty-state glass-panel">
          {t('noRouteMatch')}
          <button type="button" className="button text-button" onClick={() => setQuery('')}>
            {t('clearSearch')}
          </button>
        </div>
      )}

      <Modal
        open={canEdit && open}
        onClose={close}
        title={editing ? t('refineRoute') : t('createSmarterRoute')}
        description={t('routeDialogSubtitle')}
        descriptionTip
        size="route-dialog"
      >
        <RouteForm key={editing?.id || 'new'} route={editing} queue={queue} onClose={close} />
      </Modal>

      <Modal
        open={canEdit && !!deleting}
        onClose={closeDelete}
        title={t('removeRouteTitle')}
        description={t('removeRouteDescription')}
      >
        <form onSubmit={removeRoute}>
          <DialogActions
            onClose={closeDelete}
            label={deleteBusy ? t('loading') : t('removeRoute')}
            disabled={deleteBusy}
            danger
          />
        </form>
      </Modal>

      <Modal
        open={canEdit && !!testing}
        onClose={closeTest}
        title={t('routeTestTitle')}
        description={t('routeTestNote')}
        descriptionTip
      >
        <div className="route-test-result">
          <div>
            <span className="test-match-label">{t('whenModelMatches')}</span>
            <code className="mono">{testing?.patterns.join(' · ') || t('noMatchPatterns')}</code>
          </div>
          {testStage && (
            <p className="route-test-running">
              <RefreshCw size={14} className="spin" />
              {t(testStage === 'saving' ? 'routeTestSaving' : 'routeTestRunning')}
            </p>
          )}
          {test?.error && <p className="route-test-error">{test.error}</p>}
          {test?.results?.candidates.map((candidate, index) => (
            <div className="test-step" key={`${candidate.provider_id}-${candidate.model}-${index}`}>
              <span className="tabular">{index + 1}</span>
              <div>
                <strong className="mono">
                  {candidate.provider || `#${candidate.provider_id}`} · {candidate.model}
                </strong>
                {candidate.result.ok ? (
                  <p className="test-ok">
                    <Check size={13} />
                    {t('routeTestAvailable')}
                    {candidate.result.reply ? ` · ${candidate.result.reply}` : ''}
                  </p>
                ) : (
                  <p className="test-fail">
                    <X size={13} />
                    {candidate.result.error || t('routeTestUnavailable')}
                  </p>
                )}
              </div>
              <small className="tabular">
                {candidate.result.endpoint
                  ? `${candidate.result.endpoint} · ${candidate.result.latency_ms} ms`
                  : `${candidate.result.latency_ms} ms`}
              </small>
            </div>
          ))}
          {testing && (
            <div className="route-test-actions">
              <button
                type="button"
                className="button secondary"
                disabled={!!testStage}
                onClick={() => void runRouteTest(testing)}
              >
                <RefreshCw size={13} className={testStage ? 'spin' : ''} />
                {t('routeTestRerun')}
              </button>
            </div>
          )}
        </div>
      </Modal>

      <AiRouteDialog open={canEdit && aiOpen} onClose={() => setAiOpen(false)} />
    </>
  )
}
