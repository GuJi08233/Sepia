import { useRef, useState } from 'react'
import { ApiError } from '../api'
import type { TranslationKey } from '../i18n'
import { useTranslation } from '../workspace'
import { DialogActions, Modal } from './UI'

type Target = { name: string; warning: TranslationKey; remove: () => Promise<void> }

export function useDeleteConfirmation(details?: React.ReactNode) {
  const t = useTranslation()
  const [target, setTarget] = useState<Target | null>(null)
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState<TranslationKey | null>(null)
  // Claim synchronously so a second submit or a stale form cannot act on a new target.
  const active = useRef<Target | 'busy' | null>(null)

  const request = (name: string, warning: TranslationKey, remove: Target['remove']) => {
    if (active.current) return
    active.current = { name, warning, remove }
    setTarget(active.current)
  }
  const close = () => {
    if (active.current !== target) return
    active.current = null
    setTarget(null)
    setError(null)
  }
  const confirm = async (event: React.FormEvent) => {
    event.preventDefault()
    if (!target || active.current !== target) return
    active.current = 'busy'
    setBusy(true)
    setError(null)
    try {
      await target.remove()
      active.current = null
      setTarget(null)
    } catch (cause) {
      active.current = target
      setError(cause instanceof ApiError && cause.status === 409 ? 'deleteConflict' : 'deleteFailed')
    } finally {
      setBusy(false)
    }
  }

  const dialog = target && (
    <Modal open onClose={close} title={t('removeNamed', { name: target.name })} description={t(target.warning)}>
      {details}
      <form onSubmit={confirm}>
        {error && <p className="setting-note database-error" role="alert">{t(error)}</p>}
        <DialogActions onClose={close} label={busy ? t('loading') : t('deleteNamed', { name: target.name })} disabled={busy} danger />
      </form>
    </Modal>
  )
  return { request, busy, dialog }
}
