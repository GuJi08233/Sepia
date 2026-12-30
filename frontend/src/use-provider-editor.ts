import { useLayoutEffect, useRef, useState } from 'react'
import type { ProviderKeyDraft } from './api'
import { useWorkspace, type Provider } from './workspace'

type Editor = { id: number; provider: Provider | null; saving: boolean }
type Submission = {
  provider: Provider
  keys: ProviderKeyDraft[]
  removedKeyIds: number[]
  existing: boolean
}

export function useProviderEditor(
  canEdit: boolean,
  persist: (submission: Submission, isCurrent: () => boolean) => Promise<string>,
) {
  const { notify } = useWorkspace()
  const sequence = useRef(0)
  const active = useRef<Editor | null>(null)
  const [editor, setEditor] = useState<Editor | null>(null)
  // Publish ownership synchronously, including two submits before React commits.
  const publish = (next: Editor | null) => {
    active.current = next
    setEditor(next)
  }
  useLayoutEffect(() => {
    if (!canEdit) setEditor(null)
    return () => { active.current = null }
  }, [canEdit])

  const open = (provider: Provider | null = null) => {
    if (canEdit) publish({ id: ++sequence.current, provider, saving: false })
  }
  const close = () => {
    if (!editor || active.current?.id !== editor.id) return false
    publish(null)
    return true
  }
  const save = async (provider: Provider, keys: ProviderKeyDraft[], removedKeyIds: number[]) => {
    if (!editor || editor.saving || active.current !== editor) return
    if (editor.provider && editor.provider.id !== provider.id) return
    const request = { ...editor, saving: true }
    publish(request)
    const isCurrent = () => active.current === request
    try {
      const message = await persist({ provider, keys, removedKeyIds, existing: !!editor.provider }, isCurrent)
      if (!isCurrent()) return
      publish(null)
      notify(message)
    } catch (cause) {
      if (!isCurrent()) return
      publish(editor)
      notify(cause instanceof Error ? cause.message : String(cause))
    }
  }
  return { open, close, save, editor }
}
