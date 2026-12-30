import assert from 'node:assert/strict'
import test from 'node:test'
import { act } from 'react'
import { mountView, submit } from './test-view.js'
import { translations } from './i18n.ts'

test('model group deletion needs confirmation, blocks duplicate submits and allows retry', async t => {
  const pending = Promise.withResolvers()
  const requests = []
  const messages = []
  const workspace = {
    providers: [], routes: [],
    modelGroups: [{ id: -1, name: 'builtin', members: [] }, { id: 7, name: 'custom', members: [] }],
    api(path, options) { requests.push([path, options.method]); return requests.length === 1 ? pending.promise : undefined },
    run: operation => operation(),
    notify: message => messages.push(message),
  }
  const { all } = await mountView(t, './components/ModelGroupsDialog.tsx', 'default', workspace, workspace.api)
  const trash = () => all('button').filter(button => button.className?.includes('danger-icon'))
  const confirmation = () => all('Modal').find(modal => modal.open && modal.title.includes('custom'))
  const actions = () => all('DialogActions', confirmation().children)[0]
  assert.equal(trash().length, 1)
  await act(trash()[0].onClick)
  assert.equal(confirmation().description, translations.modelGroupDeleteWarning[0])
  assert.ok(all('span', confirmation().children).some(span => span.children === translations.deleteModelGroupReferences[0]))
  assert.equal(actions().danger, true)
  await act(actions().onClose)
  assert.deepEqual(requests, [])

  await act(trash()[0].onClick)
  const confirm = () => submit(all('form', confirmation().children)[0])
  await act(async () => { void confirm(); void confirm() })
  assert.equal(actions().disabled, true)
  await act(confirmation().onClose)
  assert.ok(confirmation())
  assert.deepEqual(requests, [['/api/v1/model-groups/7', 'DELETE']])
  await act(async () => pending.reject(new Error('referenced')))
  assert.equal(all('p', confirmation().children).find(p => p.role === 'alert').children, translations.deleteFailed[0])
  assert.equal(actions().disabled, false)
  await act(confirm)
  assert.equal(confirmation(), undefined)
  assert.ok(all('Modal').some(modal => modal.open && modal.title === translations.modelGroups[0]))
  assert.deepEqual(messages, [translations.modelGroupDeleted[0]])
  assert.equal(requests.length, 2)
})
