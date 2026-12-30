import assert from 'node:assert/strict'
import test from 'node:test'
import { isCurrentDialogGeneration } from './dialog-generation.ts'

test('a delayed save can only finish the dialog generation that started it', () => {
  let current = 1
  const closed = []
  const finishSave = expected => {
    if (isCurrentDialogGeneration(expected, current)) closed.push(expected)
  }
  const saveA = Promise.resolve().then(() => finishSave(1))
  current = 2
  return saveA.then(() => {
    assert.deepEqual(closed, [])
    finishSave(2)
    assert.deepEqual(closed, [2])
  })
})
