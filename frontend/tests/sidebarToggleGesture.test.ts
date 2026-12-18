import assert from 'node:assert/strict'
// eslint-disable-next-line test/no-import-node-test -- Native Node test runner.
import test from 'node:test'
import { createSidebarToggleGesture } from '../src/layout/components/sidebarToggleGesture.ts'

const down = { pointerId: 1, clientX: 36, clientY: 300, isPrimary: true, button: 0, currentTarget: null }
const tap = { detail: 1 }
const keyboard = { detail: 0 }

test('a touch keeps the sidebar closed until the browser dispatches click', () => {
  let opened = 0
  const gesture = createSidebarToggleGesture(() => opened++)
  gesture.start(down)
  gesture.end({ ...down, clientX: down.clientX + 3 })
  assert.equal(opened, 0, 'the backdrop must not become the target of the pending touch click')
  gesture.click(tap)
  assert.equal(opened, 1)
})

test('dragging back to the starting point suppresses the drag click but not the next tap', () => {
  let opened = 0
  const gesture = createSidebarToggleGesture(() => opened++)
  gesture.start(down)
  gesture.move({ ...down, clientX: 220 })
  gesture.end(down)
  gesture.click(tap)
  assert.equal(opened, 0)
  gesture.start(down)
  gesture.end(down)
  gesture.click(tap)
  assert.equal(opened, 1)
})

test('a cancelled drag or a drag without a synthetic click does not block the next activation', () => {
  let opened = 0
  const gesture = createSidebarToggleGesture(() => opened++)
  gesture.start(down)
  gesture.cancel(down)
  gesture.click(tap)
  assert.equal(opened, 0)
  gesture.click(keyboard)
  assert.equal(opened, 1)
  gesture.start(down)
  gesture.end({ ...down, clientY: 460 })
  assert.equal(opened, 1)
  gesture.start(down)
  gesture.end(down)
  gesture.click(tap)
  assert.equal(opened, 2)
})
