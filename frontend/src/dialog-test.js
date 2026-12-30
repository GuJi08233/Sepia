import { readFileSync } from 'node:fs'
import { createRequire } from 'node:module'
import { compileFunction } from 'node:vm'
import * as React from 'react'
import { createRoot } from 'react-dom/client'
import ts from 'typescript'
import * as api from './api.ts'

const require = createRequire(import.meta.url)
const ui = { Modal: 'Modal', DialogActions: 'DialogActions', Field: 'Field', InfoTip: 'InfoTip', Toggle: 'Toggle' }

// Exercise the real hooks and event handlers without rendering the headless UI portals.
export function loadDialog(fileName, name = 'default') {
  const source = readFileSync(new URL(fileName, import.meta.url), 'utf8')
  const { outputText } = ts.transpileModule(source, {
    fileName,
    compilerOptions: { target: ts.ScriptTarget.ES2022, module: ts.ModuleKind.CommonJS, jsx: ts.JsxEmit.ReactJSX },
  })
  const load = compileFunction(outputText, ['exports', 'require'])
  return async (t, workspace, props, overrides = {}) => {
    const modules = {
      '../workspace': { useWorkspace: () => workspace, useTranslation: () => (key, args) => args?.name ?? key },
      '../api': { ...api, api: workspace.api },
      './UI': ui,
      ...overrides,
    }
    const exports = {}
    load(exports, id => modules[id] ?? require(id.startsWith('../') ? id.slice(1) + '.ts' : id))
    let tree
    function Probe() {
      const element = exports[name](props)
      React.useLayoutEffect(() => { tree = element })
      return null
    }
    globalThis.IS_REACT_ACT_ENVIRONMENT = true
    globalThis.window = { HTMLIFrameElement: class {}, setTimeout, clearTimeout }
    const root = createRoot({ nodeType: 1, tagName: 'DIV', addEventListener() {}, ownerDocument: { addEventListener() {} } })
    t.after(async () => {
      await React.act(async () => root.unmount())
      delete globalThis.window
      delete globalThis.IS_REACT_ACT_ENVIRONMENT
    })
    const render = async next => {
      props = { ...props, ...next }
      await React.act(async () => root.render(React.createElement(Probe)))
    }
    await render()
    const all = type => findAll(tree, type)
    return { render, all, first: type => all(type)[0].props }
  }
}

function findAll(node, type) {
  if (Array.isArray(node)) return node.flatMap(child => findAll(child, type))
  if (!node?.props) return []
  return [...(node.type === type ? [node] : []), ...findAll(node.props.children, type)]
}
