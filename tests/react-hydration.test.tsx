import { collectionOptions, eq, type InitialQueryBuilder } from "@tanstack/db"
import { DbClient, DbProvider, type DehydratedDbState, HydrationBoundary, useLiveQuery } from "@tanstack/react-db"
import { act, createElement } from "react"
import { renderToString } from "react-dom/server"
import { afterEach, describe, expect, it, vi } from "vitest"
import { doCollectionOptions } from "../src/client/do-collection.ts"
import { SsrSnapshotTransport } from "../src/client/ssr-transport.ts"
import type { Transport } from "../src/client/transport.ts"
import type { ClientFrame } from "../src/wire/frames.ts"
import { fakes } from "./fake-socket.ts"

// WHY (docs/contract.md line 16, README "Server rendering"): what the user sees.
// The server's HTML holds the rows, React adopts it without a mismatch or a flash of
// "loading", and then the browser's own rows take their place. This is the real
// React on both sides, with the flows of the README: load, dehydrate, render,
// hydrate in the browser. The object is a scripted
// socket here; tests/ssr-hydration.test.ts has the same hand-off against a real one.

interface Msg {
  id: string
  body: string
}
type Api = { collections: { messages: { __row?: Msg } } }
const messages = (syncMode: "eager" | "on-demand") =>
  collectionOptions("messages", (client) =>
    doCollectionOptions<Api, "messages">({
      transport: client.requireDependency<Transport<Api>>("transport"),
      table: "messages",
      getKey: (m) => m.id,
      syncMode,
    }),
  )

const kept = (from: ReturnType<typeof messages>) => (q: InitialQueryBuilder) =>
  q.from({ m: from }).where(({ m }) => eq(m.body, "keep")).orderBy(({ m }) => m.id, { stringSort: "lexical" })

/** Everything the page ever showed, in order. */
let shown: Array<string> = []
function App({ from }: { from: ReturnType<typeof messages> }) {
  const { data, isLoading, isLoadingError } = useLiveQuery({ query: kept(from) })
  const text = isLoadingError ? "error" : isLoading ? "loading" : data.map((m) => m.id).join(",") || "no messages"
  shown.push(text)
  return createElement("p", null, text)
}
const tree = (client: DbClient, state: DehydratedDbState, from: ReturnType<typeof messages>) =>
  createElement(DbProvider, { client, children: createElement(HydrationBoundary, { state, children: createElement(App, { from }) }) })

const reader = (rows: Array<Msg>) => new SsrSnapshotTransport<Api>({ read: async () => ({ rows: rows.map((r) => ({ ...r })) }) })
const keep = (...ids: Array<string>): Array<Msg> => ids.map((id) => ({ id, body: "keep" }))

/** Give the module graph a browser, which the server render must not see. */
async function openBrowser(html: string) {
  const { JSDOM } = (await import("jsdom" as string)) as { JSDOM: new (html: string) => { window: Window & typeof globalThis } }
  const { window } = new JSDOM(`<div id="root">${html}</div>`)
  vi.stubGlobal("window", window)
  vi.stubGlobal("document", window.document)
  vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true)
  const { hydrateRoot } = await import("react-dom/client")
  return { hydrateRoot, root: window.document.getElementById("root")! }
}
afterEach(() => {
  vi.unstubAllGlobals()
  vi.restoreAllMocks()
  shown = []
})

type Flow = "loader" | "same client"
/** Load and render on the server, then hydrate in a browser whose socket is open but silent.
 *  `loader`: a loader preloads the query, and the render has only its serialized state.
 *  `same client`: one client loads the collection and renders, as `routerWithDbClient` does. */
async function visit(syncMode: "eager" | "on-demand", rows: Array<Msg>, flow: Flow = "loader") {
  const from = messages(syncMode)
  const server = new DbClient({ transport: reader(rows) })
  let html = ""
  if (flow === "loader") await server.preloadLiveQuery({ query: kept(from) })
  else {
    await server.collection(from).preload()
    html = renderToString(createElement(DbProvider, { client: server, children: createElement(App, { from }) }))
  }
  const state = JSON.parse(JSON.stringify(server.dehydrate())) as DehydratedDbState
  if (flow === "loader") html = renderToString(tree(new DbClient({ transport: reader(rows) }), state, from))

  const complaints: Array<unknown> = []
  vi.spyOn(console, "error").mockImplementation((...args) => void complaints.push(args))
  const { hydrateRoot, root } = await openBrowser(html)
  const { t, sockets } = fakes()
  shown = []
  let mounted!: ReturnType<typeof hydrateRoot>
  await act(async () => {
    mounted = hydrateRoot(root, tree(new DbClient({ transport: t }), state, from), { onRecoverableError: (e) => complaints.push(e) })
  })
  await act(async () => {
    await expect.poll(() => sockets[0]?.sent.some((f) => f.t === "sub")).toBe(true)
  })
  const answer = (next: Array<Msg>) =>
    act(async () => {
      const { subId } = sockets[0]!.sent.find((f) => f.t === "sub") as Extract<ClientFrame, { t: "sub" }>
      for (const row of next) sockets[0]!.frame({ t: "snap", sub: subId, key: row.id, row, seq: "9" })
      sockets[0]!.frame({ t: "snap-end", sub: subId, seq: "9" })
      await new Promise((r) => setTimeout(r, 20))
    })
  /** The server refuses the browser's read. */
  const fail = () =>
    act(async () => {
      const { subId } = sockets[0]!.sent.find((f) => f.t === "sub") as Extract<ClientFrame, { t: "sub" }>
      sockets[0]!.frame({ t: "error", request: "sub", id: subId, code: "INTERNAL" })
      await new Promise((r) => setTimeout(r, 20))
    })
  const close = async () => {
    await act(async () => mounted.unmount())
    t.close()
  }
  return { html, root, answer, fail, complaints, close }
}

describe("a server-rendered page in React", () => {
  for (const [syncMode, flow] of [["eager", "loader"], ["eager", "same client"], ["on-demand", "loader"]] as const) {
    it(`${syncMode}, ${flow}: shows the rendered rows from the first paint until the browser's own arrive`, async () => {
      const page = await visit(syncMode, keep("a", "b"), flow)
      expect(page.html).toBe("<p>a,b</p>")
      expect(page.root.innerHTML).toBe("<p>a,b</p>")
      await page.answer(keep("b", "c"))
      expect(page.root.innerHTML).toBe("<p>b,c</p>")
      expect([...new Set(shown)]).toEqual(["a,b", "b,c"]) // no "loading", and never empty
      expect(page.complaints).toEqual([])
      await page.close()
    })
  }

  it("an empty room is rendered as empty, not as loading", async () => {
    const page = await visit("eager", [])
    expect(page.html).toBe("<p>no messages</p>")
    await page.answer(keep("a"))
    expect([...new Set(shown)]).toEqual(["no messages", "a"])
    expect(page.complaints).toEqual([])
    await page.close()
  })

  it("eager: when the browser's own load fails, the rows of a rendered collection stay on the page", async () => {
    const page = await visit("eager", keep("a", "b"), "same client")
    await page.fail()
    expect(page.root.innerHTML).toBe("<p>a,b</p>")
    expect([...new Set(shown)]).toEqual(["a,b"])
    await page.close()
  })

  it("when the page holds only a query's rows, a failed load shows as the query's error", async () => {
    for (const syncMode of ["eager", "on-demand"] as const) {
      const page = await visit(syncMode, keep("a", "b"))
      await page.fail()
      expect(page.root.innerHTML).toBe("<p>error</p>")
      await page.close()
      vi.unstubAllGlobals()
    }
  })
})
