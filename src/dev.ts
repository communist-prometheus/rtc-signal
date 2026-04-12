import { serve } from '@hono/node-server'
import { createNodeWebSocket } from '@hono/node-ws'
import { Hono } from 'hono'
import { createApp } from './app.js'

const rootApp = new Hono()
const { injectWebSocket, upgradeWebSocket } = createNodeWebSocket({
  app: rootApp,
})

rootApp.route('/', createApp(upgradeWebSocket))

const port = Number(process.env.PORT ?? '8787')

const server = serve({ fetch: rootApp.fetch, port }, info => {
  console.log(`[rtc-signal] listening on :${info.port}`)
})

injectWebSocket(server)
