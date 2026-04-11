import { serve } from '@hono/node-server'
import { createNodeWebSocket } from '@hono/node-ws'
import { Hono } from 'hono'
import { createApp } from './app.js'

const _app = new Hono()
const {
  injectWebSocket,
  upgradeWebSocket,
} = createNodeWebSocket({ app: _app })

const app = createApp(upgradeWebSocket)

const port = Number(
  process.env.PORT ?? '8787'
)

const server = serve(
  { fetch: app.fetch, port },
  info => {
    console.log(
      `[rtc-signal] listening on :${info.port}`
    )
  }
)

injectWebSocket(server)
