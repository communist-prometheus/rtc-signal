import { Hono } from 'hono'
import { cors } from 'hono/cors'

export { RoomDurableObject } from './durable-object.js'

type Env = {
  readonly ROOM: DurableObjectNamespace
}

const app = new Hono<{ Bindings: Env }>()

app.use('/*', cors())

app.get('/ws/room/:roomId', async c => {
  const roomId = c.req.param('roomId') ?? ''
  const id = c.env.ROOM.idFromName(roomId)
  const stub = c.env.ROOM.get(id)

  const url = new URL(c.req.url)
  const nickname = url.searchParams.get('nickname') ?? ''
  const doUrl = new URL(url.toString())
  doUrl.pathname = '/ws'
  doUrl.searchParams.set('nickname', nickname)

  return stub.fetch(
    new Request(doUrl.toString(), c.req.raw)
  )
})

app.get('/api/check-nickname/:roomId', async c => {
  const roomId = c.req.param('roomId') ?? ''
  const nickname = c.req.query('nickname') ?? ''
  const id = c.env.ROOM.idFromName(roomId)
  const stub = c.env.ROOM.get(id)

  const doUrl = new URL(c.req.url)
  doUrl.pathname = '/check-nickname'
  doUrl.searchParams.set('nickname', nickname)

  const resp = await stub.fetch(
    new Request(doUrl.toString())
  )
  return new Response(resp.body, resp)
})

app.post('/api/rooms', c => {
  const roomId = crypto.randomUUID()
  return c.json({ roomId })
})

app.get('/api/rooms/:roomId', async c => {
  const roomId = c.req.param('roomId') ?? ''
  const id = c.env.ROOM.idFromName(roomId)
  const stub = c.env.ROOM.get(id)

  const url = new URL(c.req.url)
  url.pathname = '/state'

  const resp = await stub.fetch(
    new Request(url.toString())
  )
  return new Response(resp.body, resp)
})

app.get('/health', c => c.json({ status: 'ok' }))

export default app
