import { Hono } from 'hono'
import { cors } from 'hono/cors'
import type { UpgradeWebSocket } from 'hono/ws'
import {
  handleBinary,
  handleClose,
  handleMessage,
  handleOpen,
} from './handlers.js'
import {
  createRoom,
  getRoom,
  isNicknameTaken,
  listPeers,
  roomCount,
} from './room.js'

const toArrayBuffer = (data: unknown): ArrayBuffer | undefined => {
  if (data instanceof ArrayBuffer) return data
  if (ArrayBuffer.isView(data)) {
    const copy = new ArrayBuffer(data.byteLength)
    new Uint8Array(copy).set(
      new Uint8Array(data.buffer, data.byteOffset, data.byteLength)
    )
    return copy
  }
  return undefined
}

export const createApp = (upgradeWebSocket: UpgradeWebSocket) => {
  const app = new Hono()

  app.use('/*', cors())

  app.get(
    '/ws/room/:roomId',
    upgradeWebSocket(c => {
      const roomId = c.req.param('roomId') ?? ''
      const nickname = (c.req.query('nickname') ?? '').trim().slice(0, 32)
      const peerId = crypto.randomUUID()

      if (!getRoom(roomId)) {
        createRoom(roomId)
      }

      return {
        onOpen: (_event, ws) => {
          handleOpen(roomId, peerId, nickname, ws)
        },
        onMessage: (event, ws) => {
          if (typeof event.data === 'string') {
            handleMessage(roomId, peerId, event.data, ws)
            return
          }
          const buf = toArrayBuffer(event.data)
          if (buf) handleBinary(roomId, peerId, buf)
        },
        onClose: () => {
          handleClose(roomId, peerId, nickname)
        },
      }
    })
  )

  app.get('/api/check-nickname/:roomId', c => {
    const roomId = c.req.param('roomId') ?? ''
    const nickname = (c.req.query('nickname') ?? '').trim()
    if (!nickname) {
      return c.json({ error: 'nickname required' }, 400)
    }
    if (!getRoom(roomId)) {
      createRoom(roomId)
    }
    return c.json({
      taken: isNicknameTaken(roomId, nickname),
    })
  })

  app.post('/api/rooms', c => {
    const roomId = crypto.randomUUID()
    createRoom(roomId)
    return c.json({ roomId })
  })

  app.get('/api/rooms/:roomId', c => {
    const roomId = c.req.param('roomId') ?? ''
    const room = getRoom(roomId)

    return room
      ? c.json({
          roomId,
          users: listPeers(roomId),
          createdAt: room.createdAt,
        })
      : c.json({ error: 'Room not found' }, 404)
  })

  app.get('/health', c => c.json({ status: 'ok', rooms: roomCount() }))

  return app
}
