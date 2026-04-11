import type { UpgradeWebSocket } from 'hono/ws'
import { Hono } from 'hono'
import { cors } from 'hono/cors'
import {
  createRoom,
  getRoom,
  listPeerIds,
  roomCount,
} from './room.js'
import {
  handleClose,
  handleMessage,
  handleOpen,
} from './handlers.js'

export const createApp = (
  upgradeWebSocket: UpgradeWebSocket
) => {
  const app = new Hono()

  app.use('/*', cors())

  app.get(
    '/ws/room/:roomId',
    upgradeWebSocket(c => {
      const roomId = c.req.param('roomId') ?? ''
      const peerId = crypto.randomUUID()

      if (!getRoom(roomId)) {
        createRoom(roomId)
      }

      return {
        onOpen: (_event, ws) => {
          handleOpen(roomId, peerId, ws)
        },
        onMessage: (event, ws) => {
          const raw =
            typeof event.data === 'string'
              ? event.data
              : ''
          handleMessage(roomId, peerId, raw, ws)
        },
        onClose: () => {
          handleClose(roomId, peerId)
        },
      }
    })
  )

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
          users: listPeerIds(roomId),
          createdAt: room.createdAt,
        })
      : c.json({ error: 'Room not found' }, 404)
  })

  app.get('/health', c =>
    c.json({ status: 'ok', rooms: roomCount() })
  )

  return app
}
