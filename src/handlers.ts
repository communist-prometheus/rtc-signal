import { Schema } from 'effect'
import type { WSContext } from 'hono/ws'
import {
  addPeer,
  broadcastToRoom,
  listPeerIds,
  removePeer,
  sendToPeer,
} from './room.js'

const OfferMsg = Schema.Struct({
  type: Schema.Literal('offer'),
  target: Schema.String,
  sdp: Schema.String,
})

const AnswerMsg = Schema.Struct({
  type: Schema.Literal('answer'),
  target: Schema.String,
  sdp: Schema.String,
})

const IceMsg = Schema.Struct({
  type: Schema.Literal('ice-candidate'),
  target: Schema.String,
  candidate: Schema.String,
  sdpMid: Schema.NullOr(Schema.String),
  sdpMLineIndex: Schema.NullOr(Schema.Number),
})

const ChatMsg = Schema.Struct({
  type: Schema.Literal('chat'),
  text: Schema.String,
})

const TargetedMsg = Schema.Union(OfferMsg, AnswerMsg, IceMsg)
const BroadcastMsg = Schema.Union(ChatMsg)
const ClientMsg = Schema.Union(OfferMsg, AnswerMsg, IceMsg, ChatMsg)

const toJson = (value: unknown): string => JSON.stringify(value)

export const handleOpen = (
  roomId: string,
  peerId: string,
  ws: WSContext
): void => {
  const existingIds = listPeerIds(roomId)

  addPeer(roomId, {
    id: peerId,
    ws,
    joinedAt: Date.now(),
  })

  ws.send(
    toJson({
      type: 'room-state',
      roomId,
      userId: peerId,
      users: [...existingIds, peerId],
    })
  )

  broadcastToRoom(
    roomId,
    peerId,
    toJson({ type: 'peer-joined', userId: peerId })
  )
}

export const handleMessage = (
  roomId: string,
  peerId: string,
  raw: string,
  ws: WSContext
): void => {
  const parsed = Schema.decodeUnknownEither(ClientMsg)(tryParseJson(raw))

  if (parsed._tag === 'Left') {
    ws.send(
      toJson({
        type: 'error',
        code: 'INVALID_MESSAGE',
        message: 'Failed to parse message',
      })
    )
    return
  }

  const msg = parsed.right
  const enriched = toJson({ ...msg, from: peerId })

  if ('target' in msg) {
    sendToPeer(roomId, msg.target, enriched)
  } else {
    broadcastToRoom(roomId, peerId, enriched)
  }
}

export const handleClose = (roomId: string, peerId: string): void => {
  const updated = removePeer(roomId, peerId)
  const remaining = updated ? [...updated.peers.keys()] : []

  broadcastToRoom(
    roomId,
    peerId,
    toJson({
      type: 'peer-left',
      userId: peerId,
      users: remaining,
    })
  )
}

const tryParseJson = (raw: string): unknown => {
  try {
    return JSON.parse(raw)
  } catch {
    return {}
  }
}
