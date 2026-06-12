import { Schema } from 'effect'
import type { WSContext } from 'hono/ws'
import {
  addPeer,
  broadcastToRoom,
  getPeer,
  isNicknameTaken,
  listPeers,
  removePeer,
  renamePeer,
  sendBinaryToPeer,
  sendToPeer,
} from './room.js'

const PEER_ID_BYTES = 36
const TYPE_BYTES = 1
const textDecoder = new TextDecoder()
const textEncoder = new TextEncoder()

/* Dev-server twin of the caps in durable-object.ts — keep in sync. */
const MAX_PEERS = 16
const MAX_SDP_LENGTH = 65_536
const MAX_CANDIDATE_LENGTH = 2_048
const MAX_CHAT_LENGTH = 4_096
const MAX_NICKNAME_LENGTH = 64

const BoundedSdp = Schema.String.pipe(Schema.maxLength(MAX_SDP_LENGTH))
const BoundedCandidate = Schema.String.pipe(
  Schema.maxLength(MAX_CANDIDATE_LENGTH)
)
const BoundedChat = Schema.String.pipe(Schema.maxLength(MAX_CHAT_LENGTH))
const BoundedNickname = Schema.String.pipe(
  Schema.maxLength(MAX_NICKNAME_LENGTH)
)

const OfferMsg = Schema.Struct({
  type: Schema.Literal('offer'),
  target: Schema.String,
  sdp: BoundedSdp,
})

const AnswerMsg = Schema.Struct({
  type: Schema.Literal('answer'),
  target: Schema.String,
  sdp: BoundedSdp,
})

const IceMsg = Schema.Struct({
  type: Schema.Literal('ice-candidate'),
  target: Schema.String,
  candidate: BoundedCandidate,
  sdpMid: Schema.NullOr(Schema.String),
  sdpMLineIndex: Schema.NullOr(Schema.Number),
})

const ChatMsg = Schema.Struct({
  type: Schema.Literal('chat'),
  text: BoundedChat,
})

const PingMsg = Schema.Struct({
  type: Schema.Literal('ping'),
  t: Schema.Number,
})

const RenameMsg = Schema.Struct({
  type: Schema.Literal('rename'),
  nickname: BoundedNickname,
})

const ClientMsg = Schema.Union(
  OfferMsg,
  AnswerMsg,
  IceMsg,
  ChatMsg,
  PingMsg,
  RenameMsg
)

const toJson = (value: unknown): string => JSON.stringify(value)

export const handleOpen = (
  roomId: string,
  peerId: string,
  nickname: string,
  ws: WSContext
): void => {
  if (listPeers(roomId).length >= MAX_PEERS) {
    ws.send(toJson({ type: 'error', code: 'ROOM_FULL', max: MAX_PEERS }))
    ws.close(1008, 'ROOM_FULL')
    return
  }

  addPeer(roomId, {
    id: peerId,
    nickname,
    ws,
    joinedAt: Date.now(),
  })

  const users = listPeers(roomId)

  ws.send(
    toJson({
      type: 'room-state',
      roomId,
      userId: peerId,
      nickname,
      users,
    })
  )

  broadcastToRoom(
    roomId,
    peerId,
    toJson({
      type: 'peer-joined',
      userId: peerId,
      nickname,
    })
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

  /* Heartbeat: echo pong back to the sender only. */
  if (msg.type === 'ping') {
    ws.send(toJson({ type: 'pong', t: msg.t }))
    return
  }

  /* Rename: validate uniqueness, update room state, broadcast. */
  if (msg.type === 'rename') {
    const newNick = msg.nickname.trim().slice(0, 32)
    if (!newNick) {
      ws.send(
        toJson({
          type: 'rename-error',
          code: 'NICKNAME_EMPTY',
        })
      )
      return
    }
    const current = getPeer(roomId, peerId)
    const oldNick = current?.nickname ?? ''
    if (oldNick.toLowerCase() !== newNick.toLowerCase()) {
      if (isNicknameTaken(roomId, newNick)) {
        ws.send(
          toJson({
            type: 'rename-error',
            code: 'NICKNAME_TAKEN',
            nickname: newNick,
          })
        )
        return
      }
    }
    renamePeer(roomId, peerId, newNick)
    ws.send(toJson({ type: 'rename-ok', nickname: newNick }))
    broadcastToRoom(
      roomId,
      peerId,
      toJson({
        type: 'peer-renamed',
        userId: peerId,
        oldNickname: oldNick,
        nickname: newNick,
      })
    )
    return
  }

  const enriched = toJson({
    ...msg,
    from: peerId,
  })

  if ('target' in msg) {
    sendToPeer(roomId, msg.target, enriched)
  } else {
    broadcastToRoom(roomId, peerId, enriched)
  }
}

export const handleBinary = (
  roomId: string,
  senderId: string,
  message: ArrayBuffer
): void => {
  const minSize = PEER_ID_BYTES + TYPE_BYTES
  if (message.byteLength <= minSize) return

  const targetId = textDecoder.decode(
    new Uint8Array(message, 0, PEER_ID_BYTES)
  )
  const typeAndPayload = message.slice(PEER_ID_BYTES)

  const frameBuffer = new ArrayBuffer(
    PEER_ID_BYTES + typeAndPayload.byteLength
  )
  const frame = new Uint8Array(frameBuffer)
  frame.set(textEncoder.encode(senderId), 0)
  frame.set(new Uint8Array(typeAndPayload), PEER_ID_BYTES)

  sendBinaryToPeer(roomId, targetId, frameBuffer)
}

export const handleClose = (roomId: string, peerId: string): void => {
  /* Read current nickname from room state so post-rename disconnects
     broadcast the correct label, not the stale join-time value. */
  const current = getPeer(roomId, peerId)
  const nickname = current?.nickname ?? ''
  removePeer(roomId, peerId)
  const remaining = listPeers(roomId)

  broadcastToRoom(
    roomId,
    peerId,
    toJson({
      type: 'peer-left',
      userId: peerId,
      nickname,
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
