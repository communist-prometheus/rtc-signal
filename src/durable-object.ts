import { DurableObject } from 'cloudflare:workers'
import { Schema } from 'effect'

const DESTROY_TIMEOUT_MS = 300_000
const PEER_ID_BYTES = 36
const TYPE_BYTES = 1
/* Abuse caps: a room is a small-group call, not a broadcast tower. */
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
const RelayReqMsg = Schema.Struct({
  type: Schema.Literal('relay-request'),
  target: Schema.String,
})
const RelayAcceptMsg = Schema.Struct({
  type: Schema.Literal('relay-accept'),
  target: Schema.String,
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
  RelayReqMsg,
  RelayAcceptMsg,
  PingMsg,
  RenameMsg
)

const toJson = (v: unknown): string => JSON.stringify(v)

const getPeerId = (ws: WebSocket): string => {
  const a = ws.deserializeAttachment()
  return (a as { peerId?: string })?.peerId ?? ''
}

const getPeerNickname = (ws: WebSocket): string => {
  const a = ws.deserializeAttachment()
  return (a as { nickname?: string })?.nickname ?? ''
}

const textDecoder = new TextDecoder()

export class RoomDurableObject extends DurableObject {
  private readonly roomId: string

  constructor(ctx: DurableObjectState, env: Record<string, unknown>) {
    super(ctx, env)
    this.roomId = ctx.id.toString()
  }

  public async fetch(request: Request): Promise<Response> {
    const url = new URL(request.url)

    if (url.pathname === '/ws') {
      const nickname = (url.searchParams.get('nickname') ?? '')
        .trim()
        .slice(0, 32)

      if (!nickname) {
        return new Response('Nickname required', { status: 400 })
      }

      const existing = this.ctx
        .getWebSockets()
        .map(getPeerNickname)
        .filter(Boolean)

      if (existing.some(n => n.toLowerCase() === nickname.toLowerCase())) {
        return new Response(
          JSON.stringify({
            error: 'NICKNAME_TAKEN',
            nickname,
          }),
          {
            status: 409,
            headers: {
              'content-type': 'application/json',
            },
          }
        )
      }

      if (this.ctx.getWebSockets().length >= MAX_PEERS) {
        return new Response(
          JSON.stringify({ error: 'ROOM_FULL', max: MAX_PEERS }),
          {
            status: 409,
            headers: { 'content-type': 'application/json' },
          }
        )
      }

      const pair = new WebSocketPair()
      this.handleSession(pair[1], nickname)
      return new Response(null, {
        status: 101,
        webSocket: pair[0],
      })
    }

    if (url.pathname === '/state') {
      const users = this.ctx
        .getWebSockets()
        .map(s => ({
          id: getPeerId(s),
          nickname: getPeerNickname(s),
        }))
        .filter(u => u.id)
      return Response.json({
        roomId: this.roomId,
        users,
        createdAt: 0,
      })
    }

    if (url.pathname === '/check-nickname') {
      const nick = (url.searchParams.get('nickname') ?? '')
        .trim()
        .toLowerCase()
      const taken = this.ctx
        .getWebSockets()
        .map(getPeerNickname)
        .some(n => n.toLowerCase() === nick)
      return Response.json({ taken })
    }

    return new Response('Not found', {
      status: 404,
    })
  }

  private handleSession(ws: WebSocket, nickname: string): void {
    const peerId = crypto.randomUUID()
    this.ctx.acceptWebSocket(ws)
    ws.serializeAttachment({ peerId, nickname })

    const existing = this.ctx
      .getWebSockets()
      .filter(s => s !== ws)
      .map(s => ({
        id: getPeerId(s),
        nickname: getPeerNickname(s),
      }))
      .filter(p => p.id)

    this.ctx.storage.deleteAlarm()

    ws.send(
      toJson({
        type: 'room-state',
        roomId: this.roomId,
        userId: peerId,
        nickname,
        users: [...existing, { id: peerId, nickname }],
      })
    )

    this.broadcastExcept(
      peerId,
      toJson({
        type: 'peer-joined',
        userId: peerId,
        nickname,
      })
    )
  }

  public async webSocketMessage(
    ws: WebSocket,
    message: string | ArrayBuffer
  ): Promise<void> {
    const peerId = getPeerId(ws)

    /* ── binary relay: [targetId:36][type:1][payload] ── */
    if (message instanceof ArrayBuffer) {
      const minSize = PEER_ID_BYTES + TYPE_BYTES
      if (message.byteLength <= minSize) return
      const targetId = textDecoder.decode(
        new Uint8Array(message, 0, PEER_ID_BYTES)
      )
      const typeAndPayload = message.slice(PEER_ID_BYTES)
      this.sendBinaryTo(targetId, peerId, typeAndPayload)
      return
    }

    /* ── JSON signaling ── */
    const parsed = Schema.decodeUnknownEither(ClientMsg)(
      this.tryParse(message)
    )

    if (parsed._tag === 'Left') {
      ws.send(
        toJson({
          type: 'error',
          code: 'INVALID_MESSAGE',
          message: 'Failed to parse',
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

    /* Rename: validate uniqueness, update attachment, broadcast. */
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
      const taken = this.ctx
        .getWebSockets()
        .filter(s => s !== ws)
        .map(getPeerNickname)
        .some(n => n.toLowerCase() === newNick.toLowerCase())
      if (taken) {
        ws.send(
          toJson({
            type: 'rename-error',
            code: 'NICKNAME_TAKEN',
            nickname: newNick,
          })
        )
        return
      }
      const oldNick = getPeerNickname(ws)
      ws.serializeAttachment({ peerId, nickname: newNick })
      ws.send(
        toJson({
          type: 'rename-ok',
          nickname: newNick,
        })
      )
      this.broadcastExcept(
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
      this.sendTextTo(msg.target, enriched)
    } else {
      this.broadcastExcept(peerId, enriched)
    }
  }

  public async webSocketClose(ws: WebSocket): Promise<void> {
    const peerId = getPeerId(ws)
    const nickname = getPeerNickname(ws)
    const remaining = this.ctx
      .getWebSockets()
      .filter(s => s !== ws)
      .map(s => ({
        id: getPeerId(s),
        nickname: getPeerNickname(s),
      }))
      .filter(u => u.id)

    this.broadcastExcept(
      peerId,
      toJson({
        type: 'peer-left',
        userId: peerId,
        nickname,
        users: remaining,
      })
    )

    if (remaining.length === 0) {
      this.ctx.storage.setAlarm(Date.now() + DESTROY_TIMEOUT_MS)
    }
  }

  public async webSocketError(ws: WebSocket): Promise<void> {
    await this.webSocketClose(ws)
  }

  public async alarm(): Promise<void> {
    // empty room → DO evicted
  }

  private broadcastExcept(senderId: string, message: string): void {
    for (const s of this.ctx.getWebSockets()) {
      if (getPeerId(s) !== senderId) {
        s.send(message)
      }
    }
  }

  private sendTextTo(targetId: string, message: string): void {
    for (const s of this.ctx.getWebSockets()) {
      if (getPeerId(s) === targetId) {
        s.send(message)
        return
      }
    }
  }

  /**
   * Relay binary media: prepend senderId
   * so receiver knows the source.
   * Wire format: [senderId:36][payload]
   */
  private sendBinaryTo(
    targetId: string,
    senderId: string,
    payload: ArrayBuffer
  ): void {
    const header = new TextEncoder().encode(senderId)
    const frame = new Uint8Array(PEER_ID_BYTES + payload.byteLength)
    frame.set(header, 0)
    frame.set(new Uint8Array(payload), PEER_ID_BYTES)
    for (const s of this.ctx.getWebSockets()) {
      if (getPeerId(s) === targetId) {
        s.send(frame.buffer)
        return
      }
    }
  }

  private tryParse(raw: string): unknown {
    try {
      return JSON.parse(raw)
    } catch {
      return {}
    }
  }
}
