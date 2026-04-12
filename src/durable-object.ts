import { DurableObject } from 'cloudflare:workers'
import { Schema } from 'effect'

const DESTROY_TIMEOUT_MS = 300_000
const PEER_ID_BYTES = 36
const TYPE_BYTES = 1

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
const RelayReqMsg = Schema.Struct({
  type: Schema.Literal('relay-request'),
  target: Schema.String,
})
const RelayAcceptMsg = Schema.Struct({
  type: Schema.Literal('relay-accept'),
  target: Schema.String,
})
const ClientMsg = Schema.Union(
  OfferMsg, AnswerMsg, IceMsg, ChatMsg,
  RelayReqMsg, RelayAcceptMsg
)

const toJson = (v: unknown): string =>
  JSON.stringify(v)

const getPeerId = (ws: WebSocket): string => {
  const a = ws.deserializeAttachment()
  return (
    (a as { peerId?: string })?.peerId ?? ''
  )
}

const textDecoder = new TextDecoder()

export class RoomDurableObject
  extends DurableObject
{
  private readonly roomId: string

  constructor(
    ctx: DurableObjectState,
    env: Record<string, unknown>
  ) {
    super(ctx, env)
    this.roomId = ctx.id.toString()
  }

  public async fetch(
    request: Request
  ): Promise<Response> {
    const url = new URL(request.url)

    if (url.pathname === '/ws') {
      const pair = new WebSocketPair()
      this.handleSession(pair[1])
      return new Response(null, {
        status: 101,
        webSocket: pair[0],
      })
    }

    if (url.pathname === '/state') {
      const users = this.ctx
        .getWebSockets()
        .map(getPeerId)
        .filter(Boolean)
      return Response.json({
        roomId: this.roomId,
        users,
        createdAt: 0,
      })
    }

    return new Response('Not found', {
      status: 404,
    })
  }

  private handleSession(ws: WebSocket): void {
    const peerId = crypto.randomUUID()
    this.ctx.acceptWebSocket(ws)
    ws.serializeAttachment({ peerId })

    const existingIds = this.ctx
      .getWebSockets()
      .map(getPeerId)
      .filter(Boolean)

    this.ctx.storage.deleteAlarm()

    ws.send(
      toJson({
        type: 'room-state',
        roomId: this.roomId,
        userId: peerId,
        users: [...existingIds, peerId],
      })
    )

    this.broadcastExcept(
      peerId,
      toJson({
        type: 'peer-joined',
        userId: peerId,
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
      const typeAndPayload = message.slice(
        PEER_ID_BYTES
      )
      this.sendBinaryTo(
        targetId,
        peerId,
        typeAndPayload
      )
      return
    }

    /* ── JSON signaling ── */
    const parsed =
      Schema.decodeUnknownEither(ClientMsg)(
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

  public async webSocketClose(
    ws: WebSocket
  ): Promise<void> {
    const peerId = getPeerId(ws)
    const remaining = this.ctx
      .getWebSockets()
      .map(getPeerId)
      .filter(id => id !== peerId && id !== '')

    this.broadcastExcept(
      peerId,
      toJson({
        type: 'peer-left',
        userId: peerId,
        users: remaining,
      })
    )

    if (remaining.length === 0) {
      this.ctx.storage.setAlarm(
        Date.now() + DESTROY_TIMEOUT_MS
      )
    }
  }

  public async webSocketError(
    ws: WebSocket
  ): Promise<void> {
    await this.webSocketClose(ws)
  }

  public async alarm(): Promise<void> {
    // empty room → DO evicted
  }

  private broadcastExcept(
    senderId: string,
    message: string
  ): void {
    for (const s of this.ctx.getWebSockets()) {
      if (getPeerId(s) !== senderId) {
        s.send(message)
      }
    }
  }

  private sendTextTo(
    targetId: string,
    message: string
  ): void {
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
    const header = new TextEncoder().encode(
      senderId
    )
    const frame = new Uint8Array(
      PEER_ID_BYTES + payload.byteLength
    )
    frame.set(header, 0)
    frame.set(
      new Uint8Array(payload),
      PEER_ID_BYTES
    )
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
