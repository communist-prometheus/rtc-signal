import { DurableObject } from 'cloudflare:workers'
import { Schema } from 'effect'

const DESTROY_TIMEOUT_MS = 300_000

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
const ClientMsg = Schema.Union(
  OfferMsg, AnswerMsg, IceMsg, ChatMsg
)

const toJson = (v: unknown): string =>
  JSON.stringify(v)

const getPeerId = (ws: WebSocket): string => {
  const a = ws.deserializeAttachment()
  return (a as { peerId?: string })?.peerId ?? ''
}

export class RoomDurableObject extends DurableObject {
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
      const sockets = this.ctx.getWebSockets()
      const users = sockets.map(getPeerId)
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

    const existing = this.ctx.getWebSockets()
    const existingIds = existing
      .map(getPeerId)
      .filter(Boolean)

    this.ctx.storage.deleteAlarm()

    ws.send(toJson({
      type: 'room-state',
      roomId: this.roomId,
      userId: peerId,
      users: [...existingIds, peerId],
    }))

    this.broadcastExcept(peerId, toJson({
      type: 'peer-joined',
      userId: peerId,
    }))
  }

  public async webSocketMessage(
    ws: WebSocket,
    message: string | ArrayBuffer
  ): Promise<void> {
    const raw = typeof message === 'string'
      ? message : ''
    const peerId = getPeerId(ws)

    const parsed = Schema.decodeUnknownEither(
      ClientMsg
    )(this.tryParse(raw))

    if (parsed._tag === 'Left') {
      ws.send(toJson({
        type: 'error',
        code: 'INVALID_MESSAGE',
        message: 'Failed to parse',
      }))
      return
    }

    const msg = parsed.right
    const enriched = toJson({
      ...msg, from: peerId,
    })

    if ('target' in msg) {
      this.sendTo(msg.target, enriched)
    } else {
      this.broadcastExcept(peerId, enriched)
    }
  }

  public async webSocketClose(
    ws: WebSocket
  ): Promise<void> {
    const peerId = getPeerId(ws)
    const remaining = this.ctx.getWebSockets()
      .map(getPeerId)
      .filter(id => id !== peerId && id !== '')

    this.broadcastExcept(peerId, toJson({
      type: 'peer-left',
      userId: peerId,
      users: remaining,
    }))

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
    const sockets = this.ctx.getWebSockets()
    if (sockets.length === 0) {
      // DO will be evicted
    }
  }

  private broadcastExcept(
    senderId: string,
    message: string
  ): void {
    for (const ws of this.ctx.getWebSockets()) {
      if (getPeerId(ws) !== senderId) {
        ws.send(message)
      }
    }
  }

  private sendTo(
    targetId: string,
    message: string
  ): void {
    for (const ws of this.ctx.getWebSockets()) {
      if (getPeerId(ws) === targetId) {
        ws.send(message)
        return
      }
    }
  }

  private tryParse(raw: string): unknown {
    try { return JSON.parse(raw) }
    catch { return {} }
  }
}
