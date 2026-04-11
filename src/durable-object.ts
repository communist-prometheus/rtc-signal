import { DurableObject } from 'cloudflare:workers'
import { Schema } from 'effect'

const DESTROY_TIMEOUT_MS = 300_000

type PeerState = {
  readonly id: string
  readonly ws: WebSocket
  readonly joinedAt: number
}

const ClientMsg = Schema.Union(
  Schema.Struct({
    type: Schema.Literal('offer'),
    target: Schema.String,
    sdp: Schema.String,
  }),
  Schema.Struct({
    type: Schema.Literal('answer'),
    target: Schema.String,
    sdp: Schema.String,
  }),
  Schema.Struct({
    type: Schema.Literal('ice-candidate'),
    target: Schema.String,
    candidate: Schema.String,
    sdpMid: Schema.NullOr(Schema.String),
    sdpMLineIndex: Schema.NullOr(
      Schema.Number
    ),
  })
)

const toJson = (v: unknown): string =>
  JSON.stringify(v)

export class RoomDurableObject
  extends DurableObject
{
  private readonly peers = new Map<
    string,
    PeerState
  >()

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
      return Response.json({
        roomId: this.roomId,
        users: [...this.peers.keys()],
        createdAt: 0,
      })
    }

    return new Response('Not found', {
      status: 404,
    })
  }

  private handleSession(ws: WebSocket): void {
    this.ctx.acceptWebSocket(ws)
    const peerId = crypto.randomUUID()

    const tag = peerId
    ws.serializeAttachment({ peerId })

    const existingIds = [...this.peers.keys()]

    this.peers.set(peerId, {
      id: peerId,
      ws,
      joinedAt: Date.now(),
    })

    this.cancelAlarm()

    ws.send(toJson({
      type: 'room-state',
      roomId: this.roomId,
      userId: peerId,
      users: [...existingIds, peerId],
    }))

    this.broadcast(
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
    const raw =
      typeof message === 'string'
        ? message
        : ''

    const attachment =
      ws.deserializeAttachment() ?? {}
    const peerId =
      (attachment as { peerId?: string })
        .peerId ?? ''

    const parsed =
      Schema.decodeUnknownEither(ClientMsg)(
        this.tryParse(raw)
      )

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
      ...msg,
      from: peerId,
    })

    const target = this.peers.get(msg.target)
    target?.ws.send(enriched)
  }

  public async webSocketClose(
    ws: WebSocket
  ): Promise<void> {
    const attachment =
      ws.deserializeAttachment() ?? {}
    const peerId =
      (attachment as { peerId?: string })
        .peerId ?? ''

    this.peers.delete(peerId)

    const remaining = [...this.peers.keys()]
    this.broadcast(
      peerId,
      toJson({
        type: 'peer-left',
        userId: peerId,
        users: remaining,
      })
    )

    if (this.peers.size === 0) {
      this.scheduleAlarm()
    }
  }

  public async webSocketError(
    ws: WebSocket
  ): Promise<void> {
    await this.webSocketClose(ws)
  }

  public async alarm(): Promise<void> {
    if (this.peers.size === 0) {
      // Room is empty, DO will be evicted
    }
  }

  private broadcast(
    senderId: string,
    message: string
  ): void {
    this.peers.forEach(peer => {
      if (peer.id !== senderId) {
        peer.ws.send(message)
      }
    })
  }

  private scheduleAlarm(): void {
    this.ctx.storage.setAlarm(
      Date.now() + DESTROY_TIMEOUT_MS
    )
  }

  private cancelAlarm(): void {
    this.ctx.storage.deleteAlarm()
  }

  private tryParse(raw: string): unknown {
    try {
      return JSON.parse(raw)
    } catch {
      return {}
    }
  }
}
