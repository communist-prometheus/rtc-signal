import type { WSContext } from 'hono/ws'

export type Peer = {
  readonly id: string
  readonly nickname: string
  readonly ws: WSContext
  readonly joinedAt: number
}

export type Room = {
  readonly id: string
  readonly peers: ReadonlyMap<string, Peer>
  readonly createdAt: number
  readonly destroyTimer: ReturnType<typeof setTimeout> | undefined
}

const DESTROY_TIMEOUT_MS = 300_000

const rooms = new Map<string, Room>()

export const createRoom = (roomId: string): Room => {
  const room: Room = {
    id: roomId,
    peers: new Map(),
    createdAt: Date.now(),
    destroyTimer: undefined,
  }
  rooms.set(roomId, room)
  return room
}

export const getRoom = (roomId: string): Room | undefined => rooms.get(roomId)

export const isNicknameTaken = (
  roomId: string,
  nickname: string
): boolean => {
  const room = rooms.get(roomId)
  if (!room) return false
  const lower = nickname.toLowerCase()
  for (const peer of room.peers.values()) {
    if (peer.nickname.toLowerCase() === lower) return true
  }
  return false
}

export const addPeer = (roomId: string, peer: Peer): Room | undefined => {
  const room = rooms.get(roomId)
  if (!room) return undefined

  clearDestroyTimer(room)

  const peers = new Map(room.peers)
  peers.set(peer.id, peer)
  const updated = { ...room, peers }
  rooms.set(roomId, updated)
  return updated
}

export const renamePeer = (
  roomId: string,
  peerId: string,
  nickname: string
): Room | undefined => {
  const room = rooms.get(roomId)
  if (!room) return undefined
  const current = room.peers.get(peerId)
  if (!current) return undefined
  const peers = new Map(room.peers)
  peers.set(peerId, { ...current, nickname })
  const updated = { ...room, peers }
  rooms.set(roomId, updated)
  return updated
}

export const removePeer = (
  roomId: string,
  peerId: string
): Room | undefined => {
  const room = rooms.get(roomId)
  if (!room) return undefined

  const peers = new Map(room.peers)
  peers.delete(peerId)
  const updated = { ...room, peers }
  rooms.set(roomId, updated)

  if (peers.size === 0) {
    scheduleDestroy(roomId)
  }

  return updated
}

export const listPeers = (
  roomId: string
): ReadonlyArray<{ id: string; nickname: string }> => {
  const room = rooms.get(roomId)
  if (!room) return []
  return [...room.peers.values()].map(p => ({
    id: p.id,
    nickname: p.nickname,
  }))
}

export const getPeer = (roomId: string, peerId: string): Peer | undefined =>
  rooms.get(roomId)?.peers.get(peerId)

export const broadcastToRoom = (
  roomId: string,
  senderId: string,
  message: string
): void => {
  const room = rooms.get(roomId)
  if (!room) return

  room.peers.forEach(peer => {
    if (peer.id !== senderId) {
      peer.ws.send(message)
    }
  })
}

export const sendToPeer = (
  roomId: string,
  targetId: string,
  message: string
): boolean => {
  const peer = getPeer(roomId, targetId)
  if (!peer) return false
  peer.ws.send(message)
  return true
}

export const sendBinaryToPeer = (
  roomId: string,
  targetId: string,
  payload: ArrayBuffer
): boolean => {
  const peer = getPeer(roomId, targetId)
  if (!peer) return false
  peer.ws.send(payload)
  return true
}

const clearDestroyTimer = (room: Room): void => {
  if (room.destroyTimer) {
    clearTimeout(room.destroyTimer)
  }
}

const scheduleDestroy = (roomId: string): void => {
  const room = rooms.get(roomId)
  if (!room) return

  const timer = setTimeout(() => {
    const current = rooms.get(roomId)
    if (current && current.peers.size === 0) {
      rooms.delete(roomId)
    }
  }, DESTROY_TIMEOUT_MS)

  rooms.set(roomId, {
    ...room,
    destroyTimer: timer,
  })
}

export const roomCount = (): number => rooms.size
