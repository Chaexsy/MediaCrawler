import { useEffect, useRef, useState } from 'react'
import { isAxiosError } from 'axios'
import api from '@/lib/api'
import { errorText } from './TaskForm'

export function controllerId() {
  const bytes = crypto.getRandomValues(new Uint8Array(16))
  bytes[6] = (bytes[6] & 15) | 64
  bytes[8] = (bytes[8] & 63) | 128
  const hex = Array.from(bytes, (b) => b.toString(16).padStart(2, '0')).join('')
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`
}

type Command = {
  action: 'attach' | 'takeover' | 'manual' | 'detach' | 'frame' | 'pointer' | 'wheel' | 'key' | 'text' | 'refresh' | 'check'
  event?: 'down' | 'move' | 'up'
  x?: number
  y?: number
  delta?: number
  key?: string
  text?: string
}

type Conflict = { message: string; code: string; control_version: number }

export function useVerificationControl(endpoint: string, session?: string, ticket?: string, onEnded?: () => void) {
  const [frame, setFrame] = useState('')
  const [viewport, setViewport] = useState({ width: 1280, height: 800 })
  const [error, setError] = useState('')
  const [connectionError, setConnectionError] = useState('')
  const [busy, setBusy] = useState(false)
  const [blocked, setBlocked] = useState<Conflict | null>(null)
  const takeover = useRef<{ session?: string; version: number } | null>(null)
  const [attempt, reconnect] = useState(0)
  const [visible, setVisible] = useState(!document.hidden)
  const enqueue = useRef<(command: Command) => void>(() => {})
  const acknowledge = useRef<() => void>(() => {})

  useEffect(() => {
    const change = () => setVisible(!document.hidden)
    const restore = (event: PageTransitionEvent) => {
      if (event.persisted) reconnect((value) => value + 1)
    }
    document.addEventListener('visibilitychange', change)
    window.addEventListener('pageshow', restore)
    return () => {
      document.removeEventListener('visibilitychange', change)
      window.removeEventListener('pageshow', restore)
    }
  }, [])

  useEffect(() => {
    if (frame.startsWith('blob:')) return () => URL.revokeObjectURL(frame)
  }, [frame])

  useEffect(() => {
    setFrame('')
    setError('')
    setConnectionError('')
    setBlocked(null)
    setBusy(false)
    if (!session || !visible) return
    const controller = controllerId()
    const headers: Record<string, string> = { 'Content-Type': 'application/json' }
    if (ticket) headers.Authorization = `Bearer ${ticket}`
    const pending: Command[] = []
    let active = true
    let version = 0
    let sequence = 0
    let sending = false
    let socket: WebSocket | undefined
    let duplex = false
    const inFlight: number[] = []
    let dragging = false
    let interrupted = false
    let timer: number | undefined
    let lastActivity = -Infinity
    let fetching = false

    const body = (command: Command) => ({ ...command, session_id: session,
      controller_id: controller, control_version: version, sequence: ++sequence })
    const send = async (command: Command) => (await api.post(endpoint + '/control', body(command), { headers })).data
    const detach = () => {
      if (!version) return
      void fetch('/api' + endpoint + '/control', {
        method: 'POST', headers, keepalive: true, body: JSON.stringify(body({ action: 'detach' })),
      }).catch(() => {})
      version = 0
    }
    const stop = () => {
      active = false
      window.clearTimeout(timer)
      socket?.close()
      enqueue.current = () => {}
      acknowledge.current = () => {}
      pending.length = 0
      detach()
    }
    const ended = () => {
      version = 0
      stop()
      setFrame('')
      setBusy(false)
      onEnded?.()
    }
    const conflict = (detail?: Conflict) => {
      if (!detail || !['controller_busy', 'controller_replaced'].includes(detail.code)) return false
      version = 0
      stop()
      setBlocked(detail)
      setFrame('')
      setBusy(false)
      return true
    }
    const failed = (e: unknown) => {
      if (!isAxiosError(e)) return false
      if (e.response?.status === 410) {
        ended()
        return true
      }
      return conflict(e.response?.data?.detail)
    }

    // Stop-and-wait fallback for proxies/webviews without WebSocket support.
    async function poll() {
      if (!active || fetching) return
      fetching = true
      const start = performance.now()
      let retry = false
      try {
        const result = await send({ action: 'frame' })
        if (active) {
          setFrame('data:image/jpeg;base64,' + result.image)
          setConnectionError('')
        }
      } catch (e) {
        if (active && !failed(e)) {
          retry = true
          if (isAxiosError(e) && e.response?.status === 409) onEnded?.()
          setConnectionError(errorText(e))
        }
      } finally {
        fetching = false
      }
      const interval = retry ? 1500 : performance.now() - lastActivity < 1200 ? 100 : 450
      if (active) timer = window.setTimeout(poll, Math.max(0, interval - (performance.now() - start)))
    }

    const stream = () => {
      const protocol = location.protocol === 'https:' ? 'wss' : 'ws'
      try {
        socket = new WebSocket(`${protocol}://${location.host}/api${endpoint}/frames`)
      } catch {
        void poll()
        return
      }
      const ws = socket
      let decoding = false
      let latest: Blob | undefined
      const show = (image: Blob) => {
        decoding = true
        setFrame(URL.createObjectURL(image))
      }
      const ack = () => {
        if (ws.readyState === WebSocket.OPEN) ws.send('ack')
      }
      timer = window.setTimeout(() => ws.close(), 3000)
      ws.onopen = () => ws.send(JSON.stringify({ ticket, stream: 2, command: body({ action: 'frame' }) }))
      ws.onmessage = ({ data }) => {
        if (!active) return
        window.clearTimeout(timer)
        if (typeof data === 'string') {
          const message = JSON.parse(data)
          if (message.ended) return ended()
          if (message.stream === 2) duplex = true
          if (message.applied) {
            // The worker can coalesce older motion samples into the latest one.
            while (inFlight.length && inFlight[0] <= message.applied) inFlight.shift()
            if (message.accepted === false) setError(message.message)
            if (!sending) void flush()
          } else conflict(message)
          return
        }
        const image = new Blob([data], { type: 'image/jpeg' })
        if (decoding) {
          if (latest) ack()
          latest = image
        } else show(image)
        setConnectionError('')
      }
      acknowledge.current = () => {
        if (!decoding) return
        decoding = false
        ack()
        if (latest) {
          show(latest)
          latest = undefined
        }
      }
      ws.onclose = () => {
        if (!active) return
        window.clearTimeout(timer)
        socket = undefined
        acknowledge.current = () => {}
        if (duplex && (dragging || inFlight.length)) {
          interrupted = true
          dragging = false
          pending.length = 0
          inFlight.length = 0
          setBusy(false)
          setError('拖动时连接中断，请确认画面后重新操作')
        }
        duplex = false
        void poll()
      }
    }

    async function attach(takeVersion?: number) {
      if (!active) return
      try {
        version = takeVersion ?? 0
        const result = await send({ action: takeVersion === undefined ? 'attach' : 'takeover' })
        version = result.control_version
        if (!active) { detach(); return }
        setViewport({ width: result.width, height: result.height })
        setConnectionError('')
        stream()
      } catch (e) {
        version = 0
        if (active && !failed(e)) {
          setConnectionError(errorText(e))
          timer = window.setTimeout(() => void attach(), 2000)
        }
      }
    }

    async function flush() {
      sending = true
      while (active && pending.length) {
        const command = pending[0]
        if (duplex && command.action === 'pointer' && socket?.readyState === WebSocket.OPEN) {
          // Bound outstanding input, always reserving room for the final release.
          if (inFlight.length >= 6 && command.event !== 'up') break
          pending.shift()
          const { event, x, y } = command
          socket.send(JSON.stringify({ event, x, y, sequence: ++sequence }))
          inFlight.push(sequence)
          dragging = event !== 'up'
          continue
        }
        // HTTP commands (in particular 'check') may not overtake an unconfirmed release.
        if (inFlight.length) break
        pending.shift()
        try {
          const result = await send(command)
          if (active && result.accepted === false) setError(result.message || '平台校验尚未完成')
        } catch (e) {
          if (active && !failed(e)) setError(errorText(e))
        } finally {
          if (active && command.action === 'check') setBusy(false)
        }
      }
      sending = false
    }

    enqueue.current = (command) => {
      if (!active || !version) return
      if (interrupted && command.action === 'pointer') {
        if (command.event !== 'down') return
        interrupted = false
        setError('')
      }
      if (command.action === 'check') {
        setBusy(true)
        setError('')
      }
      const now = performance.now()
      if (now - lastActivity > 200) {
        lastActivity = now
        if (socket && socket.readyState === WebSocket.OPEN && !(duplex && command.action === 'pointer')) socket.send('active')
        if (!socket && !fetching) {
          window.clearTimeout(timer)
          void poll()
        }
      }
      // Keep gesture boundaries ordered, but never play back a backlog of old drag positions.
      if ((command.event === 'move' || command.event === 'up') && pending[pending.length - 1]?.event === 'move') pending.pop()
      pending.push(command)
      if (!sending) void flush()
    }
    queueMicrotask(() => {
      if (!active) return
      // Takeover is a single user action. Returning from the platform app only reattaches.
      const request = takeover.current
      takeover.current = null
      void attach(request?.session === session ? request.version : undefined)
    })
    window.addEventListener('pagehide', stop)
    return () => {
      window.removeEventListener('pagehide', stop)
      stop()
    }
  }, [session, endpoint, ticket, attempt, visible, onEnded])

  return {
    frame, viewport, busy, blocked, error: error || connectionError,
    enqueue: (command: Command) => enqueue.current(command),
    onFrameLoaded: () => acknowledge.current(),
    takeControl: () => {
      if (!blocked) return
      takeover.current = { session, version: blocked.control_version }
      reconnect((value) => value + 1)
    },
  }
}
