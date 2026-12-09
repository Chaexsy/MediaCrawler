import { useEffect, useRef, useState, type PointerEvent } from 'react'
import { Loader2, Monitor, RefreshCw } from 'lucide-react'
import { isAxiosError } from 'axios'
import api, { type TaskRecord } from '@/lib/api'
import { Modal } from './Modal'
import { errorText } from './TaskForm'
import { liveVerificationPhases, verificationLabels } from './verificationState'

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

export function BrowserVerification({ task, shard, preparing, openingError, onClose }: {
  task: TaskRecord
  shard: TaskRecord['shards'][number]
  preparing: boolean
  openingError: string
  onClose: () => void
}) {
  const state = shard.verification
  const phase = state?.phase
  const session = state?.session_id
  const livePhase = liveVerificationPhases.includes(phase || '')
  const automatic = phase === 'auto_solving' || phase === 'checking'
  const endpoint = `/tasks/${task.task_id}/shards/${shard.shard_id}/verification`
  const [controller] = useState(controllerId)
  const [frame, setFrame] = useState('')
  const [attached, setAttached] = useState(false)
  const [error, setError] = useState('')
  const [connectionError, setConnectionError] = useState('')
  const [text, setText] = useState('')
  const [busy, setBusy] = useState(false)
  const [blocked, setBlocked] = useState<{ message: string; version: number } | null>(null)
  const [takeover, setTakeover] = useState<{ session: string; version: number } | null>(null)
  const controlVersion = useRef(0)
  const currentSession = useRef(session)
  currentSession.current = session
  const sequence = useRef(0)
  const queue = useRef(Promise.resolve())
  const screen = useRef<HTMLDivElement>(null)
  const pressed = useRef(false)
  const moveTime = useRef(0)

  const send = async (command: Command, version = controlVersion.current) => (await api.post(endpoint + '/control', {
    ...command, session_id: session, controller_id: controller, control_version: version, sequence: ++sequence.current,
  })).data as { accepted?: boolean; message?: string; image?: string; control_version: number }

  const showConflict = (failure: unknown) => {
    const detail = isAxiosError(failure) ? failure.response?.data?.detail : undefined
    if (!detail || !['controller_busy', 'controller_replaced'].includes(detail.code)) return false
    setBlocked({ message: detail.message, version: detail.control_version })
    setAttached(false)
    setFrame('')
    setError('')
    setConnectionError('')
    pressed.current = false
    return true
  }

  const enqueue = (command: Command) => {
    const version = controlVersion.current
    queue.current = queue.current.then(async () => {
      const result = await send(command, version)
      if (result.accepted === false) setError(result.message || '平台校验尚未完成')
    }).catch((e) => {
      if (currentSession.current === session && controlVersion.current === version && !showConflict(e)) setError(errorText(e))
    })
    return queue.current
  }

  useEffect(() => {
    setFrame('')
    setAttached(false)
    setError('')
    setConnectionError('')
    setBlocked(null)
    controlVersion.current = 0
    pressed.current = false
    if (!livePhase || !session) return
    let active = true
    let owns = false
    let version = 0
    let timer: ReturnType<typeof setTimeout>
    const detach = () => {
      if (!owns) return
      void fetch('/api' + endpoint + '/control', {
        method: 'POST', headers: { 'Content-Type': 'application/json' }, keepalive: true,
        body: JSON.stringify({ action: 'detach', session_id: session, controller_id: controller, control_version: version, sequence: ++sequence.current }),
      }).catch(() => {})
    }
    const poll = async () => {
      if (!active) return
      try {
        if (!owns) {
          const request = takeover?.session === session ? takeover : null
          const result = await send({ action: request ? 'takeover' : 'attach' }, request?.version || 0)
          version = result.control_version
          owns = true
          if (!active) { detach(); return }
          controlVersion.current = version
          setAttached(true)
        }
        const result = await send({ action: 'frame' })
        if (active && result.image) {
          setFrame('data:image/jpeg;base64,' + result.image)
          setConnectionError('')
        }
      } catch (e) {
        if (active) {
          if (showConflict(e)) { owns = false; return }
          setConnectionError(errorText(e))
        }
      }
      if (active) timer = setTimeout(poll, owns ? 600 : 2000)
    }
    window.addEventListener('pagehide', detach)
    void poll()
    return () => {
      active = false
      clearTimeout(timer)
      window.removeEventListener('pagehide', detach)
      detach()
    }
    // The session and phase fence every image and input to one worker-owned browser.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [session, livePhase, endpoint, controller, takeover])

  useEffect(() => {
    const element = screen.current
    if (!element || !attached) return
    const wheel = (event: WheelEvent) => {
      event.preventDefault()
      void enqueue({ action: 'wheel', delta: Math.max(-1200, Math.min(1200, event.deltaY)) })
    }
    element.addEventListener('wheel', wheel, { passive: false })
    return () => element.removeEventListener('wheel', wheel)
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [attached, session, phase])

  const pointer = (event: PointerEvent<HTMLDivElement>, kind: 'down' | 'move' | 'up') => {
    if (!attached || busy || automatic || (kind === 'down' && event.button !== 0)) return
    if (kind === 'down') {
      event.preventDefault()
      event.currentTarget.focus({ preventScroll: true })
      event.currentTarget.setPointerCapture(event.pointerId)
      pressed.current = true
    } else if (!pressed.current) return
    if (kind === 'move' && performance.now() - moveTime.current < 40) return
    moveTime.current = performance.now()
    const rect = event.currentTarget.getBoundingClientRect()
    void enqueue({
      action: 'pointer', event: kind,
      x: Math.max(0, Math.min(1279, (event.clientX - rect.left) / rect.width * 1280)),
      y: Math.max(0, Math.min(799, (event.clientY - rect.top) / rect.height * 800)),
    })
    if (kind === 'up') {
      pressed.current = false
      if (event.currentTarget.hasPointerCapture(event.pointerId)) event.currentTarget.releasePointerCapture(event.pointerId)
    }
  }

  // Cleanup detaches the controller in the background and fences any queued input.
  const closeWindow = () => onClose()

  const finish = async () => {
    setBusy(true)
    setError('')
    try {
      await queue.current
      const result = await send({ action: 'check' })
      if (result.accepted) {
        setConnectionError('')
      } else setError(result.message || '平台校验尚未完成')
    } catch (e) { if (!showConflict(e)) setError(errorText(e)) }
    finally { setBusy(false) }
  }

  return (
    <Modal wide title="安全验证" onClose={closeWindow}>
      <div className="verification-intro">
        <Monitor size={20} />
        <div><strong>{task.name}</strong><p>{state?.message || '采集请求已暂停，请在这里完成人工验证并确认原请求结果。'}</p>
          {state?.operation && <small>{state.operation} · {verificationLabels[phase || ''] || '验证已结束'}</small>}
          {state?.first_seen_at && <p>首次出现 {new Date(state.first_seen_at).toLocaleString()}</p>}
          {state?.deadline && <p>等待截止 {new Date(state.deadline.endsWith('Z') || /[+-]\d\d:\d\d$/.test(state.deadline) ? state.deadline : state.deadline + 'Z').toLocaleString()}</p>}
          {state?.checked_at && <p>最近检查 {new Date(state.checked_at).toLocaleString()} · {state.last_result === 'success' ? '原请求已恢复' : state.message || '等待结果'}</p>}
        </div>
      </div>
      {(error || connectionError || openingError) && <p role="alert" className="danger-text">{error || connectionError || openingError}</p>}
      {livePhase && !preparing ? (
        <>
          <div ref={screen} className="verification-screen" tabIndex={0} role="group" aria-label="ECS 浏览器操作区域"
            onPointerDown={(e) => pointer(e, 'down')} onPointerMove={(e) => pointer(e, 'move')}
            onPointerUp={(e) => pointer(e, 'up')} onPointerCancel={(e) => pointer(e, 'up')}
            onKeyDown={(e) => {
              if (!attached || busy || automatic) return
              const key = e.key === ' ' ? 'Space' : e.key
              if (['Enter', 'Tab', 'Backspace', 'Delete', 'Escape', 'Space', 'ArrowLeft', 'ArrowRight', 'ArrowUp', 'ArrowDown'].includes(key)) {
                e.preventDefault(); e.stopPropagation()
                void enqueue({ action: 'key', key: e.shiftKey && key === 'Tab' ? 'Shift+Tab' : key })
              }
            }}>
            {blocked ? (
              <div className="verification-conflict" role="status">
                <Monitor size={28} />
                <p>{blocked.message}</p>
                <button className="primary" disabled={busy} onClick={() => {
                  if (session) setTakeover({ session, version: blocked.version })
                }}>在此窗口接管</button>
              </div>
            ) : frame ? <img src={frame} draggable={false} alt="ECS 上的账号浏览器实时画面" /> : <div className="verification-loading"><Loader2 className="spin" />正在连接浏览器…</div>}
          </div>
          <form className="verification-input" onSubmit={(e) => {
            e.preventDefault()
            if (text) { void enqueue({ action: 'text', text }); setText('') }
          }}>
            <input value={text} onChange={(e) => setText(e.target.value)} maxLength={256} autoComplete="off"
              aria-label="输入到浏览器" placeholder="需要输入文字时，先点击浏览器中的输入框，再在此输入" disabled={!attached || busy || automatic} />
            <button type="submit" disabled={!attached || busy || automatic || !text}>输入</button>
          </form>
          <div className="verification-actions">
            <button onClick={closeWindow}>收起窗口</button>
            <button disabled={!attached || busy || automatic} onClick={() => void enqueue({ action: 'refresh' })}><RefreshCw size={15} />刷新浏览器</button>
            {automatic ? <button className="primary" disabled={!attached || busy} onClick={() => void enqueue({ action: 'manual' })}>立即人工接管</button>
              : <button className="primary" disabled={!attached || busy} onClick={() => void finish()}>{busy ? '正在处理…' : '检查并继续'}</button>}
          </div>
          <p className="muted">未出现验证题时等待人工确认账号状态，处理后点击检查并继续。人工阶段最多等待 10 分钟，重连沿用原截止时间。收起窗口后后台继续等待，暂停或停止请使用任务操作。</p>
        </>
      ) : preparing || phase === 'queued' ? (
        <p className="verification-loading"><Loader2 className="spin" />正在准备当前账号的浏览器…</p>
      ) : phase === 'verified' ? (
        <p role="status">原采集请求已恢复，正在继续原任务。可以关闭窗口查看任务日志。</p>
      ) : (
        <p role="status">{state?.message || shard.last_error || '验证窗口已结束，任务数据和断点已保留。'}</p>
      )}
    </Modal>
  )
}
