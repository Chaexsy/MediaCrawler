import { useEffect, useLayoutEffect, useRef, useState, type PointerEvent } from 'react'
import { Hand, Loader2, Monitor, RefreshCw, Timer, ZoomIn, ZoomOut } from 'lucide-react'
import type { TaskRecord } from '@/lib/api'
import { Modal } from './Modal'
import { liveVerificationPhases, verificationLabels } from './verificationState'
import { useVerificationControl } from './useVerificationControl'

export { controllerId } from './useVerificationControl'
type Shard = TaskRecord['shards'][number]
export type VerificationState = NonNullable<Shard['verification']>

function RemainingTime({ deadline }: { deadline: string }) {
  const [now, setNow] = useState(Date.now)
  useEffect(() => {
    const timer = window.setInterval(() => setNow(Date.now()), 1000)
    return () => window.clearInterval(timer)
  }, [])
  const end = Date.parse(/Z|[+-]\d\d:\d\d$/.test(deadline) ? deadline : deadline + 'Z')
  const seconds = Math.max(0, Math.ceil((end - now) / 1000))
  return <span className="verification-timer" title={new Date(end).toLocaleString()}>
    <Timer size={16} /> 剩余 {Math.floor(seconds / 60)}:{String(seconds % 60).padStart(2, '0')}
  </span>
}

export function BrowserVerification({ task, shard, preparing, openingError, onClose }: {
  task: TaskRecord
  shard: Shard
  preparing: boolean
  openingError: string
  onClose: () => void
}) {
  const endpoint = `/tasks/${task.task_id}/shards/${shard.shard_id}/verification`
  return <Modal wide title="安全验证" onClose={onClose}>
    <VerificationPanel key={shard.verification?.session_id} name={task.name} state={shard.verification}
      endpoint={endpoint} onClose={onClose} preparing={preparing} openingError={openingError || (!shard.verification && shard.last_error) || ''} />
  </Modal>
}

export function VerificationPanel({ name, state, endpoint, ticket, onClose, onEnded, preparing, openingError }: {
  name: string
  state: Shard['verification']
  endpoint: string
  ticket?: string
  onClose?: () => void
  onEnded?: () => void
  preparing?: boolean
  openingError?: string
}) {
  const phase = state?.phase
  const live = liveVerificationPhases.includes(phase || '') && !preparing
  const { frame, viewport, error, busy, blocked, takeControl, enqueue, onFrameLoaded } =
    useVerificationControl(endpoint, live ? state?.session_id : undefined, ticket, onEnded)
  const disabled = !frame || busy || phase === 'checking' || phase === 'auto_solving'
  const [text, setText] = useState('')
  const [zoom, setZoom] = useState(1)
  const [pan, setPan] = useState(false)
  const screen = useRef<HTMLDivElement>(null)
  const image = useRef<HTMLImageElement>(null)
  const gesture = useRef<{ id: number; pan: boolean; x: number; y: number } | null>(null)
  const center = useRef({ x: 0.5, y: 0.5 })
  const send = useRef(enqueue)
  send.current = enqueue

  useEffect(() => {
    const element = screen.current
    if (!image.current) gesture.current = null
    if (!element || !live || pan || disabled) return
    const wheel = (event: WheelEvent) => {
      event.preventDefault()
      send.current({ action: 'wheel', delta: Math.max(-1200, Math.min(1200, event.deltaY)) })
    }
    element.addEventListener('wheel', wheel, { passive: false })
    return () => element.removeEventListener('wheel', wheel)
  }, [live, pan, disabled])

  const resize = (next: number) => {
    const el = screen.current
    if (!el || gesture.current) return
    center.current = {
      x: (el.scrollLeft + el.clientWidth / 2) / el.scrollWidth,
      y: (el.scrollTop + el.clientHeight / 2) / el.scrollHeight,
    }
    if (next === 1) setPan(false)
    setZoom(next)
  }
  useLayoutEffect(() => {
    const el = screen.current
    if (!el) return
    el.scrollLeft = center.current.x * el.scrollWidth - el.clientWidth / 2
    el.scrollTop = center.current.y * el.scrollHeight - el.clientHeight / 2
  }, [zoom])

  const point = (event: PointerEvent<HTMLDivElement>) => {
    // The image rect already includes zoom, scroll offset and fractional layout pixels.
    const rect = image.current!.getBoundingClientRect()
    return {
      x: Math.max(0, Math.min(viewport.width - 1, (event.clientX - rect.left) * viewport.width / rect.width)),
      y: Math.max(0, Math.min(viewport.height - 1, (event.clientY - rect.top) * viewport.height / rect.height)),
    }
  }
  const pointer = (event: PointerEvent<HTMLDivElement>, kind: 'down' | 'move' | 'up' | 'cancel') => {
    const el = event.currentTarget
    if (kind === 'down') {
      if (disabled || !image.current?.naturalWidth || gesture.current || event.button !== 0 || !event.isPrimary) return
      event.preventDefault()
      el.focus({ preventScroll: true })
      el.setPointerCapture(event.pointerId)
      const start = pan ? { x: event.clientX + el.scrollLeft, y: event.clientY + el.scrollTop } : point(event)
      gesture.current = { id: event.pointerId, pan, ...start }
      if (!pan) enqueue({ action: 'pointer', event: 'down', ...start })
      return
    }
    const drag = gesture.current
    if (!drag || drag.id !== event.pointerId) return
    if (drag.pan) {
      if (kind === 'move') {
        el.scrollLeft = drag.x - event.clientX
        el.scrollTop = drag.y - event.clientY
      }
    } else {
      if (kind !== 'cancel' && image.current) Object.assign(drag, point(event))
      enqueue({ action: 'pointer', event: kind === 'move' ? 'move' : 'up', x: drag.x, y: drag.y })
    }
    if (kind !== 'move') {
      gesture.current = null
      if (el.hasPointerCapture(event.pointerId)) el.releasePointerCapture(event.pointerId)
    }
  }

  return <>
    <div className="verification-intro">
      <Monitor size={20} />
      <div><strong>{name}</strong>
        {state?.operation && <small>{state.operation} · {verificationLabels[phase || ''] || '验证已结束'}</small>}
        {live && <p>{state?.message || '请完成人工验证后点击检查并继续。'}</p>}
        {!ticket && state?.first_seen_at && <p>首次出现 {new Date(state.first_seen_at).toLocaleString()}</p>}
        {state?.checked_at && <p>最近检查 {new Date(state.checked_at).toLocaleTimeString()} {state.last_result === 'success' ? '· 原请求已恢复' : ''}</p>}
      </div>
      {live && state?.deadline && <RemainingTime deadline={state.deadline} />}
    </div>
    {(error || openingError) && <p role="alert">{error || openingError}</p>}
    {live ? <>
      <div className="verification-tools">
        <button aria-label="缩小画面" disabled={!frame || zoom === 1} onClick={() => resize(zoom - 0.5)}><ZoomOut size={17} /></button>
        <button disabled={!frame} onClick={() => resize(1)} aria-label="恢复原始缩放">{zoom * 100}%</button>
        <button aria-label="放大画面" disabled={!frame || zoom === 3} onClick={() => resize(zoom + 0.5)}><ZoomIn size={17} /></button>
        {zoom > 1 && <button aria-pressed={pan} onClick={() => setPan(!pan)}><Hand size={15} />{pan ? '返回操作' : '移动画面'}</button>}
      </div>
      <div ref={screen} className={'verification-screen' + (pan ? ' panning' : '')} tabIndex={0} role="group" aria-label="ECS 浏览器操作区域"
        style={{ aspectRatio: `${viewport.width} / ${viewport.height}` }}
        onPointerDown={(e) => pointer(e, 'down')} onPointerMove={(e) => pointer(e, 'move')}
        onPointerUp={(e) => pointer(e, 'up')} onPointerCancel={(e) => pointer(e, 'cancel')}
        onLostPointerCapture={(e) => pointer(e, 'cancel')}
        onContextMenu={(e) => e.preventDefault()}
        onKeyDown={(e) => {
          if (disabled || pan) return
          const key = e.key === ' ' ? 'Space' : e.key
          if (['Enter', 'Tab', 'Backspace', 'Delete', 'Escape', 'Space', 'ArrowLeft', 'ArrowRight', 'ArrowUp', 'ArrowDown'].includes(key)) {
            e.preventDefault()
            e.stopPropagation()
            enqueue({ action: 'key', key: e.shiftKey && key === 'Tab' ? 'Shift+Tab' : key })
          }
        }}>
        {blocked ? <div className="verification-conflict" role="status">
          <p>{blocked.message}</p>
          <button className="primary" onClick={takeControl}>在此窗口接管</button>
        </div> : frame ? <img ref={image} src={frame} draggable={false} alt="ECS 上的账号浏览器实时画面"
          style={{ width: `${zoom * 100}%` }} onLoad={onFrameLoaded} onError={onFrameLoaded} />
          : <div className="verification-loading"><Loader2 className="spin" />正在连接浏览器…</div>}
      </div>
      <form className="verification-input" onSubmit={(e) => {
        e.preventDefault()
        if (text && !disabled) { enqueue({ action: 'text', text }); setText('') }
      }}>
        <input value={text} onChange={(e) => setText(e.target.value)} maxLength={256} autoComplete="off"
          aria-label="输入到浏览器" placeholder="先点画面里的输入框，再在此输入" disabled={disabled} />
        <button type="submit" disabled={disabled || !text}>输入</button>
      </form>
      <div className="verification-actions">
        {onClose && <button onClick={onClose}>收起窗口</button>}
        <button disabled={disabled} onClick={() => enqueue({ action: 'refresh' })}><RefreshCw size={15} />刷新浏览器</button>
        {phase === 'auto_solving' ? <button className="primary" disabled={!frame || busy} onClick={() => enqueue({ action: 'manual' })}>立即人工接管</button>
          : <button className="primary" disabled={disabled} onClick={() => enqueue({ action: 'check' })}>{busy || phase === 'checking' ? '正在检查…' : '检查并继续'}</button>}
      </div>
      <p className="muted">{pan ? '拖动可调整可见区域，点「返回操作」后再操作浏览器。' : '如未出现验证题，请先核对平台通知。重新打开窗口沿用原截止时间。'}</p>
    </> : preparing || phase === 'queued' ? (
      <p className="verification-loading"><Loader2 className="spin" />正在准备当前账号的浏览器…</p>
    ) : phase === 'verified' ? (
      <p role="status">原采集请求已恢复，正在继续原任务。可以关闭窗口。</p>
    ) : (
      <p role="status">{state?.message || '验证窗口已结束，任务数据和断点已保留。'}</p>
    )}
  </>
}
