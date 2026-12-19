import { useState } from 'react'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import api, { type AccountRecord } from '@/lib/api'
import { Modal } from './Modal'
import { errorText } from './TaskForm'

export const riskLabels: Record<string, string> = {
  clear: '无待处理风险', verification: '等待安全验证', login_expired: '登录失效',
  rate_limited: '请求限频', restricted: '账号限制', access_check: '访问待检查',
  review: '处理记录',
}

interface RiskEvent {
  event_id: string
  state: string
  reason: string
  created_at: string
  resolved_at: string | null
  resolution: string | null
  restriction_until: string | null
  affected_tasks: { task_id: string; name: string }[]
  review_count: number
  last_review_at: string | null
}

export function AccountRisk({ account }: { account: AccountRecord }) {
  const [open, setOpen] = useState(false)
  return <><button onClick={() => setOpen(true)}>风险记录与处理</button>
    {open && <RiskDialog account={account} onClose={() => setOpen(false)} />}</>
}

function RiskDialog({ account, onClose }: { account: AccountRecord; onClose: () => void }) {
  const client = useQueryClient()
  const [note, setNote] = useState('')
  const [until, setUntil] = useState('')
  const records = useQuery({ queryKey: ['risks', account.account_id],
    queryFn: async () => (await api.get<RiskEvent[]>(`/accounts/${account.account_id}/risk-events`)).data })
  const update = useMutation({ mutationFn: (eventId?: string) => api.post(`/accounts/${account.account_id}/risk-review`, {
    action: eventId ? 'clear' : 'register', event_id: eventId, note: note.trim(), state: 'restricted',
    restriction_until: !eventId && until ? new Date(`${until}+08:00`).toISOString() : null,
  }), onSuccess: async () => {
    setNote('')
    setUntil('')
    await Promise.all(['accounts', 'risks', 'board', 'task', 'diagnostics'].map(key => client.invalidateQueries({ queryKey: [key] })))
  } })
  return <Modal title={`${account.name} · 风险处理`} onClose={onClose}>
    <p>{riskLabels[account.risk_state] || account.risk_state} {account.risk_reason}</p>
    <p>核对平台通知后填写处理备注，逐项确认下方事件。全部解除后可手动继续任务。</p>
    <label>处理备注<textarea value={note} onChange={e => setNote(e.target.value)} maxLength={1000} /></label>
    <label>平台限制结束时间（北京时间）<input type="datetime-local" value={until} onChange={e => setUntil(e.target.value)} /></label>
    <div className="task-actions">
      <button disabled={!note.trim() || update.isPending} onClick={() => update.mutate(undefined)}>登记账号限制</button>
    </div>
    {update.isSuccess && <p role="status">处理结果已保存，任务保持当前状态。</p>}
    {(update.error || records.error) && <p role="alert">{errorText(update.error || records.error)}</p>}
    {records.data?.map(event => <article className="resource-row" key={event.event_id}><div>
      <strong>{riskLabels[event.state]}</strong><p>{event.reason}</p>
      {event.affected_tasks.length > 0 && <p>影响 {event.affected_tasks.length} 项任务 · {event.affected_tasks.map(t => t.name).join('、')}</p>}
      <small>{new Date(event.created_at).toLocaleString('zh-CN', { hour12: false, timeZone: 'Asia/Shanghai' })}（北京时间） · {event.resolved_at ? '已处理' : '待处理'}</small>
      {event.last_review_at && <p>原请求复核 {event.review_count} 次 · 最近复核 {new Date(event.last_review_at).toLocaleString('zh-CN', { hour12: false, timeZone: 'Asia/Shanghai' })}（北京时间）</p>}
      {event.restriction_until && <p>限制期限 {new Date(event.restriction_until).toLocaleString('zh-CN', { hour12: false, timeZone: 'Asia/Shanghai' })}（北京时间）</p>}
      {event.resolution && <p>{event.resolution}</p>}
      {!event.resolved_at && <button disabled={!note.trim() || update.isPending || !!event.restriction_until && Date.parse(event.restriction_until) > Date.now()}
        onClick={() => update.mutate(event.event_id)}>确认此事件已处理</button>}
    </div></article>)}
  </Modal>
}
