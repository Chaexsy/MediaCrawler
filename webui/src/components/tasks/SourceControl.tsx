import { useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import api, { type TaskRecord } from '@/lib/api'
import { errorText } from './TaskForm'
import { AccountRisk } from './AccountRisk'

const platforms: Record<string, string> = { xhs: '小红书', dy: '抖音', wb: '微博', tieba: '贴吧' }
const operations: Record<string, string> = {
  login: '登录检查', search: '搜索', detail: '详情', creator: '作者列表',
  comments: '评论', sub_comments: '回复', metadata: '地点补查', media: '媒体', schedule: '定时执行',
}
const labels: Record<string, string> = { ...operations, navigation: '浏览器导航', verification: '验证页面', refresh: '状态刷新' }
const beijing = (value: string) => new Date(value).toLocaleString('zh-CN', {
  timeZone: 'Asia/Shanghai', hour12: false,
})

interface Usage {
  attempts: number
  responses: number
  reviews: number
  would_skip: number
  skipped: number
  matched: number
  new_place: number
  ip_only: number
  no_gain: number
}
interface Overview {
  day: string
  platforms: (Usage & { platform: string; risk_count: number; active_accounts: number; last_page_at: string | null })[]
  alerts: { code: string; message: string; platform?: string; task_id?: string; account_id?: string; deleted?: boolean; until?: string; since?: string }[]
}

export function Diagnostics({ openTask, openAccounts }: { openTask: (id: string) => void; openAccounts: () => void }) {
  const { data, error } = useQuery({ queryKey: ['diagnostics'], refetchInterval: 15000,
    queryFn: async () => (await api.get<Overview>('/diagnostics')).data })
  if (error) return <p role="alert">{errorText(error)}</p>
  if (!data) return null
  return <details className="config-summary diagnostics">
    <summary>采集诊断 · {data.day}（北京时间）　<strong>{data.alerts.length} 项提醒</strong>
      {data.alerts.length > 0 && <span> · {data.alerts[0].message}</span>}
    </summary>
    <dl>{data.platforms.map(p => <div key={p.platform}>
      <dt>{platforms[p.platform]} · {p.active_accounts} 个活跃账号</dt>
      <dd>请求 {p.attempts} · 收到响应 {p.responses} · 复核 {p.reviews}
        <small>预计可省 {p.would_skip} · 已跳过 {p.skipped} · 待处理事件 {p.risk_count}</small>
        {p.platform === 'xhs' && <small>补查匹配 {p.matched} · 新增地点 {p.new_place} · 仅属地 {p.ip_only} · 无新增 {p.no_gain}</small>}
        <small>最近成功分页 {p.last_page_at ? beijing(p.last_page_at) : '暂无记录'}</small>
      </dd>
    </div>)}</dl>
    {data.alerts.map((a, i) => <div className="diagnostic-alert" key={`${a.code}-${i}`}>
      <span>{a.platform && `${platforms[a.platform]} · `}{a.message}
        {a.since && ` · 自 ${beijing(a.since)}`}{a.until && ` · 等待至 ${beijing(a.until)}`}</span>
      {a.task_id ? <button onClick={() => openTask(a.task_id!)}>查看任务</button>
        : a.deleted && a.account_id ? <AccountRisk account={{ name: '已删除账号', account_id: a.account_id, risk_reason: a.message, risk_state: a.code }} />
        : a.platform && a.code !== 'service_wait' && <button onClick={openAccounts}>查看账号</button>}
    </div>)}
  </details>
}

interface YieldRow {
  kind: 'group' | 'query'
  label: string
  requests: number
  candidates: number
  new: number
  admitted: number
  exclusive: number
  shared: number
  verified: number
  exclusive_verified: number
  reused: number
  requests_per_verified: number | null
}

function KeywordYield({ task }: { task: TaskRecord }) {
  const [open, setOpen] = useState(false)
  const { data, error, refetch, isFetching } = useQuery({
    queryKey: ['keyword-yield', task.task_id, task.run_number], enabled: open,
    queryFn: async () => (await api.get<{ items: YieldRow[] }>(`/tasks/${task.task_id}/keyword-yield`)).data,
  })
  return <details className="config-summary keyword-yield" onToggle={event => setOpen(event.currentTarget.open)}>
    <summary>本轮关键词收益</summary>
    <div className="task-heading">
      <small>按实际查询和组内去重统计。有效线索须经人工核实，请求数扣除独立状态刷新。</small>
      <button type="button" disabled={isFetching} onClick={() => refetch()}>刷新统计</button>
    </div>
    {error && <p role="alert">{errorText(error)}</p>}
    {data && <div className="table-scroll"><table className="admin-table">
      <thead><tr>{['查询 / 组', '请求', '候选', '录入', '新增', '独有', '重叠数 / 占比', '复用', '有效', '独有有效', '请求 / 有效'].map(label => <th key={label}>{label}</th>)}</tr></thead>
      <tbody>{data.items.map(row => <tr key={`${row.kind}-${row.label}`}>
        <td>{row.kind === 'group' ? <strong>{row.label}</strong> : row.label}</td>
        <td>{row.requests}</td><td>{row.candidates}</td><td>{row.admitted}</td><td>{row.new}</td>
        <td>{row.exclusive}</td><td>{row.shared} / {row.admitted ? `${(100 * row.shared / row.admitted).toFixed(1)}%` : '—'}</td><td>{row.reused}</td><td>{row.verified}</td>
        <td>{row.exclusive_verified}</td><td>{row.requests_per_verified ?? '—'}</td>
      </tr>)}</tbody>
    </table></div>}
  </details>
}

interface RunSummary {
  run_number: number
  started_at: string | null
  finished_at: string | null
  requests_used: number | null
  statistics_complete: boolean | null
  new_content_count: number | null
  requests_per_content: number | null
}

export function TaskUsage({ task }: { task: TaskRecord }) {
  const [open, setOpen] = useState(false)
  const [offset, setOffset] = useState(0)
  const [selected, setSelected] = useState<number>()
  const limit = 10
  const interval = open && ['running', 'queued', 'awaiting_login'].includes(task.status) ? 10000 : false
  const { data, error } = useQuery({ queryKey: ['usage', task.task_id, task.run_number, task.status, selected], enabled: open,
    refetchInterval: interval,
    queryFn: async () => (await api.get<RunSummary & { items: (Usage & { source_id: string; purpose: string })[] }>(
      `/tasks/${task.task_id}/usage`, { params: { run_number: selected } })).data })
  const history = useQuery({ queryKey: ['usage-history', task.task_id, task.run_number, task.status, offset], enabled: open,
    refetchInterval: interval,
    queryFn: async () => (await api.get<{ items: RunSummary[]; total: number }>(
      `/tasks/${task.task_id}/usage/history`, { params: { limit, offset } })).data })
  const pairs = task.storage.rotation_pairs
  const index = task.storage.rotation_index ?? 0
  return <><details className="config-summary" onToggle={e => setOpen(e.currentTarget.open)}>
    <summary>{task.started_at ? `第 ${task.run_number} 轮 · ${task.statistics_complete ? `已发起 ${task.requests_used} 次请求` : '未完整统计'}` : '请求统计 · 待启动'} · 上限 {task.request_budget ?? '不限'}
      {task.storage.enable_comments && ` · 评论 ${task.round_comments} / ${task.storage.comment_per_round ?? '沿用累计上限'}`}
      {!!task.storage.refresh_budget && ` · 状态刷新 ${task.refresh_used} / ${task.storage.refresh_budget}`}</summary>
    {error && <p role="alert">{errorText(error)}</p>}
    {selected !== undefined && <button type="button" onClick={() => setSelected(undefined)}>返回本轮</button>}
    {data?.started_at && <p>第 {data.run_number} 轮 · 新增 {data.new_content_count ?? '—'} 条 · 每条新增内容平均请求数 {data.requests_per_content ?? '—'}</p>}
    {data?.statistics_complete === false ? <p>第 {data.run_number} 轮未完整统计</p> : data?.items.length === 0 && <p>本轮尚无请求记录</p>}
    {data?.items.map(row => <p key={`${row.source_id}-${row.purpose}`}>
      {labels[row.purpose] || row.purpose} · 请求 {row.attempts} · 响应 {row.responses} · 复核 {row.reviews} · 预计可省 {row.would_skip} · 已跳过 {row.skipped}
      {row.purpose === 'metadata' && ` · 新增地点 ${row.new_place} · 仅属地 ${row.ip_only} · 无新增 ${row.no_gain}`}
    </p>)}
    {history.error && <p role="alert">{errorText(history.error)}</p>}
    {!!history.data?.total && <div className="table-scroll"><table className="admin-table">
      <thead><tr>{['轮次', '开始时间', '结束时间', '请求次数', '新增内容', '平均请求 / 条'].map(label => <th key={label}>{label}</th>)}</tr></thead>
      <tbody>{history.data.items.map(run => <tr key={run.run_number}>
        <td><button type="button" onClick={() => setSelected(run.run_number)}>第 {run.run_number} 轮</button></td>
        <td>{run.started_at ? beijing(run.started_at) : '—'}</td><td>{run.finished_at ? beijing(run.finished_at) : '—'}</td>
        <td>{run.statistics_complete ? run.requests_used : '未完整统计'}</td>
        <td>{run.new_content_count ?? '—'}</td><td>{run.requests_per_content ?? '—'}</td>
      </tr>)}</tbody>
    </table>
    {history.data.total > limit && <div className="task-actions">
      <button disabled={!offset} onClick={() => setOffset(offset - limit)}>上一页</button>
      <button disabled={offset + limit >= history.data.total} onClick={() => setOffset(offset + limit)}>下一页</button>
    </div>}</div>}
  </details>
  {pairs && <p className="muted">轮换 {index + 1} / {pairs.length} · 优先采集首页 · {pairs[index].join('、')}</p>}
  {task.crawler_type === 'search' && task.started_at && <KeywordYield task={task} />}</>
}
