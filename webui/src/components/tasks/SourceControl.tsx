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
  unmatched: number
  parse_errors: number
  network_errors: number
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
  intake?: {
    partial: boolean
    skipped_details: number | null
    filtered: number | null
    pending_review: number | null
    ai_calls: number | null
    prompt_tokens: number | null
    completion_tokens: number | null
    ai_cost_cny: number | null
  }
  candidates?: number | null
  detail_requests?: number
  metadata_without_place?: number
  unrelated?: number | null
  unrelated_images?: number | null
  run_number: number
  started_at: string | null
  finished_at: string | null
  requests_used: number | null
  statistics_complete: boolean | null
  new_content_count: number | null
  requests_per_content: number | null
  elapsed_seconds: number | null
  keyword_count: number | null
  search_count: number | null
  verification_count: number | null
  exception_count: number | null
  new_comment_count: number | null
  duplicate_count: number | null
  next_run_at?: string | null
}

function elapsed(seconds: number | null) {
  if (seconds == null) return '—'
  return [Math.floor(seconds / 3600), Math.floor(seconds / 60) % 60, seconds % 60]
    .map(value => String(value).padStart(2, '0')).join(':')
}

export function TaskUsage({ task }: { task: TaskRecord }) {
  const [open, setOpen] = useState(false)
  const [offset, setOffset] = useState(0)
  const [selected, setSelected] = useState<number>()
  const limit = 10
  const interval = open && ['running', 'queued', 'awaiting_login'].includes(task.status) ? 10000 : false
  const { data, error } = useQuery({ queryKey: ['usage', task.task_id, task.run_number, task.status, selected], enabled: open,
    refetchInterval: interval,
    queryFn: async () => (await api.get<RunSummary & { exceptions?: { at: string; reason: string }[]; items: (Usage & { source_id: string; purpose: string })[] }>(
      `/tasks/${task.task_id}/usage`, { params: { run_number: selected } })).data })
  const history = useQuery({ queryKey: ['usage-history', task.task_id, task.run_number, task.status, offset], enabled: open,
    refetchInterval: interval,
    queryFn: async () => (await api.get<{ items: RunSummary[]; total: number }>(
      `/tasks/${task.task_id}/usage/history`, { params: { limit, offset } })).data })
  const pairs = task.storage.rotation_pairs
  const index = task.storage.rotation_index ?? 0
  return <><details className="config-summary" onToggle={e => setOpen(e.currentTarget.open)}>
    <summary>运行历史与请求统计 · {task.started_at ? `第 ${task.run_number} 轮 · ${task.statistics_complete ? `已发起 ${task.requests_used} 次请求` : '未完整统计'}` : '待启动'} · 上限 {task.request_budget ?? '不限'}
      {task.storage.enable_comments && ` · 评论 ${task.round_comments} / ${task.storage.comment_per_round ?? '沿用累计上限'}`}
      {!!task.storage.refresh_budget && ` · 状态刷新 ${task.refresh_used} / ${task.storage.refresh_budget}`}</summary>
    {error && <p role="alert">{errorText(error)}</p>}
    {selected !== undefined && <button type="button" onClick={() => setSelected(undefined)}>返回本轮</button>}
    {data?.started_at && <p>第 {data.run_number} 轮 · 新增 {data.new_content_count ?? '—'} 条 · 每条新增内容平均请求数 {data.requests_per_content ?? '—'}</p>}
    {data?.started_at && <p>搜索查询 {data.search_count ?? '—'} · 安全验证 {data.verification_count ?? '—'} · 采集异常 {data.exception_count ?? '—'} · 重复内容 {data.duplicate_count ?? '—'}
      {data.next_run_at && ` · 当时预计下次运行 ${beijing(data.next_run_at)}`}</p>}
    {data?.intake && <section className="intake-cost">
      <h4>治理与请求成本 {data.intake.partial && <small>未完整统计</small>}</h4>
      <dl>{[
        ['搜索涉及内容', data.candidates], ['详情请求', data.detail_requests], ['新增内容', data.new_content_count],
        ['当前其他无关', data.unrelated], ['未新增地点的补查', data.metadata_without_place], ['无关内容关联图片', data.unrelated_images],
        ['总受控请求', data.requests_used], ['跳过详情', data.intake.skipped_details], ['入库前过滤', data.intake.filtered],
        ['AI 校阅次数', data.intake.ai_calls], ['转人工复核', data.intake.pending_review],
        ['AI 费用（元）', data.intake.ai_cost_cny ?? (data.intake.ai_calls ? '计价信息不足' : null)],
      ].map(([label, value]) => <div key={label}><dt>{label}</dt><dd>{value ?? '—'}</dd></div>)}</dl>
      {!!data.intake.ai_calls && <small>模型输入 {data.intake.prompt_tokens ?? '—'} tokens · 输出 {data.intake.completion_tokens ?? '—'} tokens</small>}
      {data.intake.partial && <small>新指标从升级后开始累计，缺失值以「—」表示。</small>}
    </section>}
    {data?.exceptions?.map((event, i) => <p key={i}>{beijing(event.at)}　{event.reason}</p>)}
    {data?.statistics_complete === false ? <p>第 {data.run_number} 轮未完整统计</p> : data?.items.length === 0 && <p>本轮尚无请求记录</p>}
    {data?.items.map(row => <p key={`${row.source_id}-${row.purpose}`}>
      {labels[row.purpose] || row.purpose} · 请求 {row.attempts} · 响应 {row.responses} · 复核 {row.reviews} · 预计可省 {row.would_skip} · 已跳过 {row.skipped}
      {row.purpose === 'metadata' && ` · 新增地点 ${row.new_place} · 仅属地 ${row.ip_only} · 无新增 ${row.no_gain}`}
      {row.purpose === 'metadata' && !data.intake?.partial && ` · 未匹配 ${row.unmatched} · 解析失败 ${row.parse_errors} · 网络失败 ${row.network_errors}`}
    </p>)}
    {history.error && <p role="alert">{errorText(history.error)}</p>}
    {!!history.data?.total && <div className="table-scroll"><table className="admin-table">
      <thead><tr>{['轮次', '开始时间', '结束时间', '耗时', '关键词', '搜索查询', '总请求', '安全验证', '采集异常', '新增内容', '新增评论', '重复内容', '平均请求 / 条'].map(label => <th key={label}>{label}</th>)}</tr></thead>
      <tbody>{history.data.items.map(run => <tr key={run.run_number}>
          <td><button type="button" onClick={() => setSelected(run.run_number)}>第 {run.run_number} 轮</button>
            {run.intake && !run.intake.partial && <small className="cell-secondary">过滤 {run.intake.filtered} · 跳过详情 {run.intake.skipped_details}</small>}
            {(!run.statistics_complete || run.verification_count == null || run.duplicate_count == null || run.intake?.partial) &&
              <small className="cell-secondary">未完整统计</small>}</td>
        <td>{run.started_at ? beijing(run.started_at) : '—'}</td><td>{run.finished_at ? beijing(run.finished_at) : '—'}</td>
        <td>{elapsed(run.elapsed_seconds)}</td><td>{run.keyword_count ?? '—'}</td><td>{run.search_count ?? '—'}</td>
        <td>{run.statistics_complete ? run.requests_used : '未完整统计'}</td>
        <td>{run.verification_count ?? '—'}</td><td>{run.exception_count ?? '—'}</td>
        <td>{run.new_content_count ?? '—'}</td><td>{run.new_comment_count ?? '—'}</td><td>{run.duplicate_count ?? '—'}</td><td>{run.requests_per_content ?? '—'}</td>
      </tr>)}</tbody>
    </table>
    <small>点击轮次查看请求明细和异常原因。历史指标缺失表示未完整统计，耗时包含暂停和等待。</small>
    {history.data.total > limit && <div className="task-actions">
      <button disabled={!offset} onClick={() => setOffset(offset - limit)}>上一页</button>
      <button disabled={offset + limit >= history.data.total} onClick={() => setOffset(offset + limit)}>下一页</button>
    </div>}</div>}
  </details>
  {!!pairs?.length && <p className="muted">轮换 {index + 1} / {pairs.length} · 优先采集起始页 · {pairs[index].join('、')}　下轮预计 · {task.pending_keywords?.rotation_pairs.length === 0 ? '取消轮换' : ((task.pending_keywords && JSON.stringify(task.pending_keywords.rotation_pairs) !== JSON.stringify(pairs)) ? task.pending_keywords.rotation_pairs[0] : pairs[(index + 1) % pairs.length]).join('、')}</p>}
  {task.crawler_type === 'search' && task.started_at && <KeywordYield task={task} />}</>
}
