import { lazy, Suspense, useEffect, useRef, useState } from 'react'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import {
  Activity,
  ArrowUpRight,
  CheckCircle2,
  ChevronLeft,
  ChevronRight,
  Database,
  LayoutDashboard,
  ListChecks,
  Plus,
  Pencil,
  RefreshCw,
  Search,
  Server,
  ShieldCheck,
  Trash2,
  Users,
  Waypoints,
} from 'lucide-react'
import glimmerLogo from '@/assets/glimmer.png'
import api, {
  accountApi,
  proxyPoolApi,
  taskApi,
  type TaskRecord,
  type AccountRecord,
} from '@/lib/api'
import { Accounts, Pools } from './Resources'
import { AccountSession } from './AccountSession'
import { TaskForm, errorText, modeLabels, publishWindows } from './TaskForm'
import { ScheduleControl, nextRun, scheduleLabel } from './RunSchedule'
import { Modal } from './Modal'
import { DeleteTask, canDelete } from './DeleteTask'
import { Workers } from './Workers'
import { BrowserVerification } from './BrowserVerification'
import { liveVerificationPhases, verificationLabels } from './verificationState'
import { LoginQR } from './LoginQR'
import { DouyinPC, pcLabels, useDouyinPC } from './DouyinPC'
import { SwitchAccount, SwitchDialog } from './SwitchAccount'
import { Diagnostics, TaskUsage } from './SourceControl'
import './tasks.css'

const Results = lazy(() =>
  import('./Results').then((module) => ({ default: module.Results })),
)

export const labels: Record<string, string> = {
  draft: '草稿',
  queued: '排队中',
  running: '运行中',
  awaiting_login: '等待登录',
  pausing: '暂停中',
  paused: '已暂停',
  stopping: '停止中',
  stopped: '已停止',
  completed: '已完成',
  failed: '失败',
  interrupted: '已中断',
}
const actions: Record<string, [string, string[]]> = {
  start: ['开始', ['draft']],
  run: ['运行新一轮', ['stopped', 'failed', 'interrupted', 'completed', 'paused']],
  pause: ['暂停', ['queued', 'running', 'awaiting_login']],
  resume: ['继续', ['paused', 'stopped', 'interrupted', 'awaiting_login']],
  stop: [
    '停止',
    [
      'draft',
      'queued',
      'running',
      'awaiting_login',
      'pausing',
      'paused',
      'interrupted',
      'failed',
      'completed',
    ],
  ],
  retry: ['重试', ['failed', 'interrupted']],
  reset: [
    '从头开始',
    ['stopped', 'failed', 'interrupted', 'completed', 'paused'],
  ],
}
type Action = Parameters<typeof taskApi.action>[1]
const navigation = [
  {
    name: '任务管理',
    icon: LayoutDashboard,
    subtitle: '配置采集目标，跟进任务进度与结果。',
  },
  {
    name: '数据管理',
    icon: Database,
    subtitle: '按任务检索内容与评论，预览并导出采集结果。',
  },
  {
    name: '账号中心',
    icon: Users,
    subtitle: '管理平台账号、独立登录会话与验证状态。',
  },
  {
    name: '代理池中心',
    icon: Waypoints,
    subtitle: '维护代理端点，查看连接健康状态。',
  },
  { name: 'Worker 管理', icon: Server, subtitle: '管理 ECS 接单、本地抖音采集和 Workbuddy 线索导入。' },
]
interface Log {
  id: number
  level: string
  created_at: string
  message: string
}
function KeywordChanges({ task }: { task: TaskRecord }) {
  const pending = task.pending_keywords
  const active = task.shards.map(s => s.target)
  const added = new Set(pending?.queries.filter(q => !active.includes(q)))
  const removed = new Set(active.filter(q => !pending?.queries.includes(q)))
  const modified: string[] = []
  pending?.queries.forEach((q, i) => {
    if (!added.has(q) || !removed.has(active[i])) return
    modified.push(`${active[i]} → ${q}`)
    added.delete(q)
    removed.delete(active[i])
  })
  return <details className="config-summary">
    <summary>本轮配置 · {active.length} 个搜索短语{pending && `　下一轮待生效配置 · ${pending.queries.length} 个短语`}</summary>
    <p>{active.join('、')}</p>
    {pending && <>
      <strong>下一轮待生效配置</strong>
      {!!modified.length && <p>同位置修改　{modified.join('、')}</p>}
      <p>新增　{[...added].join('、') || '—'}</p><p>移除　{[...removed].join('、') || '—'}</p>
      <p>轮换　{pending.rotation_pairs.map(pair => pair.join('、')).join(' / ') || '无'}</p>
      <p>全部短语　{pending.queries.join('、')}</p>
    </>}
  </details>
}

function Detail({
  id,
  accounts,
  viewResults,
  onDelete,
  onEdit,
  onSwitch,
}: {
  id: string
  accounts: AccountRecord[]
  viewResults: (t: TaskRecord) => void
  onDelete: (t: TaskRecord) => void
  onEdit: (t: TaskRecord) => void
  onSwitch: (t: TaskRecord) => void
}) {
  const client = useQueryClient()
  const [reset, setReset] = useState(false)
  const [loginShard, setLoginShard] = useState<string | null>(null)
  const [session, setSession] = useState<{ id: string; name: string }>()
  const [verificationShard, setVerificationShard] = useState<string | null>(null)
  const shownVerification = useRef(new Set<string>())
  const task = useQuery({
    queryKey: ['task', id],
    queryFn: async ({ signal }) =>
      (await api.get<TaskRecord>('/tasks/' + id, { signal })).data,
    refetchInterval: 5000,
  })
  const logs = useQuery({
    queryKey: ['logs', id],
    queryFn: async ({ signal }) =>
      (
        await api.get<Log[]>(`/tasks/${id}/logs`, {
          params: { limit: 300 },
          signal,
        })
      ).data,
    refetchInterval: 8000,
  })
  useEffect(() => {
    const ws = new WebSocket(
      `${location.protocol === 'https:' ? 'wss' : 'ws'}://${location.host}/ws/tasks/${id}`,
    )
    let active = true
    ws.onmessage = (event) => {
      if (!active) return
      const msg = JSON.parse(event.data)
      if (msg.type !== 'snapshot') return
      client.setQueryData(['task', id], msg.task)
      if (msg.logs?.length)
        client.setQueryData<Log[]>(['logs', id], (old) =>
          Array.from(
            new Map(
              [...(old || []), ...msg.logs].map((l: Log) => [l.id, l]),
            ).values(),
          )
            .sort((a, b) => a.id - b.id)
            .slice(-300),
        )
    }
    return () => {
      active = false
      ws.close()
    }
  }, [id, client])
  const change = useMutation({
    mutationFn: (action: Action) => taskApi.action(id, action),
    onSuccess: (r) => {
      setReset(false)
      client.setQueryData(['task', id], r.data)
      void client.invalidateQueries({ queryKey: ['board'] })
    },
  })
  const login = useMutation({
    mutationFn: (shard: TaskRecord['shards'][number]) =>
      task.data?.platform === 'xhs' && task.data?.purpose === 'crawl'
        ? api.post<TaskRecord>(`/tasks/${id}/shards/${shard.shard_id}/reauth`)
        : accountApi.login(shard.account_id!),
    onSuccess: (r, shard) => {
      if (r.data.task_id !== id) {
        client.setQueryData(['task', r.data.task_id], r.data)
        setSession({ id: r.data.task_id, name: accounts.find(a => a.account_id === shard.account_id)?.name || '当前账号' })
        return
      }
      client.setQueryData(['task', id], r.data)
      void client.invalidateQueries({ queryKey: ['board'] })
      void client.invalidateQueries({ queryKey: ['accounts'] })
    },
  })
  const verification = useMutation({
    mutationFn: (shardId: string) => api.post<TaskRecord>(`/tasks/${id}/shards/${shardId}/verification`),
    onSuccess: (r) => {
      client.setQueryData(['task', id], r.data)
      void client.invalidateQueries({ queryKey: ['board'] })
    },
  })
  const openVerification = (shardId: string) => {
    setLoginShard(null)
    setVerificationShard(shardId)
    const shard = task.data?.shards.find((s) => s.shard_id === shardId)
    if (!liveVerificationPhases.includes(shard?.verification?.phase || '')) verification.mutate(shardId)
  }
  useEffect(() => {
    const pending = task.data?.shards.find((s) => ['awaiting_human', 'awaiting_access', 'ready'].includes(s.verification?.phase || ''))
    const event = pending?.verification?.event_id || pending?.verification?.session_id
    if (pending && event && !shownVerification.current.has(event)) {
      shownVerification.current.add(event)
      setVerificationShard(pending.shard_id)
    }
  }, [task.data])
  if (!task.data)
    return (
      <p className="empty">
        {task.error ? errorText(task.error) : '正在读取任务…'}
      </p>
    )
  const t = task.data,
    live = t.shards.some((s) => s.worker_id)
  const authShard = t.shards.find((s) => s.shard_id === loginShard)
  const browserShard = t.shards.find((s) => s.shard_id === verificationShard)
  const executed = t.shards.filter((s) => s.attempts > 0).length
  const quotaSkipped = t.shards.filter((s) => s.skip_reason === 'content_limit').length
  const sharedAccount = t.account_ids.length === 1
    ? accounts.find((a) => a.account_id === t.account_ids[0])?.name || '任务所选账号'
    : null
  return (
    <div className="task-detail">
      {t.platform === 'dy' && <DouyinPC />}
      {session && <AccountSession {...session} onClose={() => setSession(undefined)} />}
      {browserShard && (
        <BrowserVerification task={t} shard={browserShard} preparing={verification.isPending}
          openingError={verification.error ? errorText(verification.error) : ''}
          onClose={() => setVerificationShard(null)} />
      )}
      {authShard && (
        <Modal title={authShard.reauth_verified_at ? '登录与采集状态' : '重新扫码登录'} onClose={() => setLoginShard(null)}>
          <p>{accounts.find((a) => a.account_id === authShard.account_id)?.name || '当前任务账号'}</p>
          {login.error ? (
            <p role="alert">{errorText(login.error)}</p>
          ) : login.isPending || authShard.status === 'queued' ? (
            <p>正在准备登录会话，二维码将在这里显示。</p>
          ) : authShard.reauth_requested && authShard.worker_id ? (
            <>
              <LoginQR task={id} shard={authShard.shard_id} />
              <p>在手机上确认登录后，当前任务会自动继续采集。</p>
            </>
          ) : !authShard.reauth_requested && ['running', 'completed'].includes(authShard.status) ? (
            <p role="status">登录已验证，任务已继续采集。</p>
          ) : (
            <>
              {authShard.reauth_verified_at && (
                <p role="status">扫码登录已确认。后续采集已中断，请处理下方平台提示。</p>
              )}
              <p role="alert">{authShard.last_error || t.last_error || '登录会话已结束，可重新扫码。'}</p>
              {t.status === 'failed' && (
                <button onClick={() => change.mutate('retry')} disabled={change.isPending || live}>处理完成后重试</button>
              )}
              {t.platform === 'xhs' && ['failed', 'awaiting_login'].includes(t.status) && !live && (
                <button onClick={() => openVerification(authShard.shard_id)}>打开安全验证</button>
              )}
              {change.error && <p role="alert">{errorText(change.error)}</p>}
              {t.status === 'awaiting_login' && (
                <button onClick={() => login.mutate(authShard)} disabled={login.isPending}>重新获取二维码</button>
              )}
            </>
          )}
        </Modal>
      )}
      <div className="task-heading">
        <div>
          <h2>{t.name}</h2>
          <small>{t.task_id}</small>
        </div>
        <span className={'state ' + t.status}>{verificationLabels[t.shards.find((s) => s.verification?.requested || s.verification?.phase === 'cooling_down')?.verification?.phase || ''] || labels[t.status]}</span>
      </div>
      <div className="metrics detail-metrics">
        {[
          ['已采集内容', `${t.content_count.toLocaleString()} 条`],
          ['已采集评论', `${t.comment_count.toLocaleString()} 条`],
          [
            '累计数据量',
            `${(t.content_count + t.comment_count).toLocaleString()} 条`,
          ],
          [
            '当前保留数据',
            `${(t.stored_content_count + t.stored_comment_count).toLocaleString()} 条`,
          ],
        ].map(([k, v]) => (
          <div key={k}>
            <span>{k}</span>
            <b>{v}</b>
          </div>
        ))}
      </div>
      <p className="muted collection-summary">
        当前保留 {t.stored_content_count.toLocaleString()} 条内容、
        {t.stored_comment_count.toLocaleString()} 条评论。 内容上限{' '}
        {t.total_quota ?? '不限'}，评论上限 {t.total_comment_quota ?? '不限'}。
        累计采集量按任务去重统计，删除记录后仍计入已使用配额。
      </p>
      {t.risk_blocked && <p className="notice" role="alert">账号风险待处理 · {t.risk_events.map(event => event.reason).join(' · ')}</p>}
      {!t.risk_blocked && t.source_block && <p className="notice" role="alert">{t.source_block}</p>}
      {['xhs', 'dy', 'wb'].includes(t.platform) && <TaskUsage task={t} />}
      {t.crawler_type === 'search' && <KeywordChanges task={t} />}
      <ScheduleControl task={t} />
      <div className="task-actions">
        <SwitchAccount task={t} onOpen={onSwitch} />
        {t.purpose === 'crawl' && (
          <button
            disabled={!canDelete(t) || change.isPending || (!!t.run_number && !t.account_ids.length)}
            title={
              t.run_number && !t.account_ids.length ? '请先选择账号以保留采集进度' : !canDelete(t)
                ? '暂停或停止任务并等待分片退出后可编辑'
                : '编辑任务配置'
            }
            onClick={() => onEdit(t)}
          >
            <Pencil size={15} />
            编辑配置
          </button>
        )}
        {Object.entries(actions)
          .filter(
            ([a, [, states]]) =>
              states.includes(t.status) &&
              !(live && ['retry', 'reset', 'resume', 'run'].includes(a)) &&
              !(a === 'stop' && t.status === 'completed' && !t.next_run_at) &&
              !(a === 'run' && t.purpose !== 'crawl'),
          )
          .map(([a, [label]]) => (
            <button
              className={['start', 'resume'].includes(a) ? 'primary' : ''}
              key={a}
              disabled={change.isPending || (t.risk_blocked && a === 'reset') ||
                (['start', 'run'].includes(a) && !!t.earliest_run_at && Date.parse(t.earliest_run_at) > Date.now()) ||
                (!!(t.source_block || t.risk_blocked) && ['start', 'resume', 'retry', 'run'].includes(a))}
              onClick={() =>
                a === 'reset' ? setReset(true) : change.mutate(a as Action)
              }
            >
              {t.schedule_mode !== 'manual' && (a === 'start' || (a === 'run' && t.status === 'completed')) ? '立即运行' : label}
            </button>
          ))}
        {t.purpose === 'crawl' && (
          <button onClick={() => viewResults(t)}>
            <Database size={15} />
            查看任务数据
          </button>
        )}
        <button
          className="danger-text"
          disabled={!canDelete(t)}
          onClick={() => onDelete(t)}
        >
          <Trash2 size={15} />
          删除任务
        </button>
      </div>
      {(change.error || login.error) && (
        <p role="alert">{errorText(change.error || login.error)}</p>
      )}
      {login.isSuccess && t.status === 'queued' && (
        <p className="notice">正在准备登录会话，Worker 就绪后将在下方显示二维码。</p>
      )}
      {t.last_error && <p role="alert">{t.last_error}</p>}
      <details className="config-summary">
        <summary>任务配置</summary>
        <dl>
          {t.crawler_type !== 'search' && <div><dt>目标</dt><dd>{t.targets.join('、')}</dd></div>}
          <div>
            <dt>发布时间</dt>
            <dd>
              {t.filters.published_within
                ? publishWindows[String(t.filters.published_within)]
                : t.filters.date_from || t.filters.date_to
                  ? `${String(t.filters.date_from || '不限')} 至 ${String(t.filters.date_to || '不限')}`
                  : publishWindows[String(t.filters.time_range)] || '不限时间'}
              {!!t.filters.published_within && t.started_at && (
                <small>
                  第 {t.run_number} 轮启动时间{' '}
                  {new Date(t.started_at).toLocaleString('zh-CN', {
                    hour12: false,
                    timeZone: 'Asia/Shanghai',
                  })}
                  <br />
                  当轮范围{' '}
                  {new Date(new Date(t.started_at).getTime() - Number(t.filters.published_within) * 86400000).toLocaleString('zh-CN', { hour12: false, timeZone: 'Asia/Shanghai' })}
                  {' 至 '}{new Date(t.started_at).toLocaleString('zh-CN', { hour12: false, timeZone: 'Asia/Shanghai' })}
                </small>
              )}
              {!!t.filters.published_within && <small>每轮按实际启动时间更新范围</small>}
            </dd>
          </div>
          <div><dt>运行计划</dt><dd>{scheduleLabel(t)}</dd></div>
          {['xhs', 'dy', 'wb'].includes(t.platform) && <div>
            <dt>本轮业务请求</dt>
            <dd>{t.started_at ? t.statistics_complete ? `${t.requests_used} 次` : '未完整统计' : '待启动'} · 上限 {t.request_budget ?? '不限'}
              <small>最小请求间隔 {t.effective_request_interval ?? t.storage.request_interval} 秒</small>
              <small>无关过滤{t.storage.exclude_irrelevant ? '开启 · 有效期 7 天' : '关闭'}
                {t.platform === 'xhs' && ` · 地点补查${t.storage.enable_metadata ? '开启' : '关闭'}`}</small>
              {t.storage.enable_comments && <small>每帖每轮评论上限 {t.storage.comment_per_post ?? '沿用任务上限'}</small>}
              {t.platform === 'xhs' && <small>详情去重复用 · {t.storage.savings_mode === 'apply' ? '开启' : '先观察'}</small>}
              {t.last_page_at && <small>最近成功分页 {new Date(t.last_page_at).toLocaleString('zh-CN', { hour12: false, timeZone: 'Asia/Shanghai' })}</small>}
              {t.authorization_until && <small>授权截止 {new Date(t.authorization_until).toLocaleString('zh-CN', { hour12: false, timeZone: 'Asia/Shanghai' })}（北京时间）</small>}
            </dd>
          </div>}
          <div>
            <dt>城市 / 地点</dt>
            <dd>{String(t.filters.city || '不限')}</dd>
          </div>
          <div>
            <dt>恢复策略</dt>
            <dd>{t.recovery_policy === 'auto' ? '自动恢复' : '手动恢复'}</dd>
          </div>
        </dl>
      </details>
      <div className="task-heading">
        <h3>分片采集统计</h3>
        <small>已执行 {executed} / {t.shards.filter(s => s.skip_reason !== 'rotation').length} 个分片</small>
      </div>
      {sharedAccount && (
        <p className="muted shard-account">
          当前采集账号为「{sharedAccount}」。已完成分片显示实际采集账号。
        </p>
      )}
      {quotaSkipped > 0 && (
        <p className="notice shard-quota-notice">
          任务已达到 {t.total_quota} 条内容上限，{quotaSkipped} 个分片尚未执行，因额度用尽已跳过。
        </p>
      )}
      <p className="muted shard-statistics-note">
        按任务内首次采集的分片归属统计，同一内容或评论只计入一个分片。下表统计当前保留数据，删除记录后相应减少。
      </p>
      <div className="shard-table-scroll">
        <table className="shard-table">
          <thead>
            <tr>
              <th scope="col">关键词 / 目标</th>
              <th scope="col">执行情况</th>
              <th scope="col" className="shard-count">去重内容</th>
              <th scope="col" className="shard-count">去重评论</th>
              <th scope="col">采集账号</th>
            </tr>
          </thead>
          <tbody>
            {t.shards.map((s) => (
              <tr key={s.shard_id}>
                <th scope="row">{s.target}</th>
                <td>
                  <span className={'state ' + s.status}>
                    {verificationLabels[s.verification?.phase || ''] || (s.status === 'skipped' ? '未执行' : labels[s.status] || s.status)}
                  </span>
                  {s.skip_reason ? (
                    <small>{s.skip_reason === 'rotation' ? '本轮未选中' : s.skip_reason === 'content_limit' ? '任务已达内容上限' : '无执行记录'}</small>
                  ) : s.attempts > 0 ? (
                    <small>第 {s.current_page} 页 · 执行 {s.attempts} 次</small>
                  ) : (
                    <small>尚未执行</small>
                  )}
                  {s.last_error && <small className="danger-text">{s.last_error}</small>}
                  {s.status === 'queued' && s.next_run_at && <small>最早执行时间 {new Date(s.next_run_at).toLocaleString('zh-CN', { hour12: false, timeZone: 'Asia/Shanghai' })}（北京时间）</small>}
                </td>
                <td className="shard-count">{s.stored_content_count.toLocaleString()}</td>
                <td className="shard-count">{s.stored_comment_count.toLocaleString()}</td>
                <td>
                  {s.account_id
                    ? accounts.find((a) => a.account_id === s.account_id)?.name || '历史账号'
                    : !t.account_ids.length ? '待选账号' : sharedAccount ? '共用任务账号' : '使用任务账号池'}
                  {s.reauth_verified_at && (
                    <small>上次扫码确认 {new Date(s.reauth_verified_at).toLocaleString('zh-CN', { hour12: false })}</small>
                  )}
                  {['xhs', 'dy', 'wb'].includes(t.platform) && t.purpose === 'crawl' && s.account_id && (
                    ['queued', ...liveVerificationPhases].includes(s.verification?.phase || '') ||
                    (!live && !t.risk_blocked && t.account_ids.includes(s.account_id) && ['failed', 'paused', 'interrupted', 'awaiting_login'].includes(s.status))
                  ) && <button disabled={verification.isPending} onClick={() => openVerification(s.shard_id)}>打开安全验证</button>}
                  {s.status === 'awaiting_login' && !liveVerificationPhases.includes(s.verification?.phase || '') &&
                    (s.worker_id ? (
                      <LoginQR task={id} shard={s.shard_id} />
                    ) : (
                      s.account_id && (
                        <button
                          disabled={login.isPending}
                          onClick={() => {
                            if (t.platform === 'xhs' && t.purpose === 'crawl') setLoginShard(s.shard_id)
                            login.mutate(s)
                          }}
                        >
                          重新扫码并继续
                        </button>
                      )
                    ))}
                </td>
              </tr>
            ))}
            {(t.unassigned_stored_content_count > 0 || t.unassigned_stored_comment_count > 0) && (
              <tr>
                <th scope="row">历史配置或未归属分片</th>
                <td><small>保留原有数据归属</small></td>
                <td className="shard-count">{t.unassigned_stored_content_count.toLocaleString()}</td>
                <td className="shard-count">{t.unassigned_stored_comment_count.toLocaleString()}</td>
                <td>—</td>
              </tr>
            )}
          </tbody>
          <tfoot>
            <tr>
              <th scope="row" colSpan={2}>当前保留合计</th>
              <td className="shard-count">{t.stored_content_count.toLocaleString()}</td>
              <td className="shard-count">{t.stored_comment_count.toLocaleString()}</td>
              <td />
            </tr>
          </tfoot>
        </table>
      </div>
      <div className="task-heading">
        <h3>运行日志</h3>
        <small>最近 300 条 · 实时更新</small>
      </div>
      {logs.error && <p role="alert">{errorText(logs.error)}</p>}
      <div className="task-log">
        {logs.data?.map((l) => (
          <p key={l.id} className={l.level}>
            <time>{new Date(l.created_at).toLocaleTimeString()}</time>
            <span>{l.message}</span>
          </p>
        ))}
        {!logs.data?.length && '暂无日志'}
      </div>
      {reset && (
        <Modal title="从头开始" onClose={() => setReset(false)}>
          <p>
            将清空本任务的进度和数据关联，返回草稿。历史平台记录可在全部数据中查询。
          </p>
          <footer className="form-footer">
            <button onClick={() => setReset(false)}>取消</button>
            <button
              className="primary"
              disabled={change.isPending}
              onClick={() => change.mutate('reset')}
            >
              确认重置
            </button>
          </footer>
          {change.error && <p role="alert">{errorText(change.error)}</p>}
        </Modal>
      )}
    </div>
  )
}
export function TaskDashboard() {
  const client = useQueryClient()
  const pc = useDouyinPC()
  const [tab, setActiveTab] = useState(() => location.hash === '#accounts' ? 2 : location.hash === '#workers' ? 4 : 0),
    [creating, setCreating] = useState(false),
    [selected, setSelected] = useState(''),
    [offset, setOffset] = useState(0)
  const [status, setStatus] = useState(''),
    [platform, setPlatform] = useState(''),
    [keyword, setKeyword] = useState('')
  const [resultTask, setResultTask] = useState<TaskRecord>(),
    [deleting, setDeleting] = useState<TaskRecord>()
  const [editing, setEditing] = useState<TaskRecord>()
  const [switching, setSwitching] = useState<TaskRecord>()
  const tasks = useQuery({
    queryKey: ['board', offset, status, platform, keyword],
    queryFn: async () =>
      (
        await taskApi.list({
          purpose: 'crawl',
          limit: 20,
          offset,
          status: status || undefined,
          platform: platform || undefined,
          keyword: keyword || undefined,
        })
      ).data,
    refetchInterval: 5000,
  })
  const overview = useQuery({
    queryKey: ['overview'],
    queryFn: async () =>
      (
        await api.get<{
          total: number
          running: number
          completed: number
          attention: number
        }>('/tasks/summary', { params: { purpose: 'crawl' } })
      ).data,
    refetchInterval: 5000,
  })
  const health = useQuery({
    queryKey: ['health'],
    queryFn: async () => (await api.get('/health')).data,
    refetchInterval: 5000,
  })
  const accounts = useQuery({
    queryKey: ['accounts'],
    queryFn: async () => (await accountApi.list()).data,
    refetchInterval: query => query.state.data?.some(a => a.cleanup_action && !a.cleanup_error) ? 1200 : 8000,
  })
  const pools = useQuery({
    queryKey: ['pools'],
    queryFn: async () => (await proxyPoolApi.list()).data,
    refetchInterval: 10000,
  })
  const caps = useQuery({
    queryKey: ['capabilities'],
    queryFn: async () => (await taskApi.capabilities()).data,
    staleTime: Infinity,
  })
  const list = tasks.data?.items || [],
    accountList = accounts.data || [],
    poolList = pools.data || [],
    platforms = caps.data || []
  function setTab(index: number) {
    const hash = index === 4 ? '#workers' : index === 2 ? '#accounts' : ''
    history.replaceState(history.state, '', location.pathname + location.search + hash)
    setActiveTab(index)
  }
  function openTask(id: string) {
    setEditing(undefined)
    setTab(0)
    setSelected(id)
    setCreating(false)
    void client.invalidateQueries({ queryKey: ['board'] })
    void client.invalidateQueries({ queryKey: ['accounts'] })
  }
  function viewResults(t: TaskRecord) {
    setResultTask(t)
    setSelected('')
    setTab(1)
  }
  const error = tab === 4 ? null : caps.error || (tab === 2 ? accounts.error : tab === 3 ? pools.error :
    tasks.error || accounts.error || pools.error || overview.error)
  return (
    <div className="admin-shell admin-ui">
      <aside className="admin-sidebar">
        <a
          className="brand"
          href="#"
          onClick={(e) => {
            e.preventDefault()
            setTab(0)
          }}
        >
          <img className="brand-mark" src={glimmerLogo} alt="" />
          <span>
            Glimmer<small>给所需之人带来希望的微光</small>
          </span>
        </a>
        <div className="nav-label">工作空间</div>
        <nav aria-label="主导航">
          {navigation.map((n, i) => (
            <button
              key={n.name}
              aria-current={i === tab ? 'page' : undefined}
              onClick={() => {
                setTab(i)
                if (i === 1) setResultTask(undefined)
              }}
            >
              <n.icon size={19} />
              {n.name}
              {i === 0 && overview.data && (
                <span className="nav-count">{overview.data.total}</span>
              )}
            </button>
          ))}
        </nav>
        <div className="sidebar-bottom">
          <div>
            <Server size={17} />
            <span>
              运行环境
              <small>
                {health.data?.database === 'mysql'
                  ? 'MySQL · ECS'
                  : '本地开发环境'}
              </small>
            </span>
          </div>
        </div>
      </aside>
      <div className="admin-workspace">
        <header className="admin-topbar">
          <div>
            工作空间 <ChevronRight size={14} />
            <strong>{navigation[tab].name}</strong>
          </div>
          <button
            className={
              'connection ' +
              (health.isError || health.data?.workers === 0 ? 'offline' : '')
            }
            onClick={() => setTab(4)}
            title="查看 Worker 详情与操作"
          >
            <i />
            {health.isError
              ? '连接异常'
              : health.data
                ? `ECS ${health.data.workers} 在线 · PC ${pc.isError ? '状态未知' : pc.data ? pcLabels[pc.data.state] : '连接中'}`
                : '正在连接'}
            <ChevronRight size={14} />
          </button>
        </header>
        <main className="admin-main">
          <div className="page-heading">
            <div>
              <h1>{navigation[tab].name}</h1>
              <p>{navigation[tab].subtitle}</p>
            </div>
            {tab === 0 && (
              <button
                className="primary"
                disabled={!platforms.length}
                onClick={() => setCreating(true)}
              >
                <Plus size={18} />
                新建任务
              </button>
            )}
          </div>
          {error && (
            <p role="alert">
              {errorText(error)}{' '}
              <button onClick={() => void client.invalidateQueries()}>
                重试
              </button>
            </p>
          )}
          {tab === 0 && (
            <>
              <div className="metrics overview">
                {[
                  { title: '全部任务', key: 'total', icon: ListChecks },
                  { title: '运行与排队', key: 'running', icon: Activity },
                  { title: '已完成', key: 'completed', icon: CheckCircle2 },
                  { title: '待处理', key: 'attention', icon: ShieldCheck },
                ].map((metric, i) => (
                  <div key={metric.key}>
                    <span>
                      {metric.title}
                      <metric.icon size={19} />
                    </span>
                    <b>
                      {overview.data
                        ? overview.data[
                            metric.key as keyof typeof overview.data
                          ]
                        : '—'}
                    </b>
                    <small>
                      {
                        [
                          '未归档的采集任务',
                          '正在采集或等待 Worker',
                          '达到配额或完成全部目标',
                          '登录、异常暂停、失败或中断',
                        ][i]
                      }
                    </small>
                  </div>
                ))}
              </div>
              <Diagnostics openTask={openTask} openAccounts={() => setTab(2)} />
              <section className="task-panel task-table-panel">
                <div className="table-toolbar">
                  <div className="search-input">
                    <Search size={17} />
                    <input
                      aria-label="搜索任务"
                      placeholder="搜索任务名称"
                      value={keyword}
                      onChange={(e) => {
                        setKeyword(e.target.value)
                        setOffset(0)
                      }}
                    />
                  </div>
                  <select
                    aria-label="筛选平台"
                    value={platform}
                    onChange={(e) => {
                      setPlatform(e.target.value)
                      setOffset(0)
                    }}
                  >
                    <option value="">全部平台</option>
                    {platforms.map((c) => (
                      <option key={c.platform} value={c.platform}>
                        {c.label}
                      </option>
                    ))}
                  </select>
                  <select
                    aria-label="筛选状态"
                    value={status}
                    onChange={(e) => {
                      setStatus(e.target.value)
                      setOffset(0)
                    }}
                  >
                    <option value="">全部状态</option>
                    {Object.entries(labels).map(([v, l]) => (
                      <option key={v} value={v}>
                        {l}
                      </option>
                    ))}
                  </select>
                  <button
                    className="icon-button"
                    aria-label="刷新任务"
                    onClick={() => {
                      void tasks.refetch()
                      void overview.refetch()
                    }}
                  >
                    <RefreshCw size={17} />
                  </button>
                </div>
                <div className="table-scroll">
                  <table className="admin-table">
                    <thead>
                      <tr>
                        <th>任务名称 / 目标</th>
                        <th>平台 / 类型</th>
                        <th>状态</th>
                        <th>已采集内容</th>
                        <th>已采集评论</th>
                        <th>数据量</th>
                        <th>运行计划 / 下次运行</th>
                        <th>最近更新</th>
                        <th>操作</th>
                      </tr>
                    </thead>
                    <tbody>
                      {list.map((t) => (
                        <tr key={t.task_id}>
                          <td>
                            <button
                              className="text-button task-name"
                              onClick={() => setSelected(t.task_id)}
                            >
                              {t.name}
                            </button>
                            <small
                              className="cell-secondary"
                              title={t.last_error || t.source_block || t.targets.join('、')}
                            >
                              {t.last_error || t.source_block ||
                                t.current_target ||
                                t.targets.join('、')}
                            </small>
                          </td>
                          <td>
                            {platforms.find((c) => c.platform === t.platform)
                              ?.label || t.platform}
                            <small className="cell-secondary">
                              {modeLabels[t.crawler_type]}
                            </small>
                            <small className="cell-secondary">
                              {t.account_ids.map(id => accountList.find(a => a.account_id === id)?.name).filter(Boolean).join('、') || '待选账号'}
                            </small>
                          </td>
                          <td>
                            <span className={'state ' + t.status}>
                              {verificationLabels[t.shards.find((s) => s.verification?.requested || s.verification?.phase === 'cooling_down')?.verification?.phase || ''] || labels[t.status]}
                            </span>
                          </td>
                          <td>
                            <div className="progress-label">
                              {t.content_count}
                              <small>/ {t.total_quota ?? '不限'}</small>
                            </div>
                            {t.total_quota != null && (
                              <div className="progress-track">
                                <span
                                  style={{
                                    width: `${Math.min(100, (t.content_count / t.total_quota) * 100)}%`,
                                  }}
                                />
                              </div>
                            )}
                            <small className="cell-secondary">
                              已执行{' '}
                              {
                                t.shards.filter((s) => s.attempts > 0)
                                  .length
                              }
                              /{t.shards.filter(s => s.skip_reason !== 'rotation').length} 分片
                              {t.shards.some((s) => s.status === 'skipped' && s.skip_reason !== 'rotation') && (
                                <> · 跳过 {t.shards.filter((s) => s.status === 'skipped' && s.skip_reason !== 'rotation').length}</>
                              )}
                              {' '}· 重试 {t.retry_count}
                            </small>
                          </td>
                          <td className="number-cell">
                            {t.comment_count.toLocaleString()}
                          </td>
                          <td>
                            <button
                              className="text-button"
                              onClick={() => viewResults(t)}
                            >
                              {(
                                t.content_count + t.comment_count
                              ).toLocaleString()}{' '}
                              条
                            </button>
                            <small className="cell-secondary">
                              当前保留{' '}
                              {(
                                t.stored_content_count + t.stored_comment_count
                              ).toLocaleString()}{' '}
                              条
                            </small>
                          </td>
                          <td className="schedule-cell">{scheduleLabel(t)}<small className="cell-secondary">{nextRun(t)}</small></td>
                          <td>
                            <small>
                              {new Date(t.updated_at).toLocaleDateString(
                                'zh-CN',
                              )}
                            </small>
                            <small className="cell-secondary">
                              {new Date(t.updated_at).toLocaleTimeString(
                                'zh-CN',
                              )}
                            </small>
                          </td>
                          <td>
                            <div className="row-actions">
                              <SwitchAccount task={t} onOpen={setSwitching} />
                              <button
                                className="text-button"
                                onClick={() => setSelected(t.task_id)}
                              >
                                管理
                                <ArrowUpRight size={13} />
                              </button>
                              {t.purpose === 'crawl' && (
                                <button
                                  className="text-button"
                                  onClick={() => viewResults(t)}
                                >
                                  数据
                                </button>
                              )}
                              <button
                                className="icon-button danger-text"
                                aria-label={'删除任务 ' + t.name}
                                title={
                                  canDelete(t) ? '删除任务' : '请先停止任务'
                                }
                                disabled={!canDelete(t)}
                                onClick={() => setDeleting(t)}
                              >
                                <Trash2 size={15} />
                              </button>
                            </div>
                          </td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
                {!list.length && (
                  <div className="empty">
                    <ListChecks size={32} />
                    <h3>
                      {tasks.isLoading ? '正在加载任务' : '暂无符合条件的任务'}
                    </h3>
                    <p>可调整筛选条件，或创建新的采集任务。</p>
                  </div>
                )}
                <footer className="pagination">
                  <span>共 {tasks.data?.total || 0} 个任务</span>
                  <div>
                    <button
                      aria-label="上一页"
                      disabled={!offset}
                      onClick={() => setOffset(Math.max(0, offset - 20))}
                    >
                      <ChevronLeft size={16} />
                    </button>
                    <span>
                      {offset / 20 + 1} /{' '}
                      {Math.max(1, Math.ceil((tasks.data?.total || 0) / 20))}
                    </span>
                    <button
                      aria-label="下一页"
                      disabled={offset + 20 >= (tasks.data?.total || 0)}
                      onClick={() => setOffset(offset + 20)}
                    >
                      <ChevronRight size={16} />
                    </button>
                  </div>
                </footer>
              </section>
            </>
          )}
          {tab === 1 && (
            <Suspense fallback={<div className="empty">正在加载数据管理…</div>}>
              <Results
                key={resultTask?.task_id || 'all'}
                tasks={list}
                accounts={accountList}
                caps={platforms}
                initialTask={resultTask}
              />
            </Suspense>
          )}
          {tab === 2 && (
            <Accounts accounts={accountList} caps={platforms} />
          )}
          {tab === 3 && <Pools pools={poolList} />}
          {tab === 4 && <Workers openTask={openTask} />}
        </main>
      </div>
      {(creating || editing) && (
        <Modal
          title={editing ? '编辑采集任务' : '新建采集任务'}
          wide
          onClose={() => {
            setCreating(false)
            setEditing(undefined)
          }}
        >
          <TaskForm
            key={editing?.task_id || 'new'}
            initial={editing}
            caps={platforms}
            accounts={accountList}
            pools={poolList}
            onSave={openTask}
            onClose={() => {
              setCreating(false)
              setEditing(undefined)
            }}
          />
        </Modal>
      )}
      {selected && (
        <Modal title="任务详情" wide onClose={() => setSelected('')}>
          <Detail
            key={selected}
            id={selected}
            accounts={accountList}
            viewResults={viewResults}
            onSwitch={setSwitching}
            onEdit={(t) => {
              setSelected('')
              setEditing(t)
            }}
            onDelete={(t) => {
              setSelected('')
              setDeleting(t)
            }}
          />
        </Modal>
      )}
      {switching && (
        <SwitchDialog
          task={switching}
          onClose={() => setSwitching(undefined)}
          openAccounts={() => {
            setSwitching(undefined)
            setSelected('')
            setTab(2)
          }}
        />
      )}
      {deleting && (
        <DeleteTask
          task={deleting}
          onClose={() => setDeleting(undefined)}
          onDone={() => {
            setDeleting(undefined)
            setSelected('')
          }}
        />
      )}
    </div>
  )
}
