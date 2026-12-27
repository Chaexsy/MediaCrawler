import { useState } from 'react'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { FolderSync, ChevronDown } from 'lucide-react'
import { toast } from 'sonner'
import api from '@/lib/api'
import { controllerId } from './useVerificationControl'
import { errorText } from './TaskForm'
import { Modal } from './Modal'

type Run = {
  batch: string; status: string; mode: string; start: string | null; end: string | null
  started_at: string; finished_at: string; seconds: number; total: number
  stats: Record<string, number>; errors: string[]
}
type Device = {
  enabled: boolean; online: boolean; version: number; last_heartbeat: string; next_run_at: string
  directories: Record<string, boolean>; last: Run | null; current: Run | null; scanning: string
}

const path = '/workers/workbuddy-pc'
const names: Record<string, string> = { xhs: '小红书', dy: '抖音', wb: '微博' }
const labels: Record<string, string> = { queued: '等待同步', running: '同步中', done: '已完成', partial: '需检查' }
const channels: Record<string, string> = { glimmer: 'Glimmer', workbuddy: 'Workbuddy', both: 'Glimmer、Workbuddy' }
const metrics: Record<string, string> = {
  scanned: '扫描', new: '全库新增', linked: '新增来源', updated: '更新', skipped: '重复跳过',
  images: '新增图片', videos: '新增视频', reused: '媒体复用', missing: '待补媒体', review: '待检查', failed: '失败',
}

function time(value?: string) {
  return value ? new Date(value).toLocaleString('zh-CN', { hour12: false, timeZone: 'Asia/Shanghai' }) : '—'
}

export function WorkbuddyWorker() {
  const [open, setOpen] = useState(false)
  const [range, setRange] = useState(false)
  const [offset, setOffset] = useState(0)
  const cache = useQueryClient()
  const status = useQuery({ queryKey: ['workbuddy'], refetchInterval: 5000,
    queryFn: async () => (await api.get<Device>(path + '/status')).data })
  const history = useQuery({ queryKey: ['workbuddy', 'runs', offset], enabled: open, refetchInterval: 5000,
    queryFn: async () => (await api.get<{ items: Run[]; more: boolean }>(path + '/runs', { params: { offset, limit: 10 } })).data })
  const pc = status.data
  const command = useMutation({
    mutationFn: async ({ action, dates }: { action: string; dates?: FormData }) => {
      const control = action === 'start' || action === 'stop'
      const args = control ? { action, expected_version: pc?.version } : dates ? Object.fromEntries(dates) : {}
      return (await api.post<Device>(path + (control ? '/control' : '/sync'), { request_id: controllerId(), ...args })).data
    },
    onSuccess: (result) => {
      cache.setQueryData(['workbuddy'], result)
      void cache.invalidateQueries({ queryKey: ['workbuddy'] })
      setRange(false)
      setOffset(0)
      toast.success(result.enabled ? 'Workbuddy 同步计划已更新' : '已停止自动导入，进度已保存')
    },
    onError: (e) => toast.error(errorText(e)),
  })
  const busy = !!pc?.current && pc.enabled
  const disabled = !pc?.online || status.isError || command.isPending
  const state = status.isError ? '读取失败' : !pc ? '连接中' : !pc.online ? '离线' : !pc.enabled ? '已停止'
    : pc.current ? labels[pc.current.status] : pc.last?.status === 'partial' ? '需检查' : '等待同步'
  return <>
    <tr>
      <td><strong><FolderSync size={16} />Workbuddy 线索导入</strong><small className="cell-secondary">每小时同步</small></td>
      <td>本地 PC</td>
      <td><span className={'state ' + (disabled || !pc?.enabled ? 'stopped' : busy ? 'running' : state === '需检查' ? 'paused' : 'completed')}>{state}</span></td>
      <td>{busy && pc?.current ? pc.scanning || `已扫描 ${pc.current.stats.scanned || 0} / ${pc.current.total}` : pc?.enabled ? `下次 ${time(pc.next_run_at)}` : '—'}</td>
      <td>{time(pc?.last_heartbeat)}</td>
      <td><div className="row-actions">
        <button disabled={disabled || !pc?.enabled || busy} onClick={() => command.mutate({ action: 'sync' })}>立即同步</button>
        <button disabled={disabled || !pc?.enabled} onClick={() => setRange(true)}>补扫</button>
        <button disabled={disabled} onClick={() => command.mutate({ action: pc?.enabled ? 'stop' : 'start' })}>{pc?.enabled ? '停止' : '启动'}</button>
        <button className="text-button" aria-expanded={open} onClick={() => setOpen(!open)}>详情 <ChevronDown size={14} /></button>
      </div></td>
    </tr>
    {open && <tr className="worker-expanded"><td colSpan={6}>
      <dl className="worker-meta">
        <div><dt>目录状态</dt><dd>{Object.entries(names).map(([key, label]) => `${label} ${pc?.directories[key] ? '正常' : '未就绪'}`).join(' · ')}</dd></div>
        <div><dt>上次完成</dt><dd>{time(pc?.last?.finished_at)}</dd></div>
        <div><dt>下次自动同步（北京时间）</dt><dd>{time(pc?.next_run_at)}</dd></div>
      </dl>
      {history.isError && <p role="alert">{errorText(history.error)}</p>}
      {history.data?.items.map((run, i) => <details className="workbuddy-log" key={run.batch} open={i === 0}>
        <summary>{time(run.started_at)} · {run.start ? `${run.start} 至 ${run.end} 补扫` : run.mode === 'hourly' ? '每小时同步' : '手动同步'} · {labels[run.status]} · 新增 {run.stats.new || 0} 条 · {run.seconds} 秒</summary>
        <div>{Object.entries(metrics).map(([key, label]) => <span key={key}>{label} {run.stats[key] || 0}</span>)}</div>
        {run.errors.map(reason => <p key={reason}>{reason}</p>)}
      </details>)}
      {history.data && (offset > 0 || history.data.more) && <div className="row-actions">
        <button disabled={!offset} onClick={() => setOffset(offset - 10)}>上一页</button>
        <button disabled={!history.data.more} onClick={() => setOffset(offset + 10)}>下一页</button>
      </div>}
    </td></tr>}
    {range && <Modal title="按日期补扫本地线索" onClose={() => setRange(false)}>
      <form onSubmit={e => { e.preventDefault(); command.mutate({ action: 'sync', dates: new FormData(e.currentTarget) }) }}>
        <div className="task-grid">
          <label>开始日期<input name="start" type="date" required /></label>
          <label>结束日期<input name="end" type="date" required /></label>
        </div>
        <div className="task-actions"><button type="submit" disabled={disabled}>提交补扫</button></div>
      </form>
    </Modal>}
  </>
}

type Origin = { channel: string; first_seen_at: string; last_seen_at: string; keywords: string[]; conflicts: string[] }
type Observation = { day: string; clue_id: string; fields: Record<string, string | string[]> }

export function RecordSources({ platform, id, video }: { platform: string; id: number; video: boolean }) {
  const uri = `/data/records/${platform}/${id}`
  const { data, error } = useQuery({ queryKey: ['record-sources', platform, id],
    queryFn: async () => (await api.get<{ sources: Origin[]; observations: Observation[] }>(uri + '/sources')).data })
  const fields: Record<string, string> = { title: '标题', desc: '正文', content: '正文', city: '城市', province: '省份', location: '地点' }
  return <>
    {video && <div className="workbuddy-video">
      <video controls preload="metadata" src={`/api${uri}/video`} />
      <a href={`/api${uri}/video?download=true`}>下载原视频</a>
    </div>}
    <details className="workbuddy-log">
      <summary>数据来源与发现历史 · {data?.sources.map(s => channels[s.channel]).join('、') || '查看'}</summary>
      {error && <p role="alert">{errorText(error)}</p>}
      {data?.sources.map(s => <section key={s.channel}>
        <b>{channels[s.channel]}</b> · 首次 {time(s.first_seen_at)} · 最近 {time(s.last_seen_at)}
        {!!s.keywords.length && <p>命中关键词　{s.keywords.join('、')}</p>}
        {!!s.conflicts.length && <p>来源差异待核对　{s.conflicts.map(k => fields[k] || k).join('、')}</p>}
      </section>)}
      {data?.observations.map((r, index) => <details key={index} open={index === 0}>
        <summary>{r.day} · {r.clue_id}</summary>
        <dl className="record-fields">{Object.entries(r.fields).map(([label, val]) => <div key={label}>
          <dt>{label}</dt><dd>{Array.isArray(val) ? val.join('、') : String(val)}</dd>
        </div>)}</dl>
      </details>)}
    </details>
  </>
}
