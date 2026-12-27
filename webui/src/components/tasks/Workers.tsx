import { Fragment, useState } from 'react'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import {
  ArrowUpRight,
  Pause,
  Play,
  RefreshCw,
  Server, Laptop, Activity, Inbox, ChevronDown,
  Square,
} from 'lucide-react'
import api, { workerApi, type WorkerRecord } from '@/lib/api'
import { WorkerEnvironment } from './WorkerEnvironment'
import { WorkbuddyWorker } from './Workbuddy'
import { pcLabels, useDouyinPC, type DeviceStatus } from './DouyinPC'
import { controllerId } from './useVerificationControl'
import { Modal } from './Modal'
import { errorText } from './TaskForm'
import { verificationLabels } from './verificationState'

const taskStates: Record<string, string> = {
  running: '运行中',
  awaiting_login: '等待扫码登录',
  pausing: '暂停中',
  stopping: '停止中',
  failed: '失败',
  interrupted: '已中断',
  queued: '排队中',
}
const platforms: Record<string, string> = {
  xhs: '小红书',
  dy: '抖音',
  tieba: '贴吧',
  wb: '微博',
}
function time(value: string | null) {
  return value
    ? new Date(value).toLocaleString('zh-CN', { hour12: false })
    : '暂无记录'
}
type Operation = { worker: WorkerRecord; action: 'pause' | 'stop' }

export function Workers({
  openTask,
}: {
  openTask: (id: string) => void
}) {
  const client = useQueryClient()
  const pc = useDouyinPC()
  const device = pc.data
  const [expanded, setExpanded] = useState('')
  const [stop, setStop] = useState<DeviceStatus>()
  const [history, setHistory] = useState(false)
  const [confirmation, setConfirmation] = useState<Operation>()
  const [message, setMessage] = useState('')
  const workers = useQuery({
    queryKey: ['workers', history],
    queryFn: async () => (await workerApi.list(history)).data,
    refetchInterval: 5000,
  })
  async function refresh() {
    await Promise.all([
      client.invalidateQueries({ queryKey: ['workers'] }),
      client.invalidateQueries({ queryKey: ['douyin-pc'] }),
      client.invalidateQueries({ queryKey: ['workbuddy'] }),
      client.invalidateQueries({ queryKey: ['environment'] }),
      client.invalidateQueries({ queryKey: ['health'] }),
      client.invalidateQueries({ queryKey: ['board'] }),
      client.invalidateQueries({ queryKey: ['overview'] }),
      client.invalidateQueries({ queryKey: ['task'] }),
    ])
  }
  const admission = useMutation({
    mutationFn: ({
      worker,
      accepting,
    }: {
      worker: WorkerRecord
      accepting: boolean
    }) => workerApi.setAccepting(worker.instance, accepting),
    onSuccess: (_, { accepting }) =>
      setMessage(
        accepting
          ? '已开启接单，浏览器任务还需通过环境检查。'
          : '已暂停接单，当前分片完成后将保持空闲。',
      ),
    onSettled: refresh,
  })
  const taskAction = useMutation({
    mutationFn: ({ worker, action }: Operation) =>
      workerApi.taskAction(worker.instance, worker.assignment!, action),
    onSuccess: (_, { action }) => {
      setConfirmation(undefined)
      setMessage(
        action === 'pause'
          ? '已提交暂停请求，任务正在保存进度并退出。'
          : '已提交停止请求，任务正在保存进度并退出。',
      )
    },
    onSettled: refresh,
  })
  const control = useMutation({
    mutationFn: (snapshot: DeviceStatus) => api.post('/workers/douyin-pc/control', {
      request_id: controllerId(), expected_version: snapshot.version,
      action: snapshot.desired_running ? 'stop' : 'start',
      affected_task_ids: snapshot.desired_running ? snapshot.affected.map(t => t.task_id) : [],
    }),
    onSettled: async () => { setStop(undefined); await refresh() },
  })
  const busy = admission.isPending || taskAction.isPending
  const online = workers.data?.filter(w => w.online) || []
  const available = online.filter(w => w.accepting_tasks && !w.assignment && w.browser_ready).length
  const current = device?.current
  const pcState = pc.isError ? '读取失败' : device?.state === 'online' ? '空闲' : device ? pcLabels[device.state] : '连接中'
  const metrics = [
    { title: 'ECS 在线', value: online.length, icon: Server },
    { title: 'ECS 执行中', value: online.filter(w => w.assignment).length, icon: Activity },
    { title: 'ECS 空闲可接单', value: available, icon: Inbox },
    { title: '抖音 · 本地 PC', value: pcState, icon: Laptop },
  ]
  function heartbeat(value?: string | null) {
    if (!value) return '—'
    const seconds = Math.max(0, Math.floor((Date.now() - Date.parse(value)) / 1000))
    return seconds < 60 ? `${seconds} 秒前` : time(value)
  }
  function detailButton(id: string) {
    return <button className="text-button" aria-expanded={expanded === id}
      onClick={() => setExpanded(expanded === id ? '' : id)}>详情 <ChevronDown size={14} /></button>
  }
  function taskLink(id: string, name: string) {
    return <button className="text-button" onClick={() => openTask(id)}>{name}<ArrowUpRight size={14} /></button>
  }
  const error = workers.error || admission.error || control.error || pc.error
  return <>
    <div className="metrics overview worker-overview">
      {metrics.map(m => <div key={m.title}><span>{m.title}<m.icon size={19} /></span>
        <b>{m.icon !== Laptop && !workers.data ? '—' : m.value}</b></div>)}
    </div>
    <section className="task-panel task-table-panel worker-panel">
      <div className="table-toolbar">
        <label className="worker-history"><input type="checkbox" checked={history}
          onChange={e => setHistory(e.target.checked)} />显示历史离线实例</label>
        <small>每 5 秒更新</small>
        <button onClick={() => void refresh()} disabled={workers.isFetching || pc.isFetching}>
          <RefreshCw size={15} />刷新</button>
      </div>
      {message && <p className="notice" role="status">{message}</p>}
      {error && <p role="alert">{errorText(error)}</p>}
      {device?.control_error && <p role="alert">{device.control_error}</p>}
      <div className="table-scroll"><table className="admin-table worker-list">
        <thead><tr>{['Worker', '运行位置', '状态', '当前任务', '最近心跳', '操作'].map(t => <th key={t}>{t}</th>)}</tr></thead>
        <tbody>
          {workers.data?.map((w, i) => {
            const job = w.assignment
            return <Fragment key={w.instance}>
              <tr>
                <td><strong><Server size={16} /> Worker {String(i + 1).padStart(2, '0')}</strong>
                  <small className="cell-secondary">{w.instance}</small></td>
                <td>ECS</td>
                <td><span className={'state ' + (!w.online ? 'stopped' : job ? 'running' : 'completed')}>
                  {!w.online ? '离线' : job ? '执行中' : '空闲'}</span>
                  {w.online && <small className="cell-secondary">{!w.accepting_tasks ? '已暂停接单' : w.browser_ready ? '接单已开启' : '浏览器异常'}</small>}</td>
                <td>{job ? taskLink(job.task_id, job.task_name) : '—'}</td>
                <td title={time(w.seen_at)}>{heartbeat(w.seen_at)}</td>
                <td><div className="row-actions">
                  {job && w.online && <button disabled={busy || !['running', 'awaiting_login', 'queued'].includes(job.task_status)}
                    onClick={() => { taskAction.reset(); setConfirmation({ worker: w, action: 'pause' }) }}><Pause size={14} />暂停任务</button>}
                  {w.online && <button disabled={busy || workers.isError} onClick={() => {
                    setMessage(''); admission.mutate({ worker: w, accepting: !w.accepting_tasks })
                  }}>{w.accepting_tasks ? '暂停接单' : '恢复接单'}</button>}
                  {detailButton(w.instance)}
                </div></td>
              </tr>
              {expanded === w.instance && <tr className="worker-expanded"><td colSpan={6}>
                <dl className="worker-meta">
                  <div><dt>主机</dt><dd>{w.hostname || w.instance}</dd></div>
                  <div><dt>进程 PID</dt><dd>{w.process_id ?? '—'}</dd></div>
                  <div><dt>启动时间</dt><dd>{time(w.started_at)}</dd></div>
                  <div><dt>最后心跳</dt><dd>{time(w.seen_at)}</dd></div>
                </dl>
                <WorkerEnvironment instance={w.instance} />
                {job && <div className="worker-job">
                  <span>{platforms[job.platform]} · {job.account_name} · {job.target} · 分片 {job.shard_index} · 第 {job.current_page} 页 · 第 {job.attempt} 次执行</span>
                  <span>{verificationLabels[job.verification_phase || ''] || taskStates[job.task_status]} · 内容 {job.content_count} · 评论 {job.comment_count}</span>
                  {job.last_error && <span role="alert">{job.last_error}</span>}
                  <button className="danger-text" disabled={busy || !w.online || job.task_status === 'stopping'}
                    onClick={() => { taskAction.reset(); setConfirmation({ worker: w, action: 'stop' }) }}><Square size={13} />停止当前任务</button>
                </div>}
              </td></tr>}
            </Fragment>
          })}
          <tr><td><strong><Laptop size={16} /> 抖音专用 Worker</strong></td><td>本地 PC</td>
            <td><span className={'state ' + (pcState === '空闲' ? 'completed' : device?.state === 'busy' ? 'running' : 'paused')}>{pcState}</span></td>
            <td>{current ? taskLink(current.task_id, current.task) : '—'}</td>
            <td>{heartbeat(device?.last_heartbeat)}</td>
            <td><div className="row-actions">
              <button disabled={!device?.can_control || control.isPending || pc.isError} title={device?.error || ''}
                onClick={() => device && (device.desired_running ? setStop(device) : control.mutate(device))}>
                {device?.desired_running === false ? <><Play size={14} />启动</> : <><Square size={13} />停止</>}</button>
              {detailButton('pc')}
            </div></td>
          </tr>
          {expanded === 'pc' && device && <tr className="worker-expanded"><td colSpan={6}>
            <dl className="worker-meta">
              <div><dt>主机</dt><dd>{device.hostname || '—'}</dd></div>
              <div><dt>管理进程 / 执行进程</dt><dd>{device.manager_pid || '—'} / {device.process_id || '—'}</dd></div>
              <div><dt>Playwright / Chromium</dt><dd>{device.playwright || '—'} / {device.browser || '—'}</dd></div>
              <div><dt>浏览器兼容性</dt><dd>{device.browser_ready ? '通过' : '未就绪'}</dd></div>
              <div><dt>Mihomo · 7890</dt><dd>{device.proxy_ready ? '就绪' : '未连接'}</dd></div>
            </dl>
            {current && <p>{current.account} · {current.target} · 分片 {current.shard} · 第 {current.page} 页</p>}
            <small>本地一次执行一个抖音分片，同时占用一个 ECS Worker。</small>
          </td></tr>}
          <WorkbuddyWorker />
        </tbody>
      </table></div>
      {device?.error && <p className="notice" role="status">{device.error}</p>}
    </section>
    {stop && <Modal title="停止本地 Worker" onClose={() => setStop(undefined)}>
      {!!stop.affected.length && <ul>{stop.affected.map(t => <li key={t.task_id}>{t.name} · {t.scheduled ? '挂起定时' : taskStates[t.status] || t.status}</li>)}</ul>}
      <p>将保存采集进度、挂起抖音计划并关闭当前登录和验证窗口。重新启动 Worker 后，请手动继续任务。</p>
      <footer className="form-footer"><button onClick={() => setStop(undefined)}>取消</button>
        <button className="danger" disabled={control.isPending} onClick={() => control.mutate(stop)}>
          {stop.affected.length ? '暂停任务并停止' : '确认停止'}</button></footer>
    </Modal>}
      {confirmation && (
        <Modal
          title={
            confirmation.action === 'pause' ? '暂停当前任务' : '停止当前任务'
          }
          onClose={() => {
            if (!taskAction.isPending) setConfirmation(undefined)
          }}
        >
          <p>
            将{confirmation.action === 'pause' ? '暂停' : '停止'}任务「
            {confirmation.worker.assignment?.task_name}」及其全部分片，包括其他
            Worker 正在执行的分片。任务会保存检查点，后续可从任务详情继续。
          </p>
          <p className="muted">
            Worker 接单设置由「暂停接单 / 恢复接单」独立控制。
          </p>
          {taskAction.error && (
            <p role="alert">{errorText(taskAction.error)}</p>
          )}
          <footer className="form-footer">
            <button
              disabled={taskAction.isPending}
              onClick={() => setConfirmation(undefined)}
            >
              取消
            </button>
            <button
              className={confirmation.action === 'stop' ? 'danger' : 'primary'}
              disabled={taskAction.isPending}
              onClick={() => taskAction.mutate(confirmation)}
            >
              {taskAction.isPending
                ? '正在提交…'
                : confirmation.action === 'pause'
                  ? '确认暂停任务'
                  : '确认停止任务'}
            </button>
          </footer>
        </Modal>
      )}
    </>
}
