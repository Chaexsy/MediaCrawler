import { useState } from 'react'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import {
  ArrowUpRight,
  Pause,
  Play,
  RefreshCw,
  Server,
  Square,
} from 'lucide-react'
import { workerApi, type WorkerRecord } from '@/lib/api'
import { WorkerEnvironment } from './WorkerEnvironment'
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
  onClose,
  openTask,
}: {
  onClose: () => void
  openTask: (id: string) => void
}) {
  const client = useQueryClient()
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
  const busy = admission.isPending || taskAction.isPending
  const online = workers.data?.filter((w) => w.online) || []
  const accepting = online.filter((w) => w.accepting_tasks).length
  return (
    <Modal title="Worker 管理" wide onClose={onClose}>
      <div className="worker-toolbar">
        <p>
          <strong>{online.length}</strong> 个在线 <span>·</span> {accepting}{' '}
          个接单中 <span>·</span> {online.filter((w) => w.assignment).length}{' '}
          个执行中
        </p>
        <button
          onClick={() => void workers.refetch()}
          disabled={workers.isFetching}
        >
          <RefreshCw size={15} />
          刷新
        </button>
      </div>
      <p className="muted worker-help">
        每 5
        秒更新。暂停接单后，当前分片继续运行至完成。接单设置按实例保存，新建容器默认接单。
      </p>
      <label className="worker-history">
        <input
          type="checkbox"
          checked={history}
          onChange={(e) => setHistory(e.target.checked)}
        />
        显示离线实例
      </label>
      {message && (
        <p className="notice" role="status">
          {message}
        </p>
      )}
      {(workers.error || admission.error) && (
        <p role="alert">{errorText(workers.error || admission.error)}</p>
      )}
      {workers.isPending && <div className="empty">正在读取 Worker 状态…</div>}
      {workers.data?.length === 0 && (
        <div className="empty">
          {history
            ? '暂无 Worker 注册记录'
            : '暂无在线 Worker，可显示离线实例查看最后心跳'}
        </div>
      )}
      <div className="worker-grid">
        {workers.data?.map((worker) => {
          const current = worker.assignment
          const state = !worker.online ? '离线' : current ? '执行中' : '空闲'
          return (
            <article
              className="worker-card"
              key={worker.instance}
              aria-label={`Worker ${worker.instance}`}
            >
              <header>
                <span className="worker-icon">
                  <Server size={22} />
                </span>
                <div>
                  <h3>
                    Worker <code>{worker.instance}</code>
                  </h3>
                  <span
                    className={
                      'worker-state ' + (worker.online ? 'online' : '')
                    }
                  >
                    {state}
                  </span>
                  <span className="worker-admission">
                    {worker.accepting_tasks ? '接单已开启' : '已暂停接单'}
                  </span>
                </div>
              </header>
              {worker.online && !worker.browser_ready && <p role="alert">浏览器环境检查未通过，已暂停三平台浏览器任务接单。系统将自动复检。</p>}
              <dl className="worker-meta">
                <div>
                  <dt>主机</dt>
                  <dd>{worker.hostname || worker.instance}</dd>
                </div>
                <div>
                  <dt>进程 PID</dt>
                  <dd>{worker.process_id ?? '暂无记录'}</dd>
                </div>
                <div>
                  <dt>启动时间</dt>
                  <dd>{time(worker.started_at)}</dd>
                </div>
                <div>
                  <dt>最后心跳</dt>
                  <dd>{time(worker.seen_at)}</dd>
                </div>
              </dl>
              <WorkerEnvironment instance={worker.instance} />
              {current ? (
                <section className="worker-assignment">
                  {current.risk_blocked && <p role="alert">账号风险待处理 · {current.last_error}</p>}
                  <div className="worker-task-heading">
                    <span>当前任务</span>
                    <span>
                      {verificationLabels[current.verification_phase || ''] || taskStates[current.task_status] || current.task_status}
                    </span>
                  </div>
                  <button
                    className="worker-task-link"
                    onClick={() => openTask(current.task_id)}
                  >
                    {current.task_name}
                    <ArrowUpRight size={16} />
                  </button>
                  <dl className="worker-meta">
                    <div>
                      <dt>平台 / 分片</dt>
                      <dd>
                        {platforms[current.platform] || current.platform} · 第{' '}
                        {current.shard_index} 个分片
                      </dd>
                    </div>
                    <div>
                      <dt>当前页 / 尝试</dt>
                      <dd>
                        第 {current.current_page} 页 · 第 {current.attempt}{' '}
                        次执行
                      </dd>
                    </div>
                    <div className="worker-meta-wide">
                      <dt>采集目标</dt>
                      <dd>{current.target}</dd>
                    </div>
                    <div className="worker-meta-wide">
                      <dt>采集账号</dt>
                      <dd>{current.account_name || '暂无记录'}</dd>
                    </div>
                    <div className="worker-meta-wide">
                      <dt>任务累计</dt>
                      <dd>
                        {current.content_count} 条内容 · {current.comment_count}{' '}
                        条评论
                      </dd>
                    </div>
                  </dl>
                  <div className="worker-actions">
                    <button
                      disabled={
                        busy ||
                        !worker.online ||
                        !['running', 'awaiting_login', 'queued'].includes(
                          current.task_status,
                        )
                      }
                      onClick={() => {
                        taskAction.reset()
                        setConfirmation({ worker, action: 'pause' })
                      }}
                    >
                      <Pause size={14} />
                      暂停当前任务
                    </button>
                    <button
                      className="danger-text"
                      disabled={
                        busy ||
                        !worker.online ||
                        ![
                          'running',
                          'awaiting_login',
                          'queued',
                          'pausing',
                          'failed',
                          'interrupted',
                        ].includes(current.task_status)
                      }
                      onClick={() => {
                        taskAction.reset()
                        setConfirmation({ worker, action: 'stop' })
                      }}
                    >
                      <Square size={13} />
                      停止当前任务
                    </button>
                  </div>
                </section>
              ) : (
                <div className="worker-idle">
                  {worker.online
                    ? worker.accepting_tasks
                      ? '等待队列中的采集分片'
                      : '接单已暂停，恢复后可领取分片'
                    : '心跳已过期，等待实例重新连接'}
                </div>
              )}
              <footer>
                <button
                  disabled={busy || !worker.online || workers.isError}
                  onClick={() => {
                    setMessage('')
                    admission.mutate({
                      worker,
                      accepting: !worker.accepting_tasks,
                    })
                  }}
                >
                  {worker.accepting_tasks ? (
                    <Pause size={15} />
                  ) : (
                    <Play size={15} />
                  )}
                  {worker.accepting_tasks ? '暂停接单' : '恢复接单'}
                </button>
                <small>
                  {!worker.online
                    ? '离线实例暂不可操作'
                    : current && !worker.accepting_tasks
                      ? '完成当前分片后空闲'
                      : '每个实例同时执行 1 个分片'}
                </small>
              </footer>
            </article>
          )
        })}
      </div>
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
    </Modal>
  )
}
