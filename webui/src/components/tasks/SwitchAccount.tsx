import { useEffect, useRef, useState } from 'react'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { isAxiosError } from 'axios'
import api, { accountApi, taskApi, type TaskRecord } from '@/lib/api'
import { controllerId } from './BrowserVerification'
import { Modal } from './Modal'
import { errorText } from './TaskForm'

export function SwitchAccount({ task }: { task: TaskRecord }) {
  const [open, setOpen] = useState(false)
  return <>
    <button disabled={task.purpose !== 'crawl' || ['stopping', 'pausing'].includes(task.status)} onClick={() => setOpen(true)}>
      {task.status === 'paused' ? '切换账号' : '暂停并切换账号'}
    </button>
    {open && <SwitchDialog task={task} onClose={() => setOpen(false)} />}
  </>
}

function SwitchDialog({ task, onClose }: { task: TaskRecord; onClose: () => void }) {
  const client = useQueryClient()
  const started = useRef(false)
  const [account, setAccount] = useState('')
  const submission = useRef<Record<string, unknown> | null>(null)
  const current = useQuery({ queryKey: ['task', task.task_id],
    queryFn: async () => (await taskApi.get(task.task_id)).data, refetchInterval: 1500 })
  const accounts = useQuery({ queryKey: ['accounts', task.platform],
    queryFn: async () => (await accountApi.list(task.platform)).data, refetchInterval: 3000 })
  const pause = useMutation({ mutationFn: () => taskApi.action(task.task_id, 'pause'),
    onSuccess: () => client.invalidateQueries({ queryKey: ['task', task.task_id] }) })
  useEffect(() => {
    if (!started.current) {
      started.current = true
      if (task.status !== 'paused') pause.mutate()
    }
  }, [task.status, pause])
  const ready = current.data?.status === 'paused' && current.data.shards.every((shard) => !shard.worker_id)
  const change = useMutation({
    mutationFn: () => {
      submission.current ||= {
        account_id: account, request_id: controllerId(),
        expected_fingerprint: current.data!.config_fingerprint,
        expected_checkpoint_version: current.data!.checkpoint_version,
      }
      return api.post(`/tasks/${task.task_id}/switch-account`, submission.current)
    },
    onError: error => {
      if (isAxiosError(error) && error.response?.status === 409) submission.current = null
    },
    onSuccess: async () => {
      await Promise.all(['task', 'board', 'accounts', 'workers'].map(key => client.invalidateQueries({ queryKey: [key] })))
    },
  })
  return <Modal title="切换任务账号" onClose={onClose}>
    {change.isSuccess ? <p role="status">已切换至 {accounts.data?.find(a => a.account_id === account)?.name || account}，任务保持暂停。{current.data?.shards.filter(s => !['completed', 'skipped'].includes(s.status)).length} 个未完成分片将从第 {task.storage.start_page} 页重新开始。后续轮次使用新账号。</p> : <>
      <p>{ready ? '分片已退出，可以选择新账号。' : '正在保存进度并等待所有分片退出。'}</p>
      <p>所有未完成分片将从配置起始页重扫。已采集数据按业务 ID 去重，首次采集账号保留。</p>
      {current.data?.risk_blocked && <p className="notice">该任务存在待处理风险。切换完成后，仍需在账号中心登记处理结果才能继续。</p>}
      <label>新账号<select aria-label="新账号" disabled={!ready || change.isPending} value={account} onChange={e => { setAccount(e.target.value); submission.current = null }}>
        <option value="">请选择同平台账号</option>
        {accounts.data?.map(a => {
          const cooling = a.cooldown_until && Date.parse(a.cooldown_until) > Date.now()
          const same = current.data?.account_ids.length === 1 && current.data.account_ids[0] === a.account_id
          return <option key={a.account_id} value={a.account_id} disabled={same || a.busy || !!cooling || a.risk_state !== 'clear'}>
            {a.name} · {a.login_status === 'verified' ? '已登录' : '需要验证登录'}{same ? ' · 当前账号' : ''}{a.busy ? ' · 使用中' : ''}{cooling ? ' · 限频等待中' : ''}{a.risk_state !== 'clear' ? ' · 风险待处理' : ''}
          </option>
        })}
      </select></label>
      <div className="task-actions"><button className="primary" disabled={!ready || !account || change.isPending} onClick={() => change.mutate()}>确认切换并保持暂停</button></div>
    </>}
    {(pause.error || change.error || current.error || accounts.error) && <p role="alert">{errorText(pause.error || change.error || current.error || accounts.error)}</p>}
  </Modal>
}
