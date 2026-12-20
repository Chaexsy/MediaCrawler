import { useEffect, useRef, useState } from 'react'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import api, { accountApi, accountLabel, taskApi, type AccountRecord, type TaskRecord } from '@/lib/api'
import { controllerId } from './BrowserVerification'
import { Modal } from './Modal'
import { errorText } from './TaskForm'

interface Selection {
  account_id: string
  expected_account_name: string
  request_id: string
  expected_fingerprint: string
  expected_checkpoint_version: number
}

function unavailable(account: AccountRecord) {
  if (account.cleanup_action) return '该账号正在清理登录数据，请稍后再试。'
  if (account.busy || account.active_session_id) return '该账号正在使用中，请稍后再试。'
  if (account.cooldown_until && Date.parse(account.cooldown_until) > Date.now()) return '该账号仍在限频等待期。'
  if (account.risk_state !== 'clear') return '请先在账号中心处理该账号的风险记录。'
  return ''
}

export function SwitchAccount({ task, onOpen }: { task: TaskRecord; onOpen: (task: TaskRecord) => void }) {
  return <button disabled={task.purpose !== 'crawl' || ['stopping', 'pausing'].includes(task.status)}
    onClick={() => onOpen(task)}>
    {!task.account_ids.length ? '选择账号' : task.status === 'paused' ? '切换账号' : '暂停并切换账号'}
  </button>
}

export function SwitchDialog({ task, onClose, openAccounts }: {
  task: TaskRecord
  onClose: () => void
  openAccounts: () => void
}) {
  const client = useQueryClient()
  const started = useRef(false)
  const [selection, setSelection] = useState<Selection>()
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

  const change = useMutation({
    mutationFn: async (values: Selection) => (await api.post<TaskRecord>(
      `/tasks/${task.task_id}/switch-account`, { mode: 'assign', ...values },
    )).data,
    onSettled: result => {
      if (result) client.setQueryData(['task', task.task_id], result)
      for (const key of ['task', 'board', 'accounts', 'overview', 'diagnostics']) {
        void client.invalidateQueries({ queryKey: [key] })
      }
    },
  })
  const source = current.data ?? task
  const ready = current.data?.status === 'paused' && current.data.shards.every(s => !s.worker_id)
  const names = new Map(accounts.data?.map(a => [a.account_id, accountLabel(a)]))
  const choices = (accounts.data ?? []).filter(a => source.account_ids.length !== 1 || a.account_id !== source.account_ids[0])
  const selected = choices.find(a => a.account_id === selection?.account_id)
  const stale = selection && (selected?.name !== selection.expected_account_name ||
    source.config_fingerprint !== selection.expected_fingerprint || source.checkpoint_version !== selection.expected_checkpoint_version)
  const reason = selected && unavailable(selected)
  const error = pause.error || change.error || current.error || accounts.error
  const switched = change.data
  return <Modal title="切换任务账号" onClose={() => { if (!change.isPending) onClose() }}>
    {switched ? <div className="task-form">
      <p role="status">已切换至「{names.get(switched.account_ids[0]) ?? selection?.expected_account_name}」，任务保持暂停。</p>
      {switched.source_block && <p className="notice">{switched.source_block}</p>}
      <div className="task-actions"><button className="primary" onClick={onClose}>完成</button></div>
    </div> : <div className="task-form">
      {!ready && !error && <p role="status">正在保存进度并等待所有分片退出。</p>}
      {accounts.data && <p>当前账号　{source.account_ids.map(id => names.get(id) || '账号已失效').join('、') || '待选账号'}</p>}
      <label>新账号
        <select aria-label="新账号" disabled={!ready || change.isPending || !choices.length}
          value={stale ? '' : selection?.account_id ?? ''} onChange={event => {
            change.reset()
            const next = choices.find(a => a.account_id === event.target.value)
            setSelection(next && {
              account_id: next.account_id, expected_account_name: next.name, request_id: controllerId(),
              expected_fingerprint: source.config_fingerprint, expected_checkpoint_version: source.checkpoint_version,
            })
          }}>
          <option value="">请选择账号</option>
          {choices.map(a => <option key={a.account_id} value={a.account_id}>{accountLabel(a)}</option>)}
        </select>
      </label>
      {accounts.data && !choices.length && <p className="notice">请先在账号中心添加同平台账号并扫码登录。</p>}
      {stale ? <p role="alert">账号或任务已更新，请重新选择。</p> : reason && <p role="alert">{reason}</p>}
      {selected && !stale && !reason && selected.login_required &&
        <p className="notice">继续采集前，请在账号中心扫码登录。</p>}
      {source.risk_blocked && <p className="notice">继续采集前需在账号中心处理原有风险记录。</p>}
      <small>切换后任务保持暂停。继续时，未完成分片从第 {source.storage.start_page} 页重扫，已采集数据保留首次归属。</small>
      {error && <p role="alert">{errorText(error)}</p>}
      <div className="task-actions">
        <button className="primary" disabled={!ready || !selection || stale || !!reason || change.isPending}
          onClick={() => selection && change.mutate(selection)}>确认切换</button>
        <button disabled={change.isPending} onClick={openAccounts}>前往账号中心</button>
      </div>
    </div>}
  </Modal>
}
