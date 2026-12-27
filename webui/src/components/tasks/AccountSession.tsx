import { useEffect, useState } from 'react'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { taskApi, type TaskRecord } from '@/lib/api'
import { BrowserVerification } from './BrowserVerification'
import { LoginQR } from './LoginQR'
import { Modal } from './Modal'
import { errorText } from './TaskForm'
import { liveVerificationPhases } from './verificationState'

function active(job: TaskRecord) {
  return job.status === 'queued' || job.shards.some(s => !!s.worker_id)
}

export function AccountSession({ id, name, onClose }: {
  id: string
  name: string
  onClose: () => void
}) {
  const client = useQueryClient()
  const [showVerification, setShowVerification] = useState(false)
  const progress = useQuery({
    queryKey: ['task', id],
    queryFn: async () => (await taskApi.get(id)).data,
    refetchInterval: query => !query.state.data || active(query.state.data) ? 1500 : false,
  })
  const stop = useMutation({
    mutationFn: () => taskApi.action(id, 'stop'),
    onSuccess: result => client.setQueryData(['task', id], result.data),
  })
  const job = progress.data
  const shard = job?.shards[0]
  const running = job && active(job)
  useEffect(() => {
    if (running === false) void client.invalidateQueries({ queryKey: ['accounts'] })
  }, [client, running])

  return <Modal title={job?.purpose === 'health' ? '健康检查' : '账号登录'} onClose={onClose}>
    <div className="task-form">
      <strong>{name}</strong>
      {progress.isLoading && <p role="status">正在获取账号验证状态…</p>}
      {job && running && <>
        {shard && liveVerificationPhases.includes(shard.verification?.phase || '') ? <>
          <button onClick={() => setShowVerification(true)}>打开安全验证</button>
          {showVerification && <BrowserVerification task={job} shard={shard} preparing={false} openingError=""
            onClose={() => setShowVerification(false)} />}
        </> : shard?.status === 'awaiting_login' && job.login_type === 'qrcode' ? (
          <>
            <LoginQR task={id} shard={shard.shard_id} />
            {job.platform === 'dy' && <small>也可直接扫描本地 PC 浏览器中的二维码。首次登录会重启浏览器复核，请等待结果。</small>}
          </>
        ) : <p role="status">{job.status === 'queued' ? '正在排队…' : '正在检查登录状态…'}</p>}
        <div className="task-actions">
          <button disabled={stop.isPending || job.status === 'stopping'} onClick={() => stop.mutate()}>取消验证</button>
        </div>
      </>}
      {job && !running && <p role="status">{job.status === 'completed' && !job.risk_blocked ? '登录已验证' :
        job.status === 'stopped' ? '已取消验证' : job.last_error || job.source_block || '验证未完成，请重试。'}</p>}
      {(progress.error || stop.error) && <p role="alert">{errorText(progress.error || stop.error)}</p>}
    </div>
  </Modal>
}
