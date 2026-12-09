import { useState } from 'react'
import { useMutation, useQueryClient } from '@tanstack/react-query'
import { AlertTriangle, Trash2 } from 'lucide-react'
import { toast } from 'sonner'
import { taskApi, type TaskRecord } from '@/lib/api'
import { Modal } from './Modal'
import { errorText } from './TaskForm'

export const canDelete = (t: TaskRecord) =>
  ['draft', 'paused', 'stopped', 'completed', 'failed', 'interrupted'].includes(
    t.status,
  ) && !t.shards.some((s) => s.worker_id)

export function DeleteTask({
  task,
  dataOnly = false,
  onClose,
  onDone,
}: {
  task: TaskRecord
  dataOnly?: boolean
  onClose: () => void
  onDone: () => void
}) {
  const [withData, setWithData] = useState(dataOnly)
  const client = useQueryClient()
  const mutation = useMutation({
    mutationFn: () =>
      dataOnly
        ? taskApi.clearResults(task.task_id)
        : taskApi.remove(task.task_id, withData),
    onSuccess: async () => {
      await Promise.all(
        ['board', 'task', 'records', 'result-tasks', 'overview'].map((key) =>
          client.invalidateQueries({ queryKey: [key] }),
        ),
      )
      toast.success(dataOnly ? '任务数据已清理，任务已回到草稿' : '任务已删除')
      onDone()
    },
  })
  return (
    <Modal
      title={dataOnly ? '删除任务数据' : '删除任务'}
      onClose={() => {
        if (!mutation.isPending) onClose()
      }}
    >
      <div className="delete-intro">
        <span className="warning-icon">
          <AlertTriangle size={24} />
        </span>
        <div>
          <h3>{task.name}</h3>
          <p>
            关联 {task.stored_content_count} 条内容、{task.stored_comment_count}{' '}
            条评论
          </p>
        </div>
      </div>
      {!dataOnly && (
        <label className="check-card">
          <input
            type="checkbox"
            checked={withData}
            onChange={(e) => setWithData(e.target.checked)}
          />
          同时删除该任务关联的数据
        </label>
      )}
      <div className="notice">
        {dataOnly
          ? '将移除全部内容和评论的任务关联，清空断点及计数，并将任务重置为草稿。'
          : '将删除任务、分片、运行日志及断点。'}
        {withData
          ? '仅本任务使用的内容及评论将永久删除。共享记录会继续供其他任务查询。存在剩余评论的内容会保留。'
          : '平台数据将保留，可在数据管理的全部数据中查询。'}
        {'任务导出文件和下载媒体将由后台清理。'}
      </div>
      <p className="muted">此操作无法在工作台撤销。</p>
      {!canDelete(task) && <p role="alert">请先停止任务，等待分片退出。</p>}
      {mutation.error && <p role="alert">{errorText(mutation.error)}</p>}
      <footer className="form-footer">
        <button disabled={mutation.isPending} onClick={onClose}>
          取消
        </button>
        <button
          className="danger"
          disabled={mutation.isPending || !canDelete(task)}
          onClick={() => mutation.mutate()}
        >
          <Trash2 size={16} />
          {mutation.isPending ? '正在删除…' : '确认删除'}
        </button>
      </footer>
    </Modal>
  )
}
