import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { toast } from 'sonner'
import api from '@/lib/api'
import { Modal } from './Modal'
import { errorText } from './TaskForm'

interface Impact {
  selected_count: number
  content_count: number
  comment_count: number
  tasks: { task_id: string; name: string }[]
  blocked_tasks: string[]
  confirmation: string
  sources?: string[]
}

export function DeleteRecords({
  platform,
  kind,
  ids,
  taskId,
  onClose,
  onDone,
}: {
  platform: string
  kind: string
  ids: number[]
  taskId?: string
  onClose: () => void
  onDone: () => void
}) {
  const client = useQueryClient()
  const body = { platform, kind, record_ids: ids, task_id: taskId || null }
  const preview = useQuery({
    queryKey: ['record-delete-preview', body],
    staleTime: 0,
    queryFn: async ({ signal }) =>
      (await api.post<Impact>('/data/records/delete-preview', body, { signal }))
        .data,
  })
  const mutation = useMutation({
    mutationFn: () =>
      api.delete<Impact>('/data/records', {
        data: { ...body, confirmation: preview.data!.confirmation },
      }),
    onSuccess: async ({ data }) => {
      await Promise.all(
        [
          'records',
          'board',
          'task',
          'overview',
          'result-tasks',
          'record-images',
        ].map((key) => client.invalidateQueries({ queryKey: [key] })),
      )
      toast.success(
        `已删除 ${data.content_count} 条内容、${data.comment_count} 条评论`,
      )
      onDone()
    },
  })
  return (
    <Modal
      title={ids.length === 1 ? '删除数据' : '批量删除数据'}
      onClose={() => {
        if (!mutation.isPending) onClose()
      }}
    >
      <p>
        已选中 {ids.length} 条{kind === 'comments' ? '评论' : '内容'}。
      </p>
      {preview.data && (
        <>
          <div className="deletion-impact">
            <strong>{preview.data.content_count} 条内容</strong>
            <strong>{preview.data.comment_count} 条评论</strong>
          </div>
          <p className="notice">
            {!!preview.data.sources?.length && <>涉及来源　{preview.data.sources.map(s => s === 'workbuddy' ? 'Workbuddy' : 'Glimmer').join('、')}。 </>}
            将永久删除以上数据库记录及所有任务关联。删除内容包含其评论，删除评论包含其子评论。累计采集量仍计入任务配额。
          </p>
          {!!preview.data.tasks.length && (
            <div className="affected-tasks">
              <h3>关联任务</h3>
              <ul>
                {preview.data.tasks.map((t) => (
                  <li key={t.task_id}>{t.name}</li>
                ))}
              </ul>
            </div>
          )}
          {!!preview.data.blocked_tasks.length && (
            <p role="alert">
              请先暂停或停止这些任务并等待退出
              <br />
              {preview.data.blocked_tasks.join('、')}
            </p>
          )}
        </>
      )}
      {preview.isPending && <p>正在核对删除范围…</p>}
      <p className="muted">
        历史导出文件、已下载媒体和 MongoDB
        副本需在对应存储中单独管理。此操作无法在工作台撤销。
      </p>
      {(preview.error || mutation.error) && (
        <p role="alert">
          {errorText(preview.error || mutation.error)}{' '}
          <button
            onClick={() => {
              mutation.reset()
              void preview.refetch()
            }}
          >
            重新核对
          </button>
        </p>
      )}
      <footer className="form-footer">
        <button disabled={mutation.isPending} onClick={onClose}>
          取消
        </button>
        <button
          className="danger"
          disabled={
            !preview.data ||
            preview.isFetching ||
            !!preview.error ||
            !!preview.data.blocked_tasks.length ||
            mutation.isPending ||
            !!mutation.error
          }
          onClick={() => mutation.mutate()}
        >
          {mutation.isPending ? '正在删除…' : '确认删除'}
        </button>
      </footer>
    </Modal>
  )
}
