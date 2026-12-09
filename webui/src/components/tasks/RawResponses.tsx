import { useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import api from '@/lib/api'
import { Modal } from './Modal'
import { errorText } from './TaskForm'

interface RawResponse {
  response_id: string
  captured_at: string
  endpoint: string
  method: string
  status_code: number | null
  body_size: number
  keyword: string | null
  source_kind: string
}

export function RawResponses({ platform, task, onClose }: {
  platform: string
  task: string
  onClose: () => void
}) {
  const [offset, setOffset] = useState(0)
  const [selected, setSelected] = useState<RawResponse>()
  const page = useQuery({
    queryKey: ['raw-responses', platform, task, offset],
    queryFn: async ({ signal }) => (await api.get<{ items: RawResponse[]; total: number }>(
      '/data/raw-responses', { params: { platform, task_id: task || undefined, offset, limit: 20 }, signal },
    )).data,
    refetchInterval: 10000,
  })
  const preview = useQuery({
    queryKey: ['raw-response', selected?.response_id],
    enabled: !!selected,
    queryFn: async ({ signal }) => (await api.get<{ text: string; truncated: boolean; body_size: number }>(
      `/data/raw-responses/${selected!.response_id}?format=preview`, { signal },
    )).data,
  })
  const uri = selected ? `/api/data/raw-responses/${selected.response_id}` : ''
  return <Modal title="原始响应" wide onClose={onClose}>
    <p className="muted">保留每次采集返回的完整响应，包括未通过筛选的内容、未知字段及历史版本。任务和结构化数据清理后，原始归档仍保留。</p>
    {(page.error || preview.error) && <p role="alert">{errorText(page.error || preview.error)}</p>}
    {selected ? <>
      <div className="task-actions">
        <button onClick={() => setSelected(undefined)}>返回响应列表</button>
        <a className="button-link" href={uri} download>下载完整响应</a>
        <a className="button-link" href={`${uri}?format=envelope`} download>下载响应及元信息</a>
      </div>
      <p className="muted">{selected.method} {selected.endpoint} · {selected.body_size.toLocaleString()} 字节</p>
      {preview.isPending && <p role="status">正在读取原始响应…</p>}
      {preview.data?.truncated && <p>预览显示前 100 KB，下载包含完整内容。</p>}
      <pre className="raw-response-preview">{preview.data?.text}</pre>
    </> : <>
      <p>{page.data ? `${page.data.total.toLocaleString()} 次响应` : '查询中…'}</p>
      <div className="table-scroll"><table className="admin-table">
        <thead><tr><th>采集时间</th><th>接口 / 页面</th><th>来源关键词</th><th>状态</th><th>原始大小</th><th>操作</th></tr></thead>
        <tbody>{page.data?.items.map(row => <tr key={row.response_id}>
          <td>{new Date(row.captured_at).toLocaleString('zh-CN')}</td>
          <td>{row.method} {row.endpoint}<small className="cell-secondary">{row.source_kind}</small></td>
          <td>{row.keyword || '—'}</td><td>{row.status_code ?? '页面快照'}</td>
          <td>{row.body_size.toLocaleString()} 字节</td>
          <td><button className="text-button" onClick={() => setSelected(row)}>查看原始响应</button></td>
        </tr>)}</tbody>
      </table></div>
      {page.data?.total === 0 && <p className="empty">当前范围尚无原始响应。启用此功能后收到的平台响应会自动归档。</p>}
      <footer className="pagination"><span>每页 20 条</span><div>
        <button disabled={!offset} onClick={() => setOffset(Math.max(0, offset - 20))}>上一页</button>
        <span>{offset / 20 + 1} / {Math.max(1, Math.ceil((page.data?.total || 0) / 20))}</span>
        <button disabled={!page.data || offset + 20 >= page.data.total} onClick={() => setOffset(offset + 20)}>下一页</button>
      </div></footer>
    </>}
  </Modal>
}
