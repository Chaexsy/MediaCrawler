import { useState } from 'react'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { proxyPoolApi, type ProxyPoolRecord } from '@/lib/api'
import api from '@/lib/api'
import { errorText } from './TaskForm'
export { Accounts } from './Accounts'

interface Endpoint {
  endpoint_id: string
  display_url: string
  last_check_ok: boolean | null
  failure_count: number
  circuit_open_until: string | null
}
export function Pools({ pools }: { pools: ProxyPoolRecord[] }) {
  const client = useQueryClient()
  const [form, setForm] = useState<string | null>(null)
  const [provider, setProvider] = useState('static')
  const [expanded, setExpanded] = useState('')
  const current = pools.find((p) => p.pool_id === form)
  const endpoints = useQuery({
    queryKey: ['endpoints', expanded],
    enabled: !!expanded,
    queryFn: async () => (await api.get<Endpoint[]>(`/proxy-pools/${expanded}/endpoints`)).data,
  })
  function refresh() {
    void client.invalidateQueries({ queryKey: ['pools'] })
    void client.invalidateQueries({ queryKey: ['endpoints'] })
  }
  const save = useMutation({
    mutationFn: async (data: FormData) => {
      const name = String(data.get('name'))
      const urls = String(data.get('endpoints') || '')
        .split(/\r?\n/)
        .map((s) => s.trim())
        .filter(Boolean)
        .map((url) => ({ url }))
      if (current)
        return api.patch(`/proxy-pools/${current.pool_id}`, {
          name,
          enabled: data.has('enabled'),
          ...(urls.length ? { endpoints: urls } : {}),
        })
      return proxyPoolApi.create({ name, provider, endpoints: urls })
    },
    onSuccess: () => {
      setForm(null)
      refresh()
    },
  })
  const check = useMutation({
    mutationFn: proxyPoolApi.test,
    onSuccess: (r) => {
      setExpanded(r.data.pool_id)
      refresh()
    },
  })
  return (
    <section className="task-panel">
      <div className="task-heading">
        <h2>代理池中心</h2>
        <button
          onClick={() => {
            setProvider('static')
            setForm('new')
          }}
        >
          新建代理池
        </button>
      </div>
      {form && (
        <form
          className="task-form"
          key={form}
          onSubmit={(e) => {
            e.preventDefault()
            save.mutate(new FormData(e.currentTarget))
          }}
        >
          <div className="task-grid">
            <label>
              名称
              <input name="name" defaultValue={current?.name} required />
            </label>
            <label>
              来源
              <select value={provider} disabled={!!current} onChange={(e) => setProvider(e.target.value)}>
                <option value="static">静态代理</option>
                <option value="kuaidaili">快代理</option>
                <option value="wandouhttp">豌豆 HTTP</option>
              </select>
            </label>
          </div>
          {provider === 'static' && (
            <label>
              {current ? '替换端点（留空沿用现有端点）' : '端点，每行一个'}
              <textarea
                name="endpoints"
                autoComplete="off"
                required={!current}
                placeholder="http://host:port"
              />
            </label>
          )}
          {current && (
            <label className="task-checks">
              <input type="checkbox" name="enabled" defaultChecked={current.enabled} />
              启用代理池
            </label>
          )}
          <div className="task-actions">
            <button className="primary" disabled={save.isPending}>
              保存代理池
            </button>
            <button type="button" onClick={() => setForm(null)}>
              取消
            </button>
          </div>
        </form>
      )}
      {(save.error || check.error || endpoints.error) && (
        <p role="alert">{errorText(save.error || check.error || endpoints.error)}</p>
      )}
      {!pools.length && <p className="empty">暂无代理池，任务可直接连接平台。</p>}
      {pools.map((p) => (
        <div key={p.pool_id}>
          <article className="resource-row">
            <div>
              <strong>{p.name}</strong>
              <p>
                {p.enabled ? '已启用' : '已停用'} · 健康端点 {p.healthy_endpoint_count} / {p.endpoint_count}
              </p>
            </div>
            <div className="task-actions">
              <button onClick={() => setExpanded(expanded === p.pool_id ? '' : p.pool_id)}>查看端点</button>
              <button disabled={check.isPending || !p.enabled} onClick={() => check.mutate(p.pool_id)}>
                检测连接
              </button>
              <button
                onClick={() => {
                  setProvider(p.provider)
                  setForm(p.pool_id)
                }}
              >
                编辑
              </button>
            </div>
          </article>
          {expanded === p.pool_id && (
            <ul>
              {endpoints.data?.map((e) => (
                <li key={e.endpoint_id}>
                  {e.display_url} ·{' '}
                  {e.last_check_ok === null ? '待检测' : e.last_check_ok ? '健康' : '连接失败'} · 失败{' '}
                  {e.failure_count} 次
                  {e.circuit_open_until &&
                    ` · 熔断至 ${new Date(e.circuit_open_until).toLocaleTimeString()}`}
                </li>
              ))}
            </ul>
          )}
        </div>
      ))}
    </section>
  )
}
