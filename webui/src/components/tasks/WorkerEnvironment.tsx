import { useQuery } from '@tanstack/react-query'
import api from '@/lib/api'
import { errorText } from './TaskForm'

export function WorkerEnvironment({ instance }: { instance: string }) {
  const result = useQuery({ queryKey: ['environment', instance],
    refetchInterval: 30_000,
    queryFn: async () => (await api.get<{ environment_version?: string; playwright?: string; browser?: string; image?: string; os?: string; checked_at?: string; checks?: Record<string, boolean>; actual?: Record<string, unknown>; font_packages?: string[]; error?: string }>(`/workers/${encodeURIComponent(instance)}/environment`)).data })
  const value = result.data
  return <details className="worker-environment"><summary>浏览器环境与一致性检查</summary>
    {result.error && <p role="alert">{errorText(result.error)}</p>}
    {value && <>
      <p>Playwright {value.playwright} · Chromium {value.browser}</p>
      <p>{value.os} · {value.environment_version} · {value.image}</p>
      <p>{value.checked_at && new Date(value.checked_at).toLocaleString()}</p>
      {Object.entries(value.checks || {}).map(([name, ok]) => <div key={name}>{({ viewport: '视口 1280×800', screen: '屏幕 1280×800', scale: '设备缩放 1', language: '语言 zh-CN', timezone: '时区 Asia/Shanghai', version: 'Playwright 版本', chromium: 'Chromium 版本', browser_start: '浏览器启动' } as Record<string, string>)[name] || name} · {ok ? '通过' : '需检查'}</div>)}
      {value.error && <p role="alert">环境诊断失败 {value.error}</p>}
      <details><summary>实际环境摘要</summary><pre style={{ whiteSpace: 'pre-wrap', overflowWrap: 'anywhere' }}>{JSON.stringify(value.actual, null, 2)}</pre><p>{value.font_packages?.join(' · ')}</p></details>
    </>}
  </details>
}
