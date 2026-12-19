import { useEffect } from 'react'
import { useQuery } from '@tanstack/react-query'
import { isAxiosError } from 'axios'
import { ShieldCheck } from 'lucide-react'
import api from '@/lib/api'
import { VerificationPanel, type VerificationState } from './BrowserVerification'

type MobileStatus = { name: string; verification?: VerificationState; message?: string }
const endpoint = '/verification/mobile'

export function MobileVerification() {
  const ticket = location.hash.slice(1)
  useEffect(() => {
    const reload = () => location.reload()
    window.addEventListener('hashchange', reload)
    return () => window.removeEventListener('hashchange', reload)
  }, [])
  const status = useQuery({
    queryKey: ['mobile-verification'],
    queryFn: async ({ signal }) => (await api.post<MobileStatus>(endpoint, null, {
      signal, headers: { Authorization: `Bearer ${ticket}` }, timeout: 6000,
    })).data,
    enabled: Boolean(ticket),
    retry: false,
    refetchOnWindowFocus: true,
    refetchInterval: ({ state }) => {
      if (isAxiosError(state.error) && state.error.response?.status === 410) return false
      if (state.data && (!state.data.verification || state.data.verification.phase === 'verified')) return false
      return state.data?.verification?.phase === 'checking' ? 800 : 2000
    },
  })
  const ended = isAxiosError(status.error) && status.error.response?.status === 410
  const data = status.data
  return <main className="admin-ui mobile-verification">
    <section>
      <h1><ShieldCheck size={22} />安全验证</h1>
      {!ticket ? <p role="status">请从钉钉「家人」群的最新验证通知打开此页。链接最长有效 10 分钟。</p>
        : ended ? <p role="status">验证链接已失效或本次验证已结束，请查看最新的任务状态。</p>
        : data?.verification ? <VerificationPanel name={data.name} state={data.verification}
          endpoint={endpoint} ticket={ticket} onEnded={status.refetch} />
        : data ? <><strong>{data.name}</strong><p role="status">{data.message}</p></>
        : status.error ? <p role="alert">暂时无法连接工作台，请检查手机网络。正在重试…</p>
        : <p role="status">正在读取验证状态…</p>}
    </section>
  </main>
}
