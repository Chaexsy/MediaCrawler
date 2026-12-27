import { useQuery } from '@tanstack/react-query'
import api from '@/lib/api'
import './douyin-pc.css'

export const pcLabels = {
  online: '在线', connecting: '连接中', proxy: '代理异常', browser: '浏览器异常',
  offline: '离线', busy: '执行中', stopped: '已停止', starting: '启动中', stopping: '停止中',
}

export interface DeviceStatus {
  state: keyof typeof pcLabels
  online: boolean
  version: string | null
  desired_running: boolean | null
  process_id: number | null
  manager_pid: number | null
  hostname: string | null
  can_control: boolean
  control_error: string | null
  proxy_ready: boolean
  browser_ready: boolean
  playwright?: string | null
  browser?: string | null
  affected: { task_id: string; name: string; status: string; purpose: string; scheduled: boolean }[]
  error: string | null
  last_heartbeat: string | null
  current: { account: string; task: string; task_id: string; target: string; shard: number; page: number; purpose: string } | null
}

export function useDouyinPC() {
  return useQuery({
    queryKey: ['douyin-pc'],
    queryFn: async () => (await api.get<DeviceStatus>('/workers/douyin-pc/status')).data,
    refetchInterval: 5000,
    retry: 1,
  })
}

export function DouyinPC() {
  const { data, isError } = useDouyinPC()
  const current = data?.current
  return <div className="dy-pc" role="status" data-state={isError ? 'offline' : data?.state}>
    <strong>抖音 · 本地 PC</strong>
    <span>{isError ? '状态读取失败' : data ? pcLabels[data.state] : '连接中'}</span>
    {!isError && data?.error && <span>{data.error}</span>}
    {!isError && current && <span>{current.account} · {current.task} · 分片 {current.shard} · 第 {current.page} 页</span>}
    {data?.last_heartbeat && <small>最近心跳 {new Date(data.last_heartbeat).toLocaleString('zh-CN', { hour12: false })}</small>}
  </div>
}
