import { useQuery } from '@tanstack/react-query'
import api from '@/lib/api'

export function LoginQR({ task, shard }: { task: string; shard: string }) {
  const url = `/tasks/${task}/qrcode`
  const result = useQuery({
    queryKey: ['qr', task, shard],
    queryFn: async ({ signal }) =>
      (await api.get(url + '/status', { params: { shard_id: shard }, signal })).data,
    refetchInterval: 2000,
  })
  return result.data?.ready ? (
    <figure className="qr-code">
      <img
        width="180"
        height="180"
        src={'/api' + url + '?shard_id=' + shard + '&v=' + result.data.updated_at}
        alt="平台登录二维码"
      />
      <figcaption>用平台 App 扫码，并在手机上确认登录。</figcaption>
    </figure>
  ) : (
    <small>{result.isError ? '二维码状态读取失败，正在重试…' : '正在获取平台二维码…'}</small>
  )
}
