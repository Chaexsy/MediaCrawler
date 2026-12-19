import { useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { ImageOff } from 'lucide-react'
import api from '@/lib/api'
import { errorText } from './TaskForm'

interface ImageItem {
  url: string
  source: 'local' | 'remote' | 'minio'
}

function Thumbnail({ image, index }: { image: ImageItem; index: number }) {
  const [failed, setFailed] = useState(false)
  return (
    <figure className="record-image">
      {failed ? (
        <div className="image-unavailable">
          <ImageOff size={24} />
          <span>图片链接已失效或暂不可用</span>
        </div>
      ) : (
        <a
          href={image.url}
          target="_blank"
          rel="noopener noreferrer"
          aria-label={`查看原图 ${index + 1}`}
        >
          <img
            src={image.url}
            alt={`采集图片 ${index + 1}`}
            loading="lazy"
            referrerPolicy="no-referrer"
            onError={() => setFailed(true)}
          />
        </a>
      )}
      <figcaption>
        图片 {index + 1} · {image.source === 'minio' ? 'MinIO' : image.source === 'local' ? '已保存' : '平台图片'}
        {failed && (
          <a href={image.url} target="_blank" rel="noopener noreferrer">
            打开链接
          </a>
        )}
      </figcaption>
    </figure>
  )
}

export function RecordImages({
  platform,
  kind,
  id,
}: {
  platform: string
  kind: string
  id: number
}) {
  const query = useQuery({
    queryKey: ['record-images', platform, kind, id],
    queryFn: async ({ signal }) =>
      (
        await api.get<{ images: ImageItem[] }>(
          `/data/records/${platform}/${id}/images`,
          { params: { kind }, signal },
        )
      ).data,
  })
  if (query.error) return <p role="alert">{errorText(query.error)}</p>
  if (!query.data) return <p className="muted">正在加载图片…</p>
  if (!query.data.images.length)
    return <p className="muted">该记录未保存图片</p>
  return (
    <div className="record-gallery">
      {query.data.images.map((image, index) => (
        <Thumbnail key={image.url} image={image} index={index} />
      ))}
    </div>
  )
}
