import { useEffect, useState } from 'react'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import {
  ChevronLeft,
  ChevronRight,
  Database,
  Download,
  Trash2,
} from 'lucide-react'
import { DataExplorerDialog } from '@/components/data/DataExplorerDialog'
import api, {
  taskApi,
  type AccountRecord,
  type Capability,
  type TaskRecord,
} from '@/lib/api'
import { errorText } from './TaskForm'
import { DeleteTask, canDelete } from './DeleteTask'
import { Modal } from './Modal'
import { DeleteRecords } from './DeleteRecords'
import { RecordImages } from './RecordImages'
import { RawResponses } from './RawResponses'
import { RecordSources } from './Workbuddy'

interface ResultsPage {
  items: Record<string, unknown>[]
  total: number
  original_total?: number
}
const fieldLabels: Record<string, string> = {
  id: '记录编号',
  bird_category: '事件分类',
  bird_reward: '寻鸟酬谢',
  bird_ai_status: '模型校阅状态',
  bird_species: '提及鸟种',
  bird_priority: '线索优先级',
  bird_tags: '事件标签',
  bird_method: '分类方式',
  bird_details: '事件特征与依据',
  bird_review: '分类待复核',
  bird_updated_at: '分类更新时间',
  bird_revision: '治理版本',
  identical_count: '相同文案原帖数（含本帖）',
  title: '标题',
  desc: '正文',
  content: '正文',
  nickname: '昵称',
  user_nickname: '昵称',
  location: '笔记地点',
  ip_location: 'IP 属地',
  app_location_label: 'App 地点（人工核对）',
  province: '省 / 自治区 / 直辖市',
  city: '城市',
  region_source: '地区来源',
  region_evidence: '地区识别依据',
  note_id: '内容 ID',
  aweme_id: '视频 ID',
  video_id: '视频 ID',
  content_id: '内容 ID',
  dynamic_id: '动态 ID',
  text: '正文',
  content_text: '正文',
  comment_id: '评论 ID',
  source_keyword: '来源关键词',
  liked_count: '点赞数',
  comment_count: '评论数',
  comments_count: '评论数',
  collected_count: '收藏数',
  share_count: '分享数',
  note_url: '内容链接',
  aweme_url: '视频链接',
  time: '发布时间',
  create_time: '发布时间',
  publish_time: '发布时间',
  tag_list: '标签',
  image_list: '图片列表',
  image_object_keys: 'MinIO 图片 Key',
  video_object_key: 'MinIO 视频 Key',
  data_source: '数据来源',
  workbuddy_keywords: 'Workbuddy 命中关键词',
  workbuddy_first: '任务收录前已由 Workbuddy 入库',
  video_preview_key: 'MinIO 视频预览图 Key',
  video_preview_source: '视频预览图来源',
  media_status: '图片存储状态',
  media_updated_at: '图片更新时间',
  video_url: '视频链接',
  add_ts: '首次采集时间',
  last_modify_ts: '最近变更时间',
  lead_status: '线索状态',
  withdrawn: '原帖撤回',
  content_version: '内容版本',
  last_update_time: '内容更新时间',
  parent_comment_id: '父评论 ID',
  sub_comment_count: '子评论数',
}
const regionSources: Record<string, string> = {
  workbuddy: 'Workbuddy 地点',
  app_location: 'App 地点（人工核对）',
  place: '平台地点',
  content: '内容文本提及',
  ip_location: 'IP 属地',
}
const leadStates: Record<string, string> = {
  pending: '待核实', review: '待复核', verified: '已核实有效', resolved: '已解决', dismissed: '已排除', withdrawn: '已撤回',
}
const categories = ['丢失寻鸟', '捡拾收留', '现场目击', '一般求助', '普通送养', '其他无关', '无法判断']

function CategoryReview({ platform, kind, row, update }: {
  platform: string
  kind: string
  row: Record<string, unknown>
  update: (row: Record<string, unknown>) => void
}) {
  const query = useQueryClient()
  const [category, setCategory] = useState(String(row.bird_category || ''))
  const [reward, setReward] = useState(String(row.bird_reward || ''))
  const [reason, setReason] = useState('')
  const review = useMutation({
    mutationFn: async () => (await api.post(`/data/records/${platform}/${kind}/${row.id}/category`, {
      category, reward: category === '丢失寻鸟' && reward ? reward : null,
      reason: reason.trim(), updated_at: row.bird_updated_at, source_ts: row.last_modify_ts,
    })).data,
    onSuccess: values => {
      update({ ...row, ...values })
      setReason('')
      query.invalidateQueries({ queryKey: ['records'] })
      query.invalidateQueries({ queryKey: ['record-regions'] })
    },
  })
  return <section className="config-summary lead-review">
    <strong>事件分类 · {String(row.bird_category || '待治理')}{!!row.bird_review && ' · 待复核'}</strong>
    <small>{[row.bird_reward, row.bird_species, row.bird_tags, row.bird_method].filter(Boolean).join(' · ')}</small>
    {!!row.bird_details && <p>{displayValue('bird_details', row.bird_details)}</p>}
    <div className="task-actions">
      <select aria-label="复核事件分类" value={category} onChange={e => setCategory(e.target.value)}>
        <option value="">选择分类</option>
        {categories.map(name => <option key={name}>{name}</option>)}
      </select>
      {category === '丢失寻鸟' && <select aria-label="复核寻鸟酬谢" value={reward} onChange={e => setReward(e.target.value)}>
        <option value="">自动判断酬谢</option>
        <option>有偿</option><option>无偿</option><option>未说明</option>
      </select>}
      <input aria-label="分类依据" value={reason} maxLength={300} placeholder="填写分类依据" onChange={e => setReason(e.target.value)} />
      <button className="primary" disabled={!category || !reason.trim() || review.isPending} onClick={() => review.mutate()}>确认分类</button>
    </div>
    {review.error && <p role="alert">{errorText(review.error)}</p>}
    {review.isSuccess && !reason && <small role="status">分类已保存</small>}
  </section>
}

interface Revision {
  version: number
  status: string
  reason: string
  changed_at: string
  response_id?: string
  fields: string[]
}

function LeadReview({ platform, row, update }: {
  platform: string
  row: Record<string, unknown>
  update: (row: Record<string, unknown>) => void
}) {
  const query = useQueryClient()
  const path = `/leads/${platform}/${row.id}`
  const [status, setStatus] = useState('')
  const [reason, setReason] = useState('')
  const history = useQuery({ queryKey: ['lead-history', path, row.content_version],
    queryFn: async () => (await api.get<{ version: number; items: Revision[] }>(`${path}/history`)).data })
  const review = useMutation({
    mutationFn: async () => (await api.post(`${path}/review`, { version: row.content_version, status, reason: reason.trim() })).data,
    onSuccess: result => {
      update({ ...row, lead_status: result.status, content_version: result.version, withdrawn: result.withdrawn, last_modify_ts: result.last_modify_ts })
      setReason('')
      setStatus('')
      query.invalidateQueries({ queryKey: ['records'] })
      query.invalidateQueries({ queryKey: ['keyword-yield'] })
    },
  })
  const stale = history.data && history.data.version !== row.content_version
  return <section className="config-summary lead-review">
    <strong>线索复核 · {leadStates[String(row.lead_status)]} · 版本 {String(row.content_version)}</strong>
    <div className="task-actions">
      <select aria-label="复核结论" value={status} onChange={event => setStatus(event.target.value)}>
        <option value="">选择复核结论</option>
        {Object.entries(leadStates).filter(([key]) => key !== 'review' && key !== row.lead_status).map(([key, name]) =>
          <option key={key} value={key}>{name}</option>)}
      </select>
      <input aria-label="复核依据" value={reason} maxLength={500} placeholder="填写复核依据" onChange={event => setReason(event.target.value)} />
      <button className="primary" disabled={!history.data || stale || !status || !reason.trim() || review.isPending}
        onClick={() => review.mutate()}>保存复核</button>
    </div>
    {['resolved', 'dismissed', 'withdrawn'].includes(status) && <small>业务端同步后将关闭这条线索的公开详情和媒体。</small>}
    {status && ['resolved', 'dismissed', 'withdrawn'].includes(String(row.lead_status)) && ['pending', 'verified'].includes(status) &&
      <small>同步后这条线索可恢复展示，运营隐藏设置仍生效。</small>}
    {stale && <p role="alert">内容有更新，请重新打开详情核对。</p>}
    {(review.error || history.error) && <p role="alert">{errorText(review.error || history.error)}</p>}
    {!!history.data?.items.length && <details><summary>最近变更记录</summary>
      {history.data.items.map(item => <p key={item.version}>
        {new Date(item.changed_at).toLocaleString('zh-CN', { timeZone: 'Asia/Shanghai' })} · 版本 {item.version} · {leadStates[item.status]} · {item.reason}
        <small>{item.fields.map(field => fieldLabels[field] || field).join('、')}{item.response_id && ` · 响应 ${item.response_id}`}</small>
      </p>)}
    </details>}
  </section>
}

function displayValue(key: string, value: unknown) {
  if (key === 'data_source') return value === 'both' ? 'Glimmer、Workbuddy' : value === 'workbuddy' ? 'Workbuddy' : 'Glimmer'
  if (key === 'workbuddy_keywords' && value) return JSON.parse(String(value)).join('、') || '—'
  if (key === 'workbuddy_first') return value ? '是' : '否'
  if (key === 'lead_status') return leadStates[String(value)] || String(value)
  if (key === 'withdrawn') return value ? '是' : '否'
  if (['province', 'city', 'region_source'].includes(key) && !value) return '未识别'
  if (value === null || value === undefined || value === '') return '—'
  if (key === 'bird_review') return value ? '是' : '否'
  if (key === 'bird_details') {
    const details = JSON.parse(String(value)) as Record<string, string | string[]>
    return Object.entries(details).map(([label, item]) => `${label} · ${Array.isArray(item) ? item.join('、') : item}`).join('　')
  }
  if (key === 'image_object_keys' && Array.isArray(value)) return value.join('、') || '—'
  if (key === 'video_preview_source') return value === 'first_frame' ? '视频首帧' : '静态封面'
  if (key === 'media_status') {
    const states: Record<string, string> = { ready: '已保存', pending: '待保存', partial: '已部分保存', missing: '缺少可用图片', failed: '上传失败', expired: '授权已变化', none: '无图片' }
    return states[String(value)] ?? String(value)
  }
  if (key === 'region_source') return regionSources[String(value)] || String(value)
  if (
    [
      'time',
      'create_time',
      'add_ts',
      'last_modify_ts',
      'media_updated_at',
      'bird_updated_at',
      'last_update_time',
    ].includes(key) &&
    Number(value)
  ) {
    const n = Number(value)
    return new Date(n > 1e11 ? n : n * 1000).toLocaleString('zh-CN')
  }
  return String(value)
}
export function Results({
  tasks,
  accounts,
  caps,
  initialTask,
}: {
  tasks: TaskRecord[]
  accounts: AccountRecord[]
  caps: Capability[]
  initialTask?: TaskRecord
}) {
  const [platform, setPlatform] = useState(initialTask?.platform || 'xhs'),
    [task, setTask] = useState(initialTask?.task_id || '')
  const [kind, setKind] = useState('content'),
    [keyword, setKeyword] = useState(''),
    [account, setAccount] = useState(''),
    [offset, setOffset] = useState(0)
  const [province, setProvince] = useState('')
  const [city, setCity] = useState('')
  const [leadStatus, setLeadStatus] = useState('')
  const [source, setSource] = useState('')
  const [category, setCategory] = useState('')
  const [reward, setReward] = useState('')
  const [reviewOnly, setReviewOnly] = useState(false)
  const [priorityFirst, setPriorityFirst] = useState(false)
  const [deduplicate, setDeduplicate] = useState(true)
  const hasLeads = kind === 'content' && ['xhs', 'dy', 'wb'].includes(platform)
  const canDeduplicate = hasLeads || (kind === 'content' && platform === 'tieba')
  const [rawOpen, setRawOpen] = useState(false)
  const managedPlatform = caps.some((capability) => capability.platform === platform)
  const platformChoices = [
    ...caps,
    ...[
      { platform: 'bili', label: '哔哩哔哩' },
      { platform: 'ks', label: '快手' },
      { platform: 'zhihu', label: '知乎' },
    ].filter((entry) => !caps.some((capability) => capability.platform === entry.platform)),
  ]
  const [preview, setPreview] = useState<Record<string, unknown>>(),
    [deleting, setDeleting] = useState(false)
  const [selection, setSelection] = useState<{ scope: string; ids: number[] }>({
    scope: '',
    ids: [],
  })
  const [deletingIds, setDeletingIds] = useState<number[]>()
  const catalog = useQuery({
    queryKey: ['result-tasks', platform],
    queryFn: async ({ signal }) => {
      const rows: TaskRecord[] = []
      let total = 0
      do {
        const { data } = await api.get<{ items: TaskRecord[]; total: number }>(
          '/tasks',
          { params: { platform, limit: 200, offset: rows.length }, signal },
        )
        rows.push(...data.items)
        total = data.total
        if (!data.items.length) break
      } while (rows.length < total)
      return rows
    },
  })
  const current = useQuery({
    queryKey: ['task', task],
    enabled: !!task,
    queryFn: async () => (await taskApi.get(task)).data,
    refetchInterval: 5000,
  })
  const params = new URLSearchParams({ kind, platform })
  if (hasLeads && source) params.set('source', source)
  if (category) params.set('bird_category', category)
  if (category === '丢失寻鸟' && reward) params.set('bird_reward', reward)
  if (reviewOnly) params.set('bird_review', 'true')
  if (priorityFirst) params.set('priority_first', 'true')
  if (hasLeads && leadStatus) params.set('lead_status', leadStatus)
  if (keyword) params.set('keyword', keyword)
  if (account) params.set('account_id', account)
  if (province) params.set('province', province)
  if (city) params.set('city', city)
  const regionParams = new URLSearchParams(params)
  regionParams.delete('city')
  if (task) regionParams.set('task_id', task)
  const regionOptions = useQuery({
    queryKey: ['record-regions', regionParams.toString()],
    queryFn: async ({ signal }) => (await api.get<{ provinces: string[]; cities: string[] }>(
      '/data/regions?' + regionParams.toString(), { signal },
    )).data,
    refetchInterval: 15000,
  })
  if (canDeduplicate && deduplicate) params.set('deduplicate', 'true')
  const uri =
    (task ? `/tasks/${task}/results` : '/data/records') +
    '?' +
    params.toString()
  const page = useQuery({
    queryKey: ['records', uri, offset],
    queryFn: async ({ signal }) =>
      (
        await api.get<ResultsPage>(uri, {
          params: { limit: 20, offset },
          signal,
        })
      ).data,
    refetchInterval: 8000,
  })
  const scope = uri + '&offset=' + offset
  const pageIds = page.data?.items.map((row) => Number(row.id)) || []
  const selected =
    selection.scope === scope
      ? selection.ids.filter((id) => pageIds.includes(id))
      : []
  useEffect(() => {
    setSelection({ scope, ids: [] })
  }, [scope])
  useEffect(() => {
    if (page.data && offset && offset >= page.data.total) {
      setOffset(Math.max(0, Math.ceil(page.data.total / 20) - 1) * 20)
    }
  }, [page.data, offset])
  const exportPath =
    '/api/' +
    (task ? `tasks/${task}/export` : 'data/records') +
    '?' +
    params.toString()
  return (
    <section className="task-panel results-panel">
      <div className="task-heading">
        <div>
          <h2>{current.data?.name || '采集数据库'}</h2>
          <small>
            {task
              ? '当前任务关联的内容与评论'
              : '全部平台记录，包含历史采集数据'}
          </small>
        </div>
        <div className="task-actions">
          <button onClick={() => setRawOpen(true)}>原始响应</button>
          <DataExplorerDialog />
        </div>
      </div>
      <div className="task-grid results-filters">
        <label>
          平台
          <select
            value={platform}
            onChange={(e) => {
              setPlatform(e.target.value)
              setLeadStatus('')
              setTask('')
              setAccount('')
              setKind('content')
              setProvince('')
              setCity('')
              setOffset(0)
            }}
          >
            {platformChoices.map((c) => (
              <option key={c.platform} value={c.platform}>
                {c.label}
              </option>
            ))}
          </select>
        </label>
        {hasLeads && <label>数据来源
          <select value={source} onChange={e => {
            setSource(e.target.value)
            setOffset(0)
            setProvince('')
            setCity('')
          }}>
            <option value="">全部来源</option>
            <option value="glimmer">Glimmer 在线采集</option>
            <option value="workbuddy">Workbuddy 本地导入</option>
            <option value="both">多来源共同发现</option>
          </select>
        </label>}
        <label>
          任务
          <select
            aria-label="任务"
            value={task}
            onChange={(e) => {
              setTask(e.target.value)
              setProvince('')
              setCity('')
              setOffset(0)
            }}
          >
            <option value="">全部数据（含历史）</option>
            {(catalog.data || tasks)
              .filter((t) => t.platform === platform && t.purpose === 'crawl')
              .map((t) => (
                <option key={t.task_id} value={t.task_id}>
                  {t.name}
                </option>
              ))}
          </select>
        </label>
        <label>
          采集账号
          <select
            value={account}
            onChange={(e) => {
              setAccount(e.target.value)
              setOffset(0)
            }}
          >
            <option value="">全部账号</option>
            {accounts
              .filter((a) => a.platform === platform)
              .map((a) => (
                <option key={a.account_id} value={a.account_id}>
                  {a.name}
                </option>
              ))}
          </select>
        </label>
        <label>
          搜索内容
          <input
            value={keyword}
            onChange={(e) => {
              setKeyword(e.target.value)
              setOffset(0)
            }}
            placeholder="来源关键词、标题或正文"
          />
        </label>
        <label>事件分类
          <select value={category} onChange={event => {
            setCategory(event.target.value)
            setReward('')
            setProvince('')
            setCity('')
            setOffset(0)
          }}>
            <option value="">全部分类</option>
            {categories.map(name => <option key={name}>{name}</option>)}
          </select>
        </label>
        {category === '丢失寻鸟' && <label>寻鸟酬谢
          <select value={reward} onChange={event => {
            setReward(event.target.value)
            setProvince('')
            setCity('')
            setOffset(0)
          }}>
            <option value="">全部酬谢情况</option>
            <option>有偿</option><option>无偿</option><option>未说明</option>
          </select>
        </label>}
        {hasLeads && <label>线索状态
          <select value={leadStatus} onChange={event => { setLeadStatus(event.target.value); setOffset(0) }}>
            <option value="">全部状态</option>
            {Object.entries(leadStates).map(([key, label]) => <option key={key} value={key}>{label}</option>)}
          </select>
        </label>}
        <label>
          省份
          <select value={province} onChange={(e) => {
            setProvince(e.target.value)
            setCity('')
            setOffset(0)
          }}>
            <option value="">全部省份</option>
            <option value="__unknown__">未识别省份</option>
            {Array.from(new Set([...(regionOptions.data?.provinces || []), ...(province && province !== '__unknown__' ? [province] : [])])).map((name) => (
              <option key={name} value={name}>{name}</option>
            ))}
          </select>
        </label>
        <label>
          城市
          <select value={city} onChange={(e) => {
            setCity(e.target.value)
            setOffset(0)
          }}>
            <option value="">全部城市</option>
            <option value="__unknown__">未识别城市</option>
            {Array.from(new Set([...(regionOptions.data?.cities || []), ...(city && city !== '__unknown__' ? [city] : [])])).map((name) => (
              <option key={name} value={name}>{name}</option>
            ))}
          </select>
        </label>
      </div>
      <div className="table-toolbar results-toolbar">
        <div className="segmented" aria-label="记录类型">
          {[
            ['content', '内容'],
            ['comments', '评论'],
            ...(platform === 'bili' ? [['dynamics', '动态']] : []),
          ].map(([v, l]) => (
            <button
              key={v}
              aria-pressed={kind === v}
              onClick={() => {
                setKind(v)
                setOffset(0)
              }}
            >
              {l}
            </button>
          ))}
        </div>
        <label className="task-checks">
          <input type="checkbox" checked={reviewOnly} onChange={event => {
            setReviewOnly(event.target.checked)
            setOffset(0)
          }} />分类待复核
        </label>
        <label className="task-checks">
          <input type="checkbox" checked={priorityFirst} onChange={event => {
            setPriorityFirst(event.target.checked)
            setOffset(0)
          }} />高价值线索优先
        </label>
        {canDeduplicate && (
          <label className="task-checks" title="标题和正文完全相同的原帖仅显示一条，导出与列表一致。取消勾选可查看所有原帖。">
            <input type="checkbox" checked={deduplicate} onChange={event => {
              setDeduplicate(event.target.checked)
              setOffset(0)
            }} />
            合并相同文案
          </label>
        )}
        <span className="muted">
          {page.data ? `${page.data.total.toLocaleString()} 条记录` : '查询中…'}
          {page.data?.original_total !== undefined && ` · 原帖 ${page.data.original_total.toLocaleString()} 条`}
        </span>
        <div className="task-actions">
          <button
            className="danger-text"
            disabled={!managedPlatform || !selected.length}
            onClick={() => setDeletingIds(selected)}
          >
            <Trash2 size={15} />
            批量删除{selected.length ? `（${selected.length}）` : ''}
          </button>
          <a className="button-link" href={exportPath + '&format=csv'}>
            <Download size={15} />
            CSV
          </a>
          <a className="button-link" href={exportPath + '&format=json'}>
            JSON
          </a>
          {task && (
            <button
              className="danger-text"
              disabled={!current.data || !canDelete(current.data)}
              title="清理任务全部内容与评论，并重置进度"
              onClick={() => setDeleting(true)}
            >
              <Trash2 size={15} />
              删除任务数据
            </button>
          )}
        </div>
      </div>
      {(page.error || catalog.error || current.error || regionOptions.error) && (
        <p role="alert">
          {errorText(page.error || catalog.error || current.error || regionOptions.error)}
        </p>
      )}
      <div className="table-scroll">
        <table className="admin-table result-table">
          <thead>
            <tr>
              <th className="selection-cell">
                <input
                  type="checkbox"
                  aria-label="选择本页全部数据"
                  checked={
                    !!pageIds.length && selected.length === pageIds.length
                  }
                  ref={(element) => {
                    if (element)
                      element.indeterminate =
                        selected.length > 0 && selected.length < pageIds.length
                  }}
                  disabled={!managedPlatform || !pageIds.length}
                  onChange={(e) =>
                    setSelection({
                      scope,
                      ids: e.target.checked ? pageIds : [],
                    })
                  }
                />
              </th>
              <th>{kind === 'comments' ? '评论内容' : '内容标题 / 摘要'}</th>
              <th>事件分类</th>
              <th>{kind === 'comments' ? '评论者' : '作者'}</th>
              <th>省份</th>
              <th>城市</th>
              {platform === 'xhs' && kind === 'content' && <th>笔记地点</th>}
              <th>发布时间</th>
              <th>来源 / 关联 ID</th>
              <th>操作</th>
            </tr>
          </thead>
          <tbody>
            {page.data?.items.map((row) => {
              const timeKey =
                ['time', 'create_time', 'publish_time'].find((k) => row[k]) ||
                'time'
              return (
                <tr key={String(row.id)}>
                  <td className="selection-cell">
                    <input
                      type="checkbox"
                      aria-label={`选择记录 ${row.id}`}
                      checked={selected.includes(Number(row.id))}
                      disabled={!managedPlatform}
                      onChange={(e) =>
                        setSelection({
                          scope,
                          ids: e.target.checked
                            ? [...selected, Number(row.id)]
                            : selected.filter((id) => id !== Number(row.id)),
                        })
                      }
                    />
                  </td>
                  <td>
                    <button
                      className="text-button record-title"
                      onClick={() => setPreview(row)}
                    >
                      {String(row.title || row.content || row.desc || row.content_text || row.text || '无标题')}
                    </button>
                    <small className="cell-secondary">
                      {String(
                        row.comment_id || row.note_id || row.aweme_id || row.video_id || row.content_id || row.dynamic_id || '',
                      )}
                      {hasLeads && ` · ${displayValue('lead_status', row.lead_status)}`}
                      {Number(row.identical_count) > 1 && ` · 同文 ${row.identical_count} 条`}
                    </small>
                  </td>
                  <td>
                    <strong>{[row.bird_category || '待治理', row.bird_reward].filter(Boolean).join(' · ')}</strong>
                    {!!row.bird_review && <small className="cell-secondary">分类待复核</small>}
                    <small className="cell-secondary">{[row.bird_species, row.bird_tags].filter(Boolean).join(' · ')}</small>
                  </td>
                  <td>{String(row.nickname || row.user_nickname || '—')}</td>
                  <td>
                    {displayValue('province', row.province)}
                    {!!row.ip_location && <small className="cell-secondary">IP 属地 · {String(row.ip_location)}</small>}
                  </td>
                  <td>
                    {row.region_source === 'ip_location' && !row.city ? '属地仅到省级' : displayValue('city', row.city)}
                    {!!row.region_source && (
                      <small className="cell-secondary">{displayValue('region_source', row.region_source)}</small>
                    )}
                  </td>
                  {platform === 'xhs' && kind === 'content' && (
                    <td>
                      {String(row.location || '—')}
                      {!!row.app_location_label && (
                        <small className="cell-secondary">
                          人工核对 · {String(row.app_location_label)}
                        </small>
                      )}
                    </td>
                  )}
                  <td>{displayValue(timeKey, row[timeKey])}</td>
                  <td>
                    {hasLeads && <strong className="cell-secondary">{displayValue('data_source', row.data_source)}</strong>}
                    {!!row.workbuddy_first && <small className="cell-secondary">全库已有 · Workbuddy 首次收录</small>}
                    {String(
                      row.source_keyword || row.note_id || row.aweme_id || '—',
                    )}
                  </td>
                  <td>
                    <div className="row-actions">
                      <button
                        className="text-button"
                        onClick={() => setPreview(row)}
                      >
                        预览
                      </button>
                      <button
                        className="text-button danger-text"
                        disabled={!managedPlatform}
                        aria-label={`删除记录 ${row.id}`}
                        onClick={() => setDeletingIds([Number(row.id)])}
                      >
                        删除
                      </button>
                    </div>
                  </td>
                </tr>
              )
            })}
          </tbody>
        </table>
      </div>
      {page.data?.total === 0 && (
        <div className="empty">
          <Database size={32} />
          <h3>暂无匹配数据</h3>
          <p>可调整筛选条件，或查看任务日志中的采集进度。</p>
        </div>
      )}
      <footer className="pagination">
        <span>每页 20 条</span>
        <div>
          <button
            aria-label="上一页"
            disabled={!offset}
            onClick={() => setOffset(Math.max(0, offset - 20))}
          >
            <ChevronLeft size={16} />
          </button>
          <span>
            {offset / 20 + 1} /{' '}
            {Math.max(1, Math.ceil((page.data?.total || 0) / 20))}
          </span>
          <button
            aria-label="下一页"
            disabled={offset + 20 >= (page.data?.total || 0)}
            onClick={() => setOffset(offset + 20)}
          >
            <ChevronRight size={16} />
          </button>
        </div>
      </footer>
      {rawOpen && <RawResponses platform={platform} task={task} onClose={() => setRawOpen(false)} />}
      {preview && (
        <Modal title="数据详情" wide onClose={() => setPreview(undefined)}>
          <CategoryReview platform={platform} kind={kind} row={preview} update={setPreview} />
          {hasLeads && <LeadReview platform={platform} row={preview} update={setPreview} />}
          {hasLeads && !preview.withdrawn && <RecordSources platform={platform} id={Number(preview.id)} video={!!preview.video_object_key} />}
          <div className="record-region" aria-label="地区标记">
            <div><small>省份</small><strong>{displayValue('province', preview.province)}</strong></div>
            <div><small>城市</small><strong>{preview.region_source === 'ip_location' && !preview.city ? '属地仅到省级' : displayValue('city', preview.city)}</strong></div>
            <div><small>地区来源</small><strong>{displayValue('region_source', preview.region_source)}</strong></div>
          </div>
          {kind !== 'dynamics' && <>
          <h3>图片列表</h3>
          <RecordImages
            platform={platform}
            kind={kind}
            id={Number(preview.id)}
          />
          </>}
          <dl className="record-fields">
            {Object.entries(preview)
              .filter(
                ([k]) => !['xsec_token', 'image_list', 'pictures', 'bird_details', 'bird_category', 'bird_species', 'bird_tags', 'bird_method', 'bird_review'].includes(k),
              )
              .map(([k, v]) => (
                <div key={k}>
                  <dt>{fieldLabels[k] || k}</dt>
                  <dd>{displayValue(k, v)}</dd>
                </div>
              ))}
          </dl>
        </Modal>
      )}
      {deletingIds && (
        <DeleteRecords
          platform={platform}
          kind={kind}
          ids={deletingIds}
          taskId={task}
          onClose={() => setDeletingIds(undefined)}
          onDone={() => {
            setDeletingIds(undefined)
            setSelection({ scope: '', ids: [] })
            setPreview(undefined)
          }}
        />
      )}
      {deleting && current.data && (
        <DeleteTask
          task={current.data}
          dataOnly
          onClose={() => setDeleting(false)}
          onDone={() => {
            setDeleting(false)
            setOffset(0)
          }}
        />
      )}
    </section>
  )
}
