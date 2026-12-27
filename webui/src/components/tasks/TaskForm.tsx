import { useState } from 'react'
import { useQuery, useMutation, useQueryClient } from '@tanstack/react-query'
import { isAxiosError } from 'axios'
import api, {
  accountLabel,
  taskApi,
  type Capability,
  type AccountRecord,
  type ProxyPoolRecord,
  type TaskCreatePayload,
  type TaskRecord,
  type ScheduleMode,
} from '@/lib/api'
import { KeywordGroups, initialKeywordGroups, keywordPayload, useKeywordPreview } from './KeywordGroups'
import { ScheduleFields } from './RunSchedule'
import { CitySelect, type CityChoice } from './CitySelect'

export const publishWindows: Record<string, string> = {
  '1': '一天内',
  '7': '一周内',
  '30': '一个月内',
  '180': '半年内',
  '365': '一年内',
}

export function errorText(error: unknown) {
  const detail = isAxiosError(error) ? error.response?.data?.detail : undefined
  if (Array.isArray(detail)) return detail.map((e) => e.msg).join('；')
  return typeof detail === 'string'
    ? detail
    : error instanceof Error
      ? error.message
      : '请求失败'
}
export const modeLabels: Record<string, string> = {
  search: '关键词搜索',
  detail: '内容详情',
  creator: '创作者作品',
}

export function TaskForm({
  caps,
  accounts,
  pools,
  onSave,
  onClose,
  initial,
}: {
  caps: Capability[]
  accounts: AccountRecord[]
  pools: ProxyPoolRecord[]
  onSave: (id: string) => void
  onClose: () => void
  initial?: TaskRecord
}) {
  const client = useQueryClient()
  const options = useQuery({
    queryKey: ['task-options'],
    queryFn: async () => (await api.get('/config/task-options')).data,
  })
  const [platform, setPlatform] = useState(initial?.platform || 'xhs')
  const [selected, setSelected] = useState(initial?.account_ids ?? [])
  const available = accounts.filter(a => a.platform === platform && !a.cleanup_action)
  const hasAccount = selected.length > 0 && selected.every(id => available.some(a => a.account_id === id))
  const managed = ['xhs', 'dy', 'wb'].includes(platform)
  const authorization = initial?.authorization_until
    ? new Date(Date.parse(initial.authorization_until) + 8 * 3600_000).toISOString().slice(0, 19)
    : ''
  const [mode, setMode] = useState(initial?.crawler_type || 'search')
  const [comments, setComments] = useState(
    initial?.storage.enable_comments ?? true,
  )
  const [operator, setOperator] = useState<'any' | 'all'>(
    (initial?.pending_keywords?.filters ?? initial?.filters)?.keyword_operator === 'all' ? 'all' : 'any',
  )
  const [groups, setGroups] = useState(() => initialKeywordGroups(initial))
  const keywords = keywordPayload(groups, operator)
  const preview = useKeywordPreview(keywords, mode === 'search')
  const canSave = (hasAccount || !selected.length && !initial?.run_number) && (mode !== 'search' || !!preview.plan)
  const initialCity = initial?.filters.city
    ? {
        name: String(initial.filters.city),
        code: initial.filters.city_code
          ? String(initial.filters.city_code)
          : undefined,
      }
    : undefined
  const [city, setCity] = useState<CityChoice | undefined>(initialCity)
  const legacyDates = !!(initial?.filters.date_from || initial?.filters.date_to)
  const initialPeriod = String(
    initial?.filters.published_within ||
      (legacyDates
        ? 'legacy'
        : initial?.filters.time_range === '0'
          ? ''
          : initial?.filters.time_range || ''),
  )
  const [period, setPeriod] = useState(initialPeriod)
  const save = useMutation({
    mutationFn: (cfg: TaskCreatePayload) =>
      initial
        ? taskApi.update(initial.task_id, cfg, initial.config_fingerprint)
        : taskApi.create(cfg),
    onSuccess: (r) => {
      client.setQueryData(['task', r.data.task_id], r.data)
      void client.invalidateQueries({ queryKey: ['records'] })
      void client.invalidateQueries({ queryKey: ['overview'] })
      onSave(r.data.task_id)
    },
  })
  const cap = caps.find((c) => c.platform === platform)
  const fields =
    mode === 'search'
      ? (cap?.fields.filter((f) => f.supported && f.key !== 'time_range') ?? [])
      : []
  return (
    <form
      className="task-form create-form"
      onSubmit={(e) => {
        e.preventDefault()
        if (!canSave) return
        const data = new FormData(e.currentTarget)
        const str = (k: string) => String(data.get(k) ?? '')
        const targets =
          mode === 'search'
            ? [
                ...new Set(
                  keywords.keyword_groups.flatMap((group) =>
                    group.terms.map((term) => term.trim()),
                  ),
                ),
              ]
            : str('targets')
                .split(/[,，\n]/)
                .map((s) => s.trim())
                .filter(Boolean)
        // An older task may omit the defaults and keyword groups shown by this form.
        const sameFilters = initial && mode === initial.crawler_type &&
          period === initialPeriod && city?.name === initialCity?.name && city?.code === initialCity?.code &&
          fields.every((field) => str(field.key) === String(initial.filters[field.key] ?? field.values[0]?.value ?? ''))
        const keepFilters = sameFilters && operator === (initial.filters.keyword_operator || 'any') &&
          JSON.stringify(keywords.keyword_groups) === JSON.stringify(keywordPayload(initialKeywordGroups(initial, false), operator).keyword_groups)
        const scheduleMode = str('schedule_mode') as ScheduleMode
        const keepAccountOrder = initial && initial.account_ids.length === selected.length &&
          initial.account_ids.every((id) => selected.includes(id))
        save.mutate({
          name: str('name').trim(),
          platform,
          crawler_type: mode,
          login_type: keepAccountOrder ? initial.login_type : available.find(a => a.account_id === selected[0])?.login_type || 'qrcode',
          targets,
          account_ids: keepAccountOrder ? initial.account_ids : selected,
          proxy_pool_id: platform === 'dy' ? null : str('proxy') || null,
          rotation_groups: mode === 'search' && managed ? keywords.rotation_groups : undefined,
          filters: keepFilters ? initial.filters : sameFilters && mode === 'search' ? {
            ...initial.filters, keyword_operator: operator, keyword_groups: keywords.keyword_groups,
          } : {
            ...Object.fromEntries(fields.map((f) => [f.key, str(f.key)])),
            ...(mode === 'search'
              ? {
                  keyword_operator: operator,
                  keyword_groups: keywords.keyword_groups,
                }
              : {}),
            ...(period && period !== 'legacy'
              ? { published_within: period }
              : {}),
            ...(period === 'legacy'
              ? Object.fromEntries(
                  ['date_from', 'date_to', 'time_range']
                    .filter(
                      (k) =>
                        initial?.filters[k] &&
                        (k !== 'time_range' || mode === 'search'),
                    )
                    .map((k) => [k, initial!.filters[k]]),
                )
              : {}),
            ...(city
              ? {
                  city: city.name,
                  ...(city.code ? { city_code: city.code } : {}),
                }
              : {}),
          },
          content_limit: str('content') ? Number(str('content')) : null,
          comment_limit: Number(str('comments')),
          enable_comments: comments,
          enable_sub_comments: comments && data.has('sub'),
          enable_media: data.has('media'),
          start_page: Number(str('page') || 1),
          request_interval: Number(str('interval')),
          ...(managed && {
            exclude_irrelevant: data.has('exclude_irrelevant'),
            enable_metadata: platform === 'xhs' && data.has('enable_metadata'),
            request_budget: str('request_budget') ? Number(str('request_budget')) : null,
            comment_per_post: Number(str('comment_per_post')) || null,
            comment_per_round: Number(str('comment_per_round')) || null,
            savings_mode: data.has('savings_mode') ? str('savings_mode') as 'apply' | 'observe' : initial?.storage.savings_mode ?? 'observe',
            refresh_budget: Number(str('refresh_budget') || 0),
            authorization_until: str('authorization_until')
              ? new Date(`${str('authorization_until')}+08:00`).toISOString()
              : null,
          }),
          headless: data.has('headless'),
          save_option: str('storage'),
          recovery_policy: str('recovery'),
          schedule_mode: scheduleMode,
          schedule_times: data.getAll('start_time').map(String),
          min_interval_minutes: scheduleMode === 'daily' ? Number(str('minimum')) : null,
          schedule_interval_minutes: scheduleMode === 'interval' ? Number(str('schedule_interval')) : null,
        })
      }}
    >
      <h3>基本信息</h3>
      <div className="task-grid">
        <label>
          任务名称
          <input
            name="name"
            required
            maxLength={255}
            autoFocus
            defaultValue={initial?.name}
          />
        </label>
        <label>
          平台
          <select
            aria-label="平台"
            value={platform}
            disabled={!!initial}
            onChange={(e) => {
              setPlatform(e.target.value)
              setSelected([])
            }}
          >
            {caps.map((c) => (
              <option key={c.platform} value={c.platform}>
                {c.label}
              </option>
            ))}
          </select>
        </label>
        <label>
          采集类型
          <select value={mode} onChange={(e) => setMode(e.target.value)}>
            {cap?.crawler_types.map((m) => (
              <option key={m} value={m}>
                {modeLabels[m]}
              </option>
            ))}
          </select>
        </label>
      </div>
      <ScheduleFields initial={initial} />
      <h3>请求与采集策略</h3>
      <div className="task-grid policy-fields">
        <label>最小请求间隔（秒）
          <input type="number" name="interval" min="2" max="3600" step="0.1"
            defaultValue={initial?.storage.request_interval ?? 5} required />
          {managed && <small>2～3,600 秒。按账号及共享来源计时，平台要求等待更久时优先执行。</small>}
        </label>
        {managed && <>
          <label>每轮业务请求上限
            <input type="number" name="request_budget" min="1" max="1000000"
              placeholder="留空表示不限" defaultValue={initial?.request_budget ?? ''} />
            <small>含重试、人工复核及媒体请求。当前轮已用 {initial?.requests_used ?? 0} 次。</small>
          </label>
          <label>无关内容过滤
            <span><input type="checkbox" name="exclude_irrelevant" defaultChecked={initial?.storage.exclude_irrelevant} /> 过滤已确认的「其他无关」</span>
            <small>7 天内复用判定。存疑内容先由 AI 校阅，仍存疑则保留待复核。</small>
          </label>
          {platform === 'xhs' && <label>地点补查
            <span><input type="checkbox" name="enable_metadata" defaultChecked={initial?.storage.enable_metadata ?? true} /> 缺少地点时按授权补查</span>
            <small>连续 20 次未新增地点将暂停补查，可在账号中心复核恢复。</small>
          </label>}
        </>}
      </div>
      <h3>采集目标</h3>
      {mode === 'search' ? (
        <KeywordGroups
          task={initial}
          preview={preview}
          managed={managed}
          groups={groups}
          operator={operator}
          onChange={setGroups}
          onOperatorChange={setOperator}
        />
      ) : (
        <label>
          {mode === 'detail' ? '内容 ID 或链接' : '创作者 ID 或链接'}
          <textarea
            name="targets"
            defaultValue={
              initial?.crawler_type !== 'search'
                ? initial?.targets.join('\n')
                : ''
            }
            required
            rows={3}
            placeholder="每行一个目标，也支持中文逗号分隔"
          />
        </label>
      )}
      <h3>筛选条件</h3>
      <div className="task-grid" key={platform + mode}>
        {fields.map((f) => (
          <label key={f.key}>
            {f.label}
            <select
              name={f.key}
              aria-label={f.label}
              defaultValue={String(
                initial?.filters[f.key] || f.values[0]?.value || '',
              )}
            >
              {f.values.map((v) => (
                <option key={v.value} value={v.value}>
                  {v.label}
                </option>
              ))}
            </select>
          </label>
        ))}
      </div>
      <div className="task-grid">
        <label>
          发布时间
          <select
            aria-label="发布时间"
            value={period}
            onChange={(e) => setPeriod(e.target.value)}
          >
            <option value="">不限时间</option>
            {Object.entries(publishWindows).map(([value, label]) => (
              <option key={value} value={value}>
                {label}
              </option>
            ))}
            {legacyDates && (
              <option value="legacy">
                保留原日期范围 · {String(initial?.filters.date_from || '不限')}{' '}
                至 {String(initial?.filters.date_to || '不限')}
              </option>
            )}
          </select>
        </label>
        <CitySelect initial={initialCity} onChange={setCity} />
      </div>
      <p className="notice">
        每轮采集按实际启动时间计算范围，定时运行和“运行新一轮”都会更新。暂停继续、登录恢复和重试沿用当轮断点与时间范围。
        一个月、半年、一年按 30、180、365 天计算。小红书的一天、一周、半年直接使用对应的原生筛选，一个月使用半年档后精确过滤，一年使用全部结果后精确过滤。
        城市 / 地点匹配地点、标题、正文和标签，可在日志查看排除原因。
      </p>
      <h3>运行与存储</h3>
      <fieldset>
        <legend>采集账号</legend>
        <div className="task-checks" key={platform}>
          {available.map((a) => (
              <label key={a.account_id}>
                <input
                  type="checkbox"
                  name="account"
                  value={a.account_id}
                  checked={selected.includes(a.account_id)}
                  onChange={e => setSelected(e.target.checked ? [...selected, a.account_id] : selected.filter(id => id !== a.account_id))}
                />
                {accountLabel(a)}
              </label>
            ))}
          {!hasAccount && <small>可先保存草稿，启动前请选择已登录的采集账号。</small>}
        </div>
      </fieldset>
      <div className="task-grid">
        {platform !== 'dy' && <label>
          代理池
          <select name="proxy" defaultValue={initial?.proxy_pool_id || ''}>
            <option value="">直连</option>
            {pools
              .filter((p) => p.enabled || p.pool_id === initial?.proxy_pool_id)
              .map((p) => (
                <option key={p.pool_id} value={p.pool_id}>
                  {p.name}
                </option>
              ))}
          </select>
        </label>}
        <label>
          存储方式
          <select
            name="storage"
            key={options.data?.storage}
            defaultValue={initial?.save_option || options.data?.storage}
          >
            <option value={options.data?.storage}>
              {options.data
                ? options.data.storage === 'db'
                  ? 'MySQL'
                  : 'SQLite'
                : '读取环境…'}
            </option>
            {['json', 'jsonl', 'csv', 'excel'].map((f) => (
              <option key={f} value={f}>
                数据库 + {f.toUpperCase()}
              </option>
            ))}
          </select>
        </label>
        <label>
          中断恢复
          <select
            name="recovery"
            defaultValue={initial?.recovery_policy || 'auto'}
          >
            <option value="auto">自动重新入队</option>
            <option value="manual">手动继续</option>
          </select>
        </label>
        <label>
          任务内容上限（留空不限）
          <input
            type="number"
            name="content"
            min={Math.max(1, initial?.content_count || 0)}
            max="10000"
            defaultValue={initial?.total_quota ?? ''}
            placeholder="不限"
          />
        </label>
        <label>
          任务累计评论上限
          <input
            type="number"
            name="comments"
            min={Math.max(1, initial?.comment_count || 0)}
            max="10000"
            defaultValue={initial?.total_comment_quota || 10}
            required
          />
        </label>
        {mode === 'search' && (
          <label>
            起始页
            <input
              type="number"
              name="page"
              min="1"
              defaultValue={initial?.storage.start_page || 1}
              required
            />
          </label>
        )}
        {managed && <>
          <label>
            每帖每轮评论上限
            <input type="number" name="comment_per_post" min="1" max="10000" placeholder="沿用任务上限"
              defaultValue={initial ? initial.storage.comment_per_post ?? '' : 20} />
          </label>
          <label>
            每轮评论总上限
            <input type="number" name="comment_per_round" min="1" max="10000" placeholder="沿用任务上限"
              defaultValue={initial?.storage.comment_per_round ?? ''} />
            <small>评论和回复合计，按各项剩余额度中最小值执行。</small>
          </label>
          {mode !== 'detail' && (platform !== 'dy' || mode === 'creator') && <label>
            详情去重与复用
            <select name="savings_mode" defaultValue={initial?.storage.savings_mode || 'observe'}>
              <option value="observe">先观察 · 记录预计可省请求</option>
              <option value="apply">实际节省 · 复用相同权限范围内的有效详情</option>
            </select>
            <small>跨任务复用期为 6 小时。</small>
          </label>}
          {mode !== 'detail' && <label>
            每轮状态刷新请求上限
            <input type="number" name="refresh_budget" min="0" max="100" required defaultValue={initial?.storage.refresh_budget ?? 0} />
            <small>0 关闭。刷新超过 6 小时的未结线索，计入任务及账号额度。{platform === 'xhs' && '仅检查本页再次命中的笔记。'}</small>
          </label>}
          <label>
            任务截止时间（北京时间）
            <input type="datetime-local" name="authorization_until" step="1" defaultValue={authorization} />
            <small>与账号有效期取较早期限，到期自动暂停。</small>
          </label>
        </>}
      </div>
      <div className="task-checks">
        <label>
          <input
            type="checkbox"
            checked={comments}
            onChange={(e) => setComments(e.target.checked)}
          />
          采集评论
        </label>
        {comments && (
          <label>
            <input
              type="checkbox"
              name="sub"
              defaultChecked={initial?.storage.enable_sub_comments}
            />
            采集子评论
          </label>
        )}
        {platform !== 'tieba' && (
          <label>
            <input
              type="checkbox"
              name="media"
              defaultChecked={initial?.storage.enable_media}
            />
            {managed ? '保存新增内容图片及视频首帧或封面' : '下载媒体'}
          </label>
        )}
        {['xhs', 'dy', 'wb'].includes(platform) ? <p>使用统一有界面 Chromium · 1280×800 · zh-CN · Asia/Shanghai</p> : (
        <label>
          <input
            type="checkbox"
            name="headless"
            defaultChecked={initial?.storage.headless ?? true}
          />
          无头浏览器
        </label>)}

      </div>
      {(save.error || options.error) && (
        <p role="alert">{errorText(save.error || options.error)}</p>
      )}
      {initial && (
        <p className="notice">
          已运行任务的关键词修改在下一轮生效。单独修改运行计划、预算或授权截止时间保留本轮进度。修改采集类型、筛选条件或起始页会重建分片并回到草稿。
        </p>
      )}
      <div className="form-footer">
        <button className="primary" disabled={save.isPending || !options.data || !canSave}>
          {save.isPending ? '正在保存…' : initial ? '保存修改' : '保存草稿'}
        </button>
        <button type="button" onClick={onClose}>
          取消
        </button>
      </div>
    </form>
  )
}
