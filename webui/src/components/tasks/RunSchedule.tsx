import { useState } from 'react'
import { useMutation, useQueryClient } from '@tanstack/react-query'
import { Clock3, Plus, X } from 'lucide-react'
import api, { type TaskRecord, type ScheduleMode } from '@/lib/api'
import { errorText } from './TaskForm'

const beijing = (value: string | number) => new Date(value).toLocaleString('zh-CN', {
  timeZone: 'Asia/Shanghai', hour12: false,
})

function duration(minutes: number) {
  if (minutes % 1440 === 0) return `${minutes / 1440} 天`
  if (minutes % 60 === 0) return `${minutes / 60} 小时`
  return `${minutes} 分钟`
}

export function scheduleLabel(task: TaskRecord) {
  if (task.schedule_times?.length) return `每日 ${task.schedule_times.join('、')}`
  return task.schedule_interval_minutes ? `每 ${duration(task.schedule_interval_minutes)}` : '手动运行'
}

export function nextRun(task: TaskRecord) {
  if (task.schedule_mode === 'manual') return '—'
  if (['paused', 'stopped', 'failed', 'interrupted', 'awaiting_login'].includes(task.status)) return '已挂起'
  if (!task.schedule_enabled) return '等待启用'
  if (task.next_run_at) return beijing(task.next_run_at)
  return task.status === 'completed' ? '已挂起' : '本轮结束后计算'
}

function estimate(times: string[], minutes: number, last?: string | null) {
  const now = Date.now()
  const day = new Date(now + 8 * 3600_000).toISOString().slice(0, 10)
  const slots = times.filter(Boolean).map(t => Date.parse(`${day}T${t}:00+08:00`))
  if (!slots.length) return ''
  const next = Math.min(...slots.map(t => t > now ? t : t + 86400_000))
  return beijing(Math.max(next, last ? Date.parse(last) + minutes * 60_000 : 0))
}

export function ScheduleFields({ initial }: { initial?: TaskRecord }) {
  const [mode, setMode] = useState<ScheduleMode>(initial?.schedule_mode ?? 'manual')
  const [times, setTimes] = useState(initial?.schedule_times?.length ? initial.schedule_times : ['08:00'])
  const interval = initial?.min_interval_minutes ?? 60
  const initialUnit = interval % 1440 === 0 ? 1440 : interval % 60 === 0 ? 60 : 1
  const [unit, setUnit] = useState(initialUnit)
  const [value, setValue] = useState(String(interval / initialUnit))
  const minimum = Number(value) * unit
  return <>
    <h3>运行计划</h3>
    <div className="task-grid schedule-fields">
      <label>运行方式<select aria-label="运行方式" name="schedule_mode" value={mode} onChange={e => setMode(e.target.value as ScheduleMode)}>
        <option value="manual">手动运行</option><option value="interval">固定间隔运行</option><option value="daily">每日定时运行</option>
      </select></label>
      {mode === 'interval' && <label>固定周期（分钟）<input name="schedule_interval" type="number" min="5" max="525600" required
        defaultValue={initial?.schedule_interval_minutes ?? 1440} /></label>}
      {mode === 'daily' && <label>两轮最小间隔<span className="schedule-duration">
        <input type="number" aria-label="最小间隔" required min={Math.ceil(5 / unit)} max={Math.floor(525600 / unit)}
          value={value} onChange={e => setValue(e.target.value)} />
        <select aria-label="间隔单位" value={unit} onChange={e => setUnit(Number(e.target.value))}>
          <option value="1">分钟</option><option value="60">小时</option><option value="1440">天</option>
        </select><input type="hidden" name="minimum" value={minimum} /></span></label>}
    </div>
    {mode === 'daily' && <div className="schedule-times"><strong>每日开始时间（北京时间）</strong>
      {times.map((value, index) => <div key={index}><input type="time" required name="start_time" aria-label={`开始时间 ${index + 1}`}
        value={value} onChange={e => setTimes(times.map((t, i) => i === index ? e.target.value : t))} />
        {times.length > 1 && <button type="button" aria-label={`删除开始时间 ${index + 1}`}
          onClick={() => setTimes(times.filter((_, i) => i !== index))}><X size={14} /></button>}</div>)}
      <button type="button" onClick={() => setTimes([...times, ''])}><Plus size={14} />添加时间</button>
      <small>从上轮结束起算，间隔不足时顺延，多个到期时点合并一轮。{new Set(times).size < times.length && '重复时间将自动合并。'}
        {times.every(Boolean) && value && ` 现在启用预计 ${estimate(times, minimum, initial?.last_round_end)} 运行。`}</small>
    </div>}
    {mode !== 'manual' && <small>{mode === 'interval' && '固定周期从每轮实际开始时算起。'}新增或修改计划后，请在任务详情点击「启用定时」。</small>}
  </>
}

export function ScheduleControl({ task }: { task: TaskRecord }) {
  const client = useQueryClient()
  const toggle = useMutation({
    mutationFn: () => api.post<TaskRecord>(`/tasks/${task.task_id}/schedule`, {
      enabled: !task.schedule_enabled, expected_fingerprint: task.config_fingerprint,
    }),
    onSuccess: ({ data }) => {
      client.setQueryData(['task', task.task_id], data)
      void client.invalidateQueries({ queryKey: ['board'] })
    },
  })
  if (task.schedule_mode === 'manual') return null
  const blocked = !task.schedule_enabled && (!!task.source_block || task.risk_blocked ||
    ['pausing', 'stopping', 'failed', 'interrupted', 'awaiting_login'].includes(task.status))
  const planned = task.schedule_planned_at
  const delayed = planned && task.next_run_at && Date.parse(task.next_run_at) > Date.parse(planned)
  return <section className="schedule-control">
    <Clock3 size={17} /><div><strong>{scheduleLabel(task)}</strong>
      {task.min_interval_minutes && ` · 最小间隔 ${duration(task.min_interval_minutes)}`}
      <small>下次运行（北京时间）　{nextRun(task)}</small>
      {delayed && <small>原定 {beijing(planned)}，为满足两轮最小间隔已顺延。</small>}
      {task.schedule_enabled && ['paused', 'stopped'].includes(task.status) && <small>手动继续本轮后恢复定时。</small>}
      {task.earliest_run_at && Date.parse(task.earliest_run_at) > Date.now() && <small>最早可运行时间　{beijing(task.earliest_run_at)}</small>}
      {toggle.error && <p role="alert">{errorText(toggle.error)}</p>}
    </div>
    <button disabled={blocked || toggle.isPending} onClick={() => toggle.mutate()}>{task.schedule_enabled ? '关闭定时' : '启用定时'}</button>
  </section>
}
