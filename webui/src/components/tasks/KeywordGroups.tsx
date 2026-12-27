import { useEffect, useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { ArrowDown, ArrowUp, Copy, Plus, Trash2 } from 'lucide-react'
import api, { type TaskRecord } from '@/lib/api'
import { errorText } from './TaskForm'

export interface KeywordGroup {
  terms: string[]
  operator: 'any' | 'all'
  pair?: number
}
interface Plan {
  queries: string[]
  regular: string[]
  rotation_pairs: string[][]
  duplicate_groups: number[]
}

export function initialKeywordGroups(task?: TaskRecord, pending = true): KeywordGroup[] {
  if (task?.crawler_type !== 'search') return [{ terms: [''], operator: 'all' }]
  const next = pending && task.pending_keywords || undefined
  const filters = next?.filters ?? task.filters
  const pairs = next?.rotation_pairs ?? task.storage.rotation_pairs ?? []
  const targets = next?.targets ?? task.targets
  const groups = [...((filters.keyword_groups as KeywordGroup[] | undefined) ?? [])]
  if (!groups.length) {
    for (let i = 0; i < targets.length; i += 20) {
      groups.push({ terms: targets.slice(i, i + 20), operator: filters.keyword_operator === 'all' ? 'all' : 'any' })
    }
  }
  return groups.map(group => {
    const index = pairs.findIndex(pair => pair.includes(group.terms.join(' ')))
    return index < 0 ? group : { ...group, pair: index + 1 }
  })
}

export function keywordPayload(groups: KeywordGroup[], operator: 'all' | 'any') {
  const pairs = new Map<number, number[]>()
  const clean = groups.map(({ terms, operator, pair }, index) => {
    if (pair) pairs.set(pair, [...(pairs.get(pair) ?? []), index + 1])
    return { operator, terms: [...new Set(terms.map(t => t.trim()).filter(Boolean))] }
  })
  return {
    keyword_groups: clean, keyword_operator: operator,
    rotation_groups: [...pairs].sort(([a], [b]) => a - b).map(([, rows]) => rows),
  }
}

export function useKeywordPreview(payload: ReturnType<typeof keywordPayload>, search: boolean) {
  const text = JSON.stringify(payload)
  const [debounced, setDebounced] = useState(text)
  useEffect(() => {
    const timer = setTimeout(() => setDebounced(text), 250)
    return () => clearTimeout(timer)
  }, [text])
  const blank = payload.keyword_groups.findIndex(g => !g.terms.length)
  const result = useQuery({
    queryKey: ['keyword-preview', debounced], enabled: search && blank < 0 && debounced === text,
    queryFn: async ({ signal }) => (await api.post<Plan>('/tasks/keyword-preview', JSON.parse(debounced), { signal })).data,
    staleTime: 60_000, retry: false,
  })
  if (blank >= 0) return { error: groupsBlank(payload.keyword_groups.length, blank), plan: undefined }
  if (text !== debounced) return { error: '', plan: undefined }
  return { error: result.error ? errorText(result.error) : '', plan: result.data }
}

function groupsBlank(count: number, index: number) {
  return count > 1 ? `第 ${index + 1} 组缺少关键词` : ''
}

const split = (value: string) => value.split(/[,，]/)
const normalized = (terms: string[]) => [...new Set(terms.map(t => t.trim()).filter(Boolean))]

export function KeywordGroups({ groups, operator, onChange, onOperatorChange, task, preview, managed }: {
  groups: KeywordGroup[]
  operator: 'any' | 'all'
  onChange: (groups: KeywordGroup[]) => void
  onOperatorChange: (operator: 'any' | 'all') => void
  task?: TaskRecord
  preview: ReturnType<typeof useKeywordPreview>
  managed: boolean
}) {
  const [selected, setSelected] = useState<number[]>([])
  const [search, setSearch] = useState('')
  const [filter, setFilter] = useState('all')
  const [paste, setPaste] = useState<string | null>(null)
  const [editing, setEditing] = useState<{ row: number; value: string }>()
  const plan = preview.plan
  const pairs = plan?.rotation_pairs ?? []
  const rotating = groups.filter(group => group.pair).length
  const samePairs = JSON.stringify(pairs) === JSON.stringify(task?.storage.rotation_pairs ?? [])
  const index = samePairs ? task?.storage.rotation_index ?? 0 : 0
  const visible = groups.map((group, i) => ({ group, i })).filter(({ group, i }) => {
    if (editing?.row === i) return true
    if (filter === 'duplicate' && !plan?.duplicate_groups.includes(i + 1)) return false
    if (filter === 'regular' && group.pair || filter === 'rotation' && !group.pair) return false
    return group.terms.join(' ').toLowerCase().includes(search.trim().toLowerCase())
  })
  const lines: KeywordGroup[] = (paste || '').split(/\r?\n/).filter(s => s.trim()).map(line => ({
    terms: normalized(split(line)), operator: 'all',
  }))
  const filled = groups.length === 1 && !groups[0].terms.join('').trim() ? [] : groups
  const pairNumbers = [...new Set(groups.flatMap(g => g.pair ? [g.pair] : []))].sort((a, b) => a - b)
  const allVisible = visible.length > 0 && visible.every(({ i }) => selected.includes(i))
  function replace(next: KeywordGroup[]) {
    const order = [...new Set(next.flatMap(g => g.pair ? [g.pair] : []))].sort((a, b) => a - b)
    onChange(next.length ? next.map(g => g.pair ? { ...g, pair: order.indexOf(g.pair) + 1 } : g) : initialKeywordGroups())
    setSelected([])
  }
  function update(i: number, patch: Partial<KeywordGroup>) {
    onChange(groups.map((g, n) => n === i ? { ...g, ...patch } : g))
  }
  function assign(rows: number[], rotate: boolean) {
    const next = groups.map((g, i) => rows.includes(i) ? { ...g, pair: undefined } : g)
    if (rotate) for (const i of [...rows].sort((a, b) => a - b)) {
      let pair = 1
      while (next.filter(g => g.pair === pair).length >= 2) pair++
      next[i] = { ...next[i], pair }
    }
    replace(next)
  }
  function move(rows: number[], step: -1 | 1) {
    const next = [...groups]
    const indexes = new Set(rows)
    for (const i of [...rows].sort((a, b) => (b - a) * step)) {
      const j = i + step
      if (!next[j] || indexes.has(j)) continue
      ;[next[i], next[j]] = [next[j], next[i]]
      indexes.delete(i)
      indexes.add(j)
    }
    onChange(next)
    setSelected([...indexes])
  }
  function append(rows: KeywordGroup[]) {
    replace([...filled, ...rows])
    setSearch('')
    setFilter('all')
    setPaste(null)
    requestAnimationFrame(() => {
      const box = document.querySelector('.keyword-scroll')
      if (box) box.scrollTop = box.scrollHeight
    })
  }
  function actions(rows: number[]) {
    const title = rows.length === 1 ? `第 ${rows[0] + 1} 组` : '所选组'
    return <div className="keyword-actions">
      <button type="button" aria-label={`上移${title}`} title="上移" onClick={() => move(rows, -1)}><ArrowUp size={14} /></button>
      <button type="button" aria-label={`下移${title}`} title="下移" onClick={() => move(rows, 1)}><ArrowDown size={14} /></button>
      <button type="button" aria-label={`复制${title}`} title="复制" disabled={groups.length + rows.length > 100}
        onClick={() => append(groups.filter((_, i) => rows.includes(i)).map(g => ({ ...g, pair: undefined })))}><Copy size={14} /></button>
      <button type="button" aria-label={`删除${title}`} title="删除" className="danger-text"
        onClick={() => replace(groups.filter((_, i) => !rows.includes(i)))}><Trash2 size={14} /></button>
    </div>
  }
  return <section className="keyword-builder" aria-label="关键词分组">
    <div className="keyword-overview">
      <strong>共 {groups.length} 组</strong><span>常规 {groups.length - rotating} 组</span>
      {managed && <span>轮换 {rotating} 组</span>}
      {plan && <b>每轮搜索 {plan.regular.length + (pairs.length ? 2 : 0)} 个短语</b>}
    </div>
    <div className="keyword-tools">
      <input type="search" placeholder="搜索关键词" aria-label="搜索关键词" value={search} onChange={e => setSearch(e.target.value)} />
      <select aria-label="分组筛选" value={filter} onChange={e => setFilter(e.target.value)}>
        <option value="all">全部分组</option><option value="regular">常规组</option>
        {managed && <option value="rotation">轮换组</option>}<option value="duplicate">重复组</option>
      </select>
      <select aria-label="组间关系" value={operator} onChange={e => onOperatorChange(e.target.value as 'any' | 'all')}>
        <option value="any">组间 OR · 分别搜索</option><option value="all">组间 AND · 合并搜索</option>
      </select>
      <button type="button" onClick={() => setPaste(paste === null ? '' : null)}>批量粘贴</button>
      <button type="button" disabled={groups.length >= 100} onClick={() => append(initialKeywordGroups())}><Plus size={14} />添加组</button>
    </div>
    {paste !== null && <div className="keyword-paste">
      <textarea aria-label="批量关键词" value={paste} onChange={e => setPaste(e.target.value)} rows={4}
        placeholder={'每行一组，组内用中英文逗号分隔，保留短语中的空格\n鹦鹉，捡\n鹦鹉，谁，丢'} />
      <button type="button" disabled={!lines.length || filled.length + lines.length > 100} onClick={() => append(lines)}>添加 {lines.length} 组</button>
      {filled.length + lines.length > 100 && <span role="alert">合计超过 100 组</span>}
    </div>}
    {!!selected.length && <div className="keyword-tools"><span>已选 {selected.length} 组</span>
      {managed && <><button type="button" onClick={() => assign(selected, false)}>设为常规</button>
        <button type="button" onClick={() => assign(selected, true)}>设为轮换</button></>}
      {actions(selected)}<button type="button" className="text-button" onClick={() => setSelected([])}>取消选择</button></div>}
    <div className="keyword-scroll"><table className="admin-table keyword-table">
      <thead><tr><th><input type="checkbox" aria-label="选中可见组" checked={allVisible}
        onChange={() => setSelected(allVisible ? [] : visible.map(row => row.i))} /></th>
        <th>序号</th><th>关键词 · 逗号分隔</th><th>组内关系</th>{managed && <><th>执行方式</th><th>轮换顺序</th></>}<th>操作</th></tr></thead>
      <tbody>{visible.map(({ group, i }) => <tr key={i} className={selected.includes(i) ? 'selected' : ''}>
        <td><input type="checkbox" aria-label={`选择第 ${i + 1} 组`} checked={selected.includes(i)}
          onChange={e => setSelected(e.target.checked ? [...selected, i] : selected.filter(n => n !== i))} /></td>
        <td>{i + 1}</td>
        <td><input value={editing?.row === i ? editing.value : group.terms.join('，')} placeholder="鹦鹉，捡" aria-label={`第 ${i + 1} 组关键词`}
          onChange={e => {
            setEditing({ row: i, value: e.target.value })
            update(i, { terms: split(e.target.value) })
          }}
          onBlur={() => {
            setEditing(undefined)
            update(i, { terms: normalized(group.terms) })
          }} />
          {plan?.duplicate_groups.includes(i + 1) && <small>短语重复，合并搜索</small>}</td>
        <td><select aria-label={`第 ${i + 1} 组组内关系`} value={group.operator}
          onChange={e => update(i, { operator: e.target.value as 'any' | 'all' })}>
          <option value="all">全部 AND</option><option value="any">任一 OR</option></select></td>
        {managed && <><td><select aria-label={`第 ${i + 1} 组执行方式`} value={group.pair ? 'rotation' : 'regular'}
          onChange={e => assign([i], e.target.value === 'rotation')}><option value="regular">常规</option><option value="rotation">轮换</option></select></td>
          <td>{group.pair ? <select aria-label={`第 ${i + 1} 组轮换顺序`} value={group.pair}
            onChange={e => replace(groups.map((g, n) => n === i ? { ...g, pair: Number(e.target.value) } : g))}>
            {[...pairNumbers, pairNumbers.length + 1].map(num => <option key={num} value={num}>第 {num} 对</option>)}
          </select> : '—'}</td></>}
        <td>{actions([i])}</td>
      </tr>)}</tbody>
    </table>{!visible.length && <div className="empty">没有匹配的关键词组</div>}</div>
    {preview.error && <p role="alert">{preview.error}</p>}
    {plan && <div className="keyword-preview">
      {!!pairs.length && <p>每 {pairs.length} 轮循环，每对优先采集起始页。{samePairs ? '本轮' : '首轮'} {pairs[index].join('、')}　下一轮 {pairs[(index + 1) % pairs.length].join('、')}</p>}
      <details><summary>实际搜索预览 · {plan.queries.length} 个去重短语</summary>
        <p>{[...(pairs[index] ?? []), ...plan.regular].join('、')}</p>
        {pairs.map((pair, i) => <p key={i}>第 {i + 1} 对　{pair.join('、')}</p>)}
      </details>
    </div>}
    {task?.pending_keywords && <button type="button" onClick={() => {
      replace(initialKeywordGroups(task, false))
      onOperatorChange(task.filters.keyword_operator === 'all' ? 'all' : 'any')
    }}>撤销待生效修改，保存后生效</button>}
  </section>
}
