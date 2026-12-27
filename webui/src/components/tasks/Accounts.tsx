import { useState } from 'react'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { ArrowLeft, Plus, Trash2 } from 'lucide-react'
import { accountApi, type AccountRecord, type Capability } from '@/lib/api'
import { AccountRisk, riskLabels } from './AccountRisk'
import { AccountSession } from './AccountSession'
import { Modal } from './Modal'
import { errorText } from './TaskForm'

import { DouyinPC, useDouyinPC } from './DouyinPC'

const statuses: Record<string, string> = {
  verified: '已登录', logged_out: '未登录', expired: '登录失效', awaiting_login: '等待扫码', cleaning: '清理中', failed: '清理失败',
}
const actions = { logout: '登出', delete: '移入回收站', restore: '恢复账号', purge: '彻底删除', empty: '清空回收站', metadataReset: '恢复地点补查' }
type Action = keyof typeof actions
type Choice = { action: Action; account?: AccountRecord }

function statusOf(a: AccountRecord) {
  if (a.cleanup_action) return a.cleanup_error ? 'failed' : 'cleaning'
  if (a.login_status === 'awaiting_login' && (a.active_session_id || a.busy)) return 'awaiting_login'
  return ['verified', 'expired'].includes(a.login_status) ? a.login_status : 'logged_out'
}

function dateTime(value: string | null) {
  if (!value) return '暂无记录'
  return new Date(value).toLocaleString('sv-SE', { timeZone: 'Asia/Shanghai', hour12: false }).slice(0, 16)
}

function AccountForm({ initial, caps, onClose, onCreated }: {
  initial?: AccountRecord
  caps: Capability[]
  onClose: () => void
  onCreated: (account: AccountRecord) => void
}) {
  const client = useQueryClient()
  const [platform, setPlatform] = useState(initial?.platform ?? caps[0].platform)
  const cap = caps.find(c => c.platform === platform)!
  const options = initial?.available_operations ?? Object.keys(cap.account_operations)
  const [selected, setSelected] = useState(initial?.operations ?? options)
  const save = useMutation({
    mutationFn: async (form: FormData) => {
      const settings = {
        operations: selected, remark: String(form.get('remark') ?? '').trim(),
        daily_budget: form.get('budget') ? Number(form.get('budget')) : null,
        expires_at: form.get('expires') ? new Date(`${form.get('expires')}+08:00`).toISOString() : null,
      }
      if (initial) {
        await accountApi.update(initial.account_id, settings)
        return
      }
      return (await accountApi.create({ platform, ...settings })).data
    },
    onSuccess: account => {
      onClose()
      if (account) onCreated(account)
      for (const key of ['accounts', 'task', 'board', 'diagnostics']) void client.invalidateQueries({ queryKey: [key] })
    },
  })
  function toggle(key: string, checked: boolean) {
    const next = new Set(selected)
    if (checked) {
      next.add(key)
      for (const other of cap.operation_dependencies[key] ?? []) next.add(other)
    } else {
      next.delete(key)
      for (const [other, required] of Object.entries(cap.operation_dependencies)) {
        if (required.includes(key)) next.delete(other)
      }
    }
    setSelected([...next])
  }
  const expires = initial?.expires_at ? new Date(Date.parse(initial.expires_at) + 8 * 3600_000).toISOString().slice(0, 19) : ''
  return <Modal title={initial ? '编辑账号' : '添加账号'} onClose={() => { if (!save.isPending) onClose() }}>
    <form className="task-form account-form" onSubmit={event => {
      event.preventDefault()
      if (!save.isPending) save.mutate(new FormData(event.currentTarget))
    }}>
      {initial && <strong>{initial.name}</strong>}
      <label>所属平台
        <select disabled={!!initial} value={platform} onChange={event => {
          const next = caps.find(c => c.platform === event.target.value)!
          setPlatform(next.platform)
          setSelected(Object.keys(next.account_operations))
        }}>{caps.map(c => <option key={c.platform} value={c.platform}>{c.label}</option>)}</select>
      </label>
      <fieldset>
        <legend>允许的操作</legend>
        <div className="task-checks account-checks">
          {options.map(key => <label key={key}>
            <input type="checkbox" checked={selected.includes(key)} onChange={e => toggle(key, e.target.checked)} />
            {cap.account_operations[key]}
          </label>)}
        </div>
      </fieldset>
      <label>备注名（选填）<input name="remark" maxLength={120} defaultValue={initial?.remark ?? ''} placeholder="扫码后自动获取平台昵称" /></label>
      <details className="account-advanced">
        <summary>高级设置</summary>
        <label>每日请求上限<input name="budget" type="number" min={1} max={100000000} defaultValue={initial?.daily_budget ?? ''} placeholder="不限" /></label>
        <label>有效期至（北京时间）<input name="expires" type="datetime-local" step="1" defaultValue={expires} /></label>
      </details>
      {save.error && <p role="alert">{errorText(save.error)}</p>}
      <div className="form-footer">
        <button type="button" disabled={save.isPending} onClick={onClose}>取消</button>
        <button className="primary" disabled={save.isPending}>{initial ? '保存设置' : '扫码登录'}</button>
      </div>
    </form>
  </Modal>
}

function Confirmation({ choice, pending, error, submit, close }: {
  choice: Choice; pending: boolean; error: unknown; submit: () => void; close: () => void
}) {
  const { action, account } = choice
  const checkTasks = action === 'delete' || action === 'logout'
  const latest = useQuery({
    queryKey: ['accounts', 'confirm', account?.account_id],
    queryFn: async () => (await accountApi.list(account?.platform)).data.find(a => a.account_id === account?.account_id) ?? null,
    enabled: checkTasks, gcTime: 0, refetchInterval: 2000,
  })
  const affected = (latest.data?.bound_tasks ?? []).filter(t => action === 'delete' || t.scheduled ||
    ['running', 'queued', 'awaiting_login', 'pausing', 'stopping'].includes(t.status))
  const descriptions = {
    metadataReset: `复核完成后，将清零${account?.metadata_shared ? '此共享来源下所有账号' : '此账号'}的连续未新增地点次数。已开启补查的任务将在下次符合条件时补查。`,
    logout: '退出 Glimmer 并清理本地登录数据。手机端可继续使用，任务保留绑定，重新登录后可手动继续。',
    delete: '清理本地登录数据，解除任务绑定。回收站可恢复账号配置，恢复后需重新扫码并绑定任务。',
    restore: '仅恢复账号配置，请重新扫码登录并手动绑定任务。',
    purge: '将永久删除此账号的可恢复配置。',
    empty: '将永久删除回收站中所有账号的可恢复配置。',
  }
  return <Modal title={actions[action]} onClose={close}>
    <div className="task-form">
      {account && <strong>{account.name}</strong>}
      <p>{descriptions[action]}</p>
      {checkTasks && latest.isPending && <p role="status">正在核对关联任务…</p>}
      {checkTasks && latest.isSuccess && !latest.data && <p role="alert">账号已变化，请关闭后刷新列表。</p>}
      {latest.error && <p role="alert">{errorText(latest.error)}</p>}
      {!!affected.length && <div className="notice">
        {action === 'delete' ? '以下任务将暂停并解绑' : '以下任务将暂停，定时启动也将挂起'}
        {affected.map(task => <div key={task.task_id}>{task.name}</div>)}
      </div>}
      {!!error && <p role="alert">{errorText(error)}</p>}
      <div className="form-footer"><button disabled={pending} onClick={close}>取消</button>
        <button disabled={pending || (checkTasks && (!latest.data || latest.isError))} className={action === 'restore' ? 'primary' : 'danger'} onClick={submit}>
          {action === 'logout' && affected.length ? '暂停任务并登出' : actions[action]}
        </button>
      </div>
    </div>
  </Modal>
}

export function Accounts({ accounts, caps }: { accounts: AccountRecord[]; caps: Capability[] }) {
  const pc = useDouyinPC()
  const client = useQueryClient()
  const [platform, setPlatform] = useState('')
  const [status, setStatus] = useState('')
  const [trash, setTrash] = useState(false)
  const [editing, setEditing] = useState<AccountRecord | 'new'>()
  const [detail, setDetail] = useState<string>()
  const [choice, setChoice] = useState<Choice>()
  const [dialog, setDialog] = useState<{ id: string; name: string }>()
  const deleted = useQuery({ queryKey: ['accounts', 'deleted'], enabled: trash,
    queryFn: async () => (await accountApi.trash()).data, refetchInterval: trash ? 3000 : false })
  const rows = trash ? deleted.data ?? [] : accounts.filter(a =>
    (!platform || a.platform === platform) && (!status || statusOf(a) === status))
  const current = accounts.find(a => a.account_id === detail)
  const session = useMutation({
    mutationFn: ({ account, health }: { account: AccountRecord; health?: boolean }) =>
      health ? accountApi.health(account.account_id) : accountApi.login(account.account_id),
    onSuccess: ({ data }, { account }) => {
      client.setQueryData(['task', data.task_id], data)
      setDialog({ id: data.task_id, name: account.name })
    },
    onSettled: () => client.invalidateQueries({ queryKey: ['accounts'] }),
  })
  const change = useMutation({
    mutationFn: ({ action, account }: Choice) => action === 'empty' ? accountApi.empty() : accountApi[action](account!.account_id),
    onSuccess: (_, { action }) => {
      setChoice(undefined)
      if (action === 'restore') { setTrash(false); setStatus(''); setPlatform('') }
      for (const key of ['accounts', 'task', 'board', 'overview', 'diagnostics']) void client.invalidateQueries({ queryKey: [key] })
    },
  })
  function confirm(action: Action, account?: AccountRecord) {
    change.reset()
    setChoice({ action, account })
  }
  function rowActions(a: AccountRecord) {
    if (trash) return <>
      <button className="text-button" onClick={() => confirm('restore', a)}>恢复</button>
      {a.risk_state !== 'clear' && <AccountRisk account={a} />}
      <button className="text-button danger-text" onClick={() => confirm('purge', a)}>彻底删除</button>
    </>
    if (a.cleanup_action) return a.cleanup_error
      ? <button className="text-button" onClick={() => confirm(a.cleanup_action!, a)}>重试清理</button>
      : <span role="status">{a.platform === 'dy' && !pc.data?.online ? '等待本地 PC 清理' : '正在清理…'}</span>
    if (a.active_session_id) return <>
      <button className="text-button" onClick={() => setDialog({ id: a.active_session_id!, name: a.name })}>查看验证</button>
      {a.login_status === 'verified' && <button className="text-button" onClick={() => confirm('logout', a)}>登出</button>}
    </>
    return <>
      {a.login_status !== 'verified' && <button className="text-button" disabled={session.isPending || a.busy ||
        (a.platform === 'dy' && (pc.isError || pc.data?.state !== 'online'))}
        title={a.platform === 'dy' ? pc.data?.error ?? undefined : undefined}
        onClick={() => session.mutate({ account: a })}>{a.login_status === 'expired' ? '重新登录' : '扫码登录'}</button>}
      <button className="text-button" disabled={a.busy || !caps.some(c => c.platform === a.platform)} onClick={() => setEditing(a)}>编辑</button>
      {a.login_status === 'verified' ? <button className="text-button" onClick={() => confirm('logout', a)}>登出</button>
        : <button className="text-button danger-text" onClick={() => confirm('delete', a)}>删除</button>}
      <button className="text-button" onClick={() => setDetail(a.account_id)}>详情</button>
    </>
  }
  return <section className="task-panel task-table-panel">
    {!trash && (!platform || platform === 'dy') && <DouyinPC />}
    <div className="table-toolbar account-toolbar">
      {trash ? <>
        <button onClick={() => setTrash(false)}><ArrowLeft size={16} />返回账号列表</button>
        <h2>回收站</h2>
        <button className="danger-text" disabled={!rows.length} onClick={() => confirm('empty')}>清空回收站</button>
      </> : <>
        <select aria-label="筛选平台" value={platform} onChange={e => setPlatform(e.target.value)}>
          <option value="">全部平台</option>
          {caps.map(c => <option key={c.platform} value={c.platform}>{c.label}</option>)}
        </select>
        <select aria-label="筛选登录状态" value={status} onChange={e => setStatus(e.target.value)}>
          <option value="">全部登录状态</option>
          {Object.entries(statuses).map(([key, label]) => <option key={key} value={key}>{label}</option>)}
        </select>
        <div className="task-actions">
          <button onClick={() => setTrash(true)}><Trash2 size={15} />回收站</button>
          <button className="primary" disabled={!caps.length} onClick={() => setEditing('new')}><Plus size={16} />添加账号</button>
        </div>
      </>}
    </div>
    {session.error && <p role="alert">{errorText(session.error)}</p>}
    {trash && deleted.error && <p role="alert">{errorText(deleted.error)}</p>}
    <div className="table-scroll"><table className="admin-table account-table">
      <thead><tr><th>所属平台</th><th>账号名称</th>
        {trash ? <th>删除时间</th> : <><th>登录状态</th><th>最近登录时间</th><th>绑定任务</th></>}
        <th>已授权操作</th><th>操作</th></tr></thead>
      <tbody>{rows.map(a => {
        const cap = caps.find(c => c.platform === a.platform)
        const state = statusOf(a)
        const labels = cap?.account_operations ?? {}
        const color = { verified: 'completed', expired: 'awaiting_login', cleaning: 'running', failed: 'failed' }[state] || state
        return <tr key={a.account_id}>
          <td>{cap?.label ?? a.platform}</td>
          <td><strong>{a.name}</strong>{!a.nickname && a.remark && <small className="cell-secondary">{a.remark}</small>}</td>
          {trash ? <td>{dateTime(a.deleted_at)}</td> : <>
            <td><span className={`state ${color}`}>{statuses[state]}</span>
              {a.cleanup_error && <small role="alert">{a.cleanup_error}</small>}
              {a.risk_state !== 'clear' && <small className="cell-secondary">{riskLabels[a.risk_state]}</small>}
              {a.metadata_paused && <small className="cell-secondary">地点补查已暂停</small>}
            </td>
            <td>{dateTime(a.last_login_at)}</td>
            <td>{a.bound_tasks.length ? a.bound_tasks.map(t => <div key={t.task_id}>{t.name}</div>) : '—'}</td>
          </>}
          <td>{a.operations.length ? <details><summary>
            {a.operations.length === Object.keys(labels).length && '全部 '}{a.operations.length} 项
          </summary>{a.operations.map(op => <div key={op}>{labels[op] || op}</div>)}</details> : '仅登录'}</td>
          <td><div className="row-actions">{rowActions(a)}</div></td>
        </tr>
      })}</tbody>
    </table></div>
    {!rows.length && <div className="empty">{trash ? deleted.isLoading ? '正在读取…' : '回收站为空' : accounts.length ? '没有符合条件的账号' : '暂无账号'}</div>}
    {editing && <AccountForm caps={caps} initial={editing === 'new' ? undefined : editing}
      onClose={() => setEditing(undefined)} onCreated={account => {
        setStatus(''); setPlatform(''); session.mutate({ account })
      }} />}
    {dialog && <AccountSession {...dialog} onClose={() => setDialog(undefined)} />}
    {choice && <Confirmation choice={choice} pending={change.isPending} error={change.error}
      submit={() => change.mutate(choice)} close={() => { if (!change.isPending) setChoice(undefined) }} />}
    {current && <Modal title="账号详情" onClose={() => setDetail(undefined)}>
      <div className="task-form">
        <strong>{current.name}</strong>
        <p>最近验证　{dateTime(current.last_verified_at)}（北京时间）</p>
        <p>{riskLabels[current.risk_state]}　{current.risk_reason}</p>
        {current.platform === 'xhs' && <p>地点补查 · 连续 {current.metadata_misses ?? 0} 次未新增地点
          {current.metadata_paused && <>，已自动暂停。<button type="button" disabled={!!current.cleanup_action}
            onClick={() => { setDetail(undefined); confirm('metadataReset', current) }}>复核并恢复补查</button></>}
        </p>}
        <div className="task-actions">
          <button disabled={current.busy || !!current.active_session_id || !!current.cleanup_action || session.isPending}
            onClick={() => { setDetail(undefined); session.mutate({ account: current, health: true }) }}>健康检查</button>
          <AccountRisk account={current} />
        </div>
      </div>
    </Modal>}
  </section>
}
