import axios from 'axios'

const api = axios.create({
  baseURL: '/api',
  timeout: 30000,
  headers: {
    'Content-Type': 'application/json',
  },
})

// Types
export interface CrawlerConfig {
  platform: string
  login_type: string
  crawler_type: string
  keywords: string
  start_page: number
  enable_comments: boolean
  enable_sub_comments: boolean
  enable_media: boolean
  save_option: string
  cookies: string
  headless: boolean
}

export interface CrawlerStatus {
  status: 'idle' | 'running' | 'stopping' | 'error'
  platform: string | null
  crawler_type: string | null
  started_at: string | null
  error_message: string | null
}

export interface CrawlerQrCodeStatus {
  ready: boolean
  updated_at: number | null
}

export interface LogEntry {
  id: number
  timestamp: string
  level: 'info' | 'warning' | 'error' | 'success' | 'debug'
  message: string
}

export interface DataFile {
  name: string
  path: string
  size: number
  modified_at: number
  record_count: number | null
  type: string
}

export interface FilePreviewResponse {
  data: Record<string, unknown>[]
  total: number
  columns?: string[]
}

export interface Platform {
  value: string
  label: string
  icon: string
}

export interface ConfigOption {
  value: string
  label: string
}

// API functions
export const crawlerApi = {
  start: (config: CrawlerConfig) => api.post('/crawler/start', config),
  stop: () => api.post('/crawler/stop'),
  getStatus: () => api.get<CrawlerStatus>('/crawler/status'),
  getLogs: (limit = 100) =>
    api.get<{ logs: LogEntry[] }>('/crawler/logs', { params: { limit } }),
  getQrCodeStatus: () => api.get<CrawlerQrCodeStatus>('/crawler/qrcode/status'),
  getQrCodeUrl: (updatedAt: number) =>
    '/api/crawler/qrcode?updated_at=' + updatedAt,
}

export const dataApi = {
  getFiles: (platform?: string, fileType?: string) =>
    api.get<{ files: DataFile[] }>('/data/files', {
      params: { platform, file_type: fileType },
    }),
  getFileContent: (path: string, limit = 100) =>
    api.get<FilePreviewResponse>('/data/files/' + path, {
      params: { preview: true, limit },
    }),
  getStats: () => api.get('/data/stats'),
  getDownloadUrl: (path: string) => `/api/data/download/${path}`,
}

export const configApi = {
  getPlatforms: () => api.get<{ platforms: Platform[] }>('/config/platforms'),
  getOptions: () =>
    api.get<{
      login_types: ConfigOption[]
      crawler_types: ConfigOption[]
      save_options: ConfigOption[]
    }>('/config/options'),
}

export interface EnvCheckResult {
  success: boolean
  message: string
  output?: string
  error?: string
}

export const envApi = {
  check: () => api.get<EnvCheckResult>('/env/check'),
}

export default api
export type ScheduleMode = 'manual' | 'interval' | 'daily'

export interface TaskRecord {
  risk_blocked: boolean
  risk_events: { event_id: string; state: string; reason: string; account_id: string }[]
  config_fingerprint: string
  login_type: string
  storage: {
    comment_per_post?: number
    comment_per_round?: number
    savings_mode?: 'observe' | 'apply'
    refresh_budget?: number
    rotation_pairs?: string[][]
    rotation_index?: number
    enable_comments: boolean
    enable_sub_comments: boolean
    enable_media: boolean
    headless: boolean
    request_interval: number
    exclude_irrelevant?: boolean
    enable_metadata?: boolean
    start_page: number
  }
  purpose: string
  effective_request_interval?: number | null
  retry_count: number
  shards: {
    shard_id: string
    target: string
    status: string
    current_page: number
    next_run_at: string | null
    attempts: number
    skip_reason: 'content_limit' | 'not_executed' | 'rotation' | null
    reauth_requested: boolean
    reauth_verified_at: string | null
    verification: {
      session_id: string
      phase: 'queued' | 'ready' | 'auto_solving' | 'awaiting_human' | 'awaiting_access' | 'checking' | 'verified' | 'cooling_down' | 'expired' | 'closed'
      requested: boolean
      message: string | null
      event_id?: string
      attempts?: number
      max_attempts?: number
      operation?: string
      deadline?: string
      first_seen_at?: string
      checked_at?: string
      last_result?: string | null
      human_takeover?: boolean
    } | null
    last_error: string | null
    stored_content_count: number
    stored_comment_count: number
    account_id: string | null
    worker_id: string | null
  }[]
  task_id: string
  name: string
  platform: string
  crawler_type: string
  status: string
  targets: string[]
  filters: Record<string, unknown>
  account_ids: string[]
  proxy_pool_id: string | null
  save_option: string
  recovery_policy: string
  total_quota: number | null
  total_comment_quota: number | null
  content_count: number
  comment_count: number
  stored_content_count: number
  stored_comment_count: number
  unassigned_stored_content_count: number
  unassigned_stored_comment_count: number
  failure_count: number
  duplicate_count: number
  current_target: string | null
  current_page: number
  checkpoint_version: number
  schedule_interval_minutes: number | null
  schedule_mode: ScheduleMode
  schedule_times: string[]
  min_interval_minutes: number | null
  schedule_enabled: boolean
  earliest_run_at: string | null
  schedule_planned_at: string | null
  last_round_end: string | null
  pending_keywords: {
    targets: string[]
    filters: Record<string, unknown>
    rotation_pairs: string[][]
    queries: string[]
  } | null
  next_run_at: string | null
  run_number: number
  request_budget: number | null
  requests_used: number
  statistics_complete: boolean | null
  refresh_used: number
  source_block: string | null
  error_code: string | null
  last_page_at: string | null
  round_comments: number
  authorization_until: string | null
  last_error: string | null
  started_at: string | null
  finished_at: string | null
  created_at: string
  updated_at: string
}

export interface TaskCreatePayload {
  schedule_mode?: ScheduleMode
  schedule_times?: string[]
  min_interval_minutes?: number | null
  rotation_groups?: number[][]
  request_budget?: number | null
  authorization_until?: string | null
  schedule_interval_minutes?: number | null
  name: string
  platform: string
  crawler_type: string
  login_type: string
  targets: string[]
  account_ids: string[]
  proxy_pool_id?: string | null
  filters: Record<string, unknown>
  content_limit?: number | null
  comment_limit?: number | null
  comment_per_post?: number | null
  comment_per_round?: number | null
  savings_mode?: 'observe' | 'apply'
  refresh_budget?: number
  enable_comments: boolean
  enable_sub_comments: boolean
  enable_media: boolean
  start_page: number
  request_interval: number
  exclude_irrelevant?: boolean
  enable_metadata?: boolean
  headless: boolean
  save_option: string
  recovery_policy: string
}

export interface Capability {
  platform: string
  label: string
  account_operations: Record<string, string>
  operation_dependencies: Record<string, string[]>
  crawler_types: string[]
  post_filters?: string[]
  fields: {
    key: string
    label: string
    supported: boolean
    values: { value: string; label: string }[]
  }[]
}

export interface AccountRecord {
  metadata_misses?: number
  metadata_paused?: boolean
  metadata_shared?: boolean
  nickname: string | null
  remark: string | null
  operations: string[]
  available_operations: string[]
  bound_tasks: { task_id: string; name: string; status: string; scheduled: boolean }[]
  last_login_at: string | null
  expires_at: string | null
  daily_budget: number | null
  deleted_at: string | null
  cleanup_action: 'logout' | 'delete' | null
  cleanup_error: string | null
  login_required: boolean
  source_id: string | null
  last_business_at: string | null
  cooldown_until: string | null
  risk_state: string
  risk_reason: string | null
  restriction_until: string | null
  busy: boolean
  active_session_id: string | null
  account_id: string
  name: string
  platform: string
  login_type: string
  login_status: string
  profile_path: string
  failure_count: number
  needs_attention: boolean
  last_error: string | null
  last_verified_at: string | null
}

export function accountLabel(account: AccountRecord) {
  return account.remark && !account.nickname ? `${account.name}（${account.remark}）` : account.name
}

export interface ProxyPoolRecord {
  pool_id: string
  name: string
  provider: string
  enabled: boolean
  endpoint_count: number
  healthy_endpoint_count: number
}

export const taskApi = {
  list: (params?: {
    purpose?: 'crawl' | 'login' | 'health'
    status?: string
    platform?: string
    keyword?: string
    limit?: number
    offset?: number
  }) => api.get<{ items: TaskRecord[]; total: number }>('/tasks', { params }),
  create: (payload: TaskCreatePayload) =>
    api.post<TaskRecord>('/tasks', payload),
  update: (taskId: string, payload: TaskCreatePayload, fingerprint: string) =>
    api.patch<TaskRecord>(`/tasks/${taskId}`, {
      ...payload,
      expected_fingerprint: fingerprint,
    }),
  get: (taskId: string) => api.get<TaskRecord>(`/tasks/${taskId}`),
  remove: (taskId: string, deleteResults: boolean) =>
    api.delete(`/tasks/${taskId}`, {
      params: { delete_results: deleteResults },
    }),
  clearResults: (taskId: string) => api.delete(`/tasks/${taskId}/results`),
  action: (
    taskId: string,
    action: 'start' | 'pause' | 'resume' | 'stop' | 'retry' | 'reset' | 'run',
  ) => api.post<TaskRecord>(`/tasks/${taskId}/${action}`),
  logs: (taskId: string, limit = 300) =>
    api.get(`/tasks/${taskId}/logs`, { params: { limit } }),
  results: (
    taskId: string,
    params?: { limit?: number; offset?: number; keyword?: string },
  ) => api.get(`/tasks/${taskId}/results`, { params }),
  exportUrl: (taskId: string, format = 'csv') =>
    `/api/tasks/${taskId}/export?format=${format}`,
  qrCodeUrl: (taskId: string) => `/api/tasks/${taskId}/qrcode`,
  capabilities: () => api.get<Capability[]>('/config/capabilities'),
}

export const accountApi = {
  list: (platform?: string) =>
    api.get<AccountRecord[]>('/accounts', { params: { platform } }),
  create: (payload: { platform: string; operations: string[]; remark: string; daily_budget: number | null; expires_at: string | null }) =>
    api.post<AccountRecord>('/accounts', payload),
  update: (accountId: string, payload: Record<string, unknown>) =>
    api.patch(`/accounts/${accountId}`, payload),
  login: (accountId: string) => api.post<TaskRecord>(`/accounts/${accountId}/login`),
  health: (accountId: string) => api.post<TaskRecord>(`/accounts/${accountId}/health`),
  logout: (id: string) => api.post(`/accounts/${id}/logout`),
  metadataReset: (id: string) => api.post(`/accounts/${id}/metadata-reset`),
  delete: (id: string) => api.delete(`/accounts/${id}`),
  trash: () => api.get<AccountRecord[]>('/accounts', { params: { status: 'deleted' } }),
  restore: (id: string) => api.post(`/accounts/${id}/restore`),
  purge: (id: string) => api.delete(`/accounts/${id}/purge`),
  empty: () => api.delete('/accounts/trash'),
}

export const proxyPoolApi = {
  list: () => api.get<ProxyPoolRecord[]>('/proxy-pools'),
  create: (payload: {
    name: string
    provider: string
    endpoints: { url: string }[]
  }) => api.post('/proxy-pools', payload),
  test: (poolId: string) => api.post(`/proxy-pools/${poolId}/test`),
}

export interface WorkerRecord {
  instance: string
  online: boolean
  accepting_tasks: boolean
  browser_ready: boolean
  seen_at: string
  started_at: string | null
  hostname: string | null
  process_id: number | null
  assignment: {
    task_id: string
    task_name: string
    task_status: string
    risk_blocked: boolean
    last_error: string | null
    verification_phase?: string | null
    platform: string
    shard_id: string
    shard_index: number
    shard_status: string
    target: string
    current_page: number
    attempt: number
    heartbeat_at: string | null
    account_name: string | null
    content_count: number
    comment_count: number
  } | null
}

export const workerApi = {
  list: (includeOffline = false) =>
    api.get<WorkerRecord[]>('/workers', {
      params: { include_offline: includeOffline },
    }),
  setAccepting: (instance: string, accepting: boolean) =>
    api.patch<WorkerRecord>(`/workers/${encodeURIComponent(instance)}`, {
      accepting_tasks: accepting,
    }),
  taskAction: (
    instance: string,
    assignment: NonNullable<WorkerRecord['assignment']>,
    action: 'pause' | 'stop',
  ) =>
    api.post(`/workers/${encodeURIComponent(instance)}/task-action`, {
      task_id: assignment.task_id,
      shard_id: assignment.shard_id,
      attempt: assignment.attempt,
      action,
    }),
}
