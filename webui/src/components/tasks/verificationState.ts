export const verificationLabels: Record<string, string> = {
  queued: '准备验证',
  ready: '等待人工验证',
  auto_solving: '自动处理验证',
  awaiting_human: '等待人工验证',
  awaiting_access: '接口受限，待人工确认',
  checking: '检查采集访问',
  cooling_down: '等待冷却',
  expired: '验证等待超时',
}

export const liveVerificationPhases = ['ready', 'auto_solving', 'awaiting_human', 'awaiting_access', 'checking']
