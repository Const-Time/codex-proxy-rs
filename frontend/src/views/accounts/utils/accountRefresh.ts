import type { AccountQuota } from '@/api'

export function needsTimedAccountRefresh(
  account: {
    provider: string
    quota: Pick<AccountQuota, 'modelRateLimits'> & {
      windows: Pick<AccountQuota['windows'][number], 'resetAt' | 'limitReached' | 'usedPercent'>[]
    }
  },
  since: number,
  now: number,
) {
  if (account.quota.modelRateLimits?.some(limit => Date.parse(limit.until) <= now))
    return true

  return account.provider === 'antigravity' && account.quota.windows.some((window) => {
    if (!window.resetAt || (!window.limitReached && (window.usedPercent ?? 0) <= 0))
      return false
    const reset = Date.parse(window.resetAt)
    return reset > since && reset <= now
  })
}
