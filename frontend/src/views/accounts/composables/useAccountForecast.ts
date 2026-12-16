import type { UsageState } from './useAccountUsage'
import type { Account, getAccountQuota } from '@/api'
import { computed, shallowRef, watch } from 'vue'
import { shouldShowWindowEstimate, supportsAccountQuotaForecast } from '../utils/quotaPresentation.ts'

/** Scoped to one expanded row. The GET reads stored quota, never a provider refresh. */
export function useAccountForecast(
  props: { account: Account, usageState: UsageState, refreshing: boolean },
  fetchQuota: typeof getAccountQuota,
) {
  const details = shallowRef<Account>()
  const loading = shallowRef(false)
  const failed = shallowRef(false)
  const attempt = shallowRef(0)

  watch([() => props.account, () => props.usageState, () => props.refreshing, attempt], async ([row, state, refreshing], _, onCleanup) => {
    details.value = undefined
    loading.value = false
    failed.value = false
    if (state !== 'ready' || refreshing || !supportsAccountQuotaForecast(row)
      || !row.quota.windows.length || row.quota.windows.some(shouldShowWindowEstimate)) {
      return
    }

    const request = new AbortController()
    onCleanup(() => request.abort())
    loading.value = true
    try {
      const { account } = await fetchQuota({ accountId: row.id }, request.signal)
      if (request.signal.aborted)
        return
      if (account.id !== row.id) {
        failed.value = true
        return
      }
      details.value = { ...row, quota: account.quota, usage: account.usage }
    }
    catch {
      if (!request.signal.aborted)
        failed.value = true
    }
    finally {
      if (!request.signal.aborted)
        loading.value = false
    }
  }, { immediate: true })

  return {
    account: computed(() => details.value ?? props.account),
    loading,
    failed,
    retry: () => { attempt.value++ },
  }
}
