import type { Account, getAccounts } from '@/api'
import { onScopeDispose, shallowRef } from 'vue'

type ListParams = Parameters<typeof getAccounts>[0]
export type UsageState = 'loading' | 'failed' | 'ready'

/** The directory is already usable. Enrich only rows from that exact response. */
export function useAccountUsage(fetchPage: typeof getAccounts) {
  const enriched = shallowRef(new Map<Account, Account | undefined>())
  const loading = shallowRef(false)
  let controller: AbortController | undefined
  let lastParams: ListParams | undefined

  function usageState(row: Account): UsageState {
    if (!enriched.value.has(row) || enriched.value.get(row))
      return 'ready'
    return loading.value ? 'loading' : 'failed'
  }

  function loadUsage(params: ListParams, rows: Account[], total: number) {
    controller?.abort()
    // The directory owns row order. When all results fit on one page, avoid
    // repeating the retained-history scan used to sort by tokens/last use.
    const singlePage = params.page === 1 && rows.length === total
    lastParams = singlePage && (params.sortBy === 'usage' || params.sortBy === 'lastUsedAt')
      ? { ...params, sortBy: undefined, sortDirection: undefined }
      : params
    enriched.value = new Map(rows.map(row => [row, undefined]))
    if (rows.length)
      return fetchMissing(lastParams)
    loading.value = false
  }

  async function fetchMissing(params: ListParams) {
    const request = new AbortController()
    controller = request
    loading.value = true
    try {
      const result = await fetchPage({ ...params, view: 'usage' }, request.signal)
      if (request.signal.aborted)
        return

      const byId = new Map(result.items.map(row => [row.id, row]))
      // Rows can move between pages while reading usage. A manual update
      // replaces the row object and must also win over this older response.
      const next = new Map(enriched.value)
      for (const [row, existing] of next) {
        const updated = byId.get(row.id)
        if (updated && !existing)
          next.set(row, { ...row, usage: updated.usage, quota: updated.quota })
      }
      enriched.value = next
    }
    catch {
      // Leave the directory intact and allow retrying just the missing usage.
    }
    finally {
      if (!request.signal.aborted) {
        loading.value = false
        controller = undefined
      }
    }
  }

  function retryUsage() {
    if (lastParams && !loading.value)
      return fetchMissing(lastParams)
  }

  onScopeDispose(() => controller?.abort())

  return {
    loadUsage,
    retryUsage,
    usageState,
    withUsage: (row: Account) => enriched.value.get(row) ?? row,
  }
}
