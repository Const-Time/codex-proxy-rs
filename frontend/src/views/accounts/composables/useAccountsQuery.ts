import type { BaseTableSort } from '@/components/base/BaseTable/columns'
import { useDocumentVisibility, useIntervalFn, watchDebounced } from '@vueuse/core'

import { computed, onMounted, shallowRef, watch } from 'vue'
import { getAccounts } from '@/api'
import { toast } from '@/components/base/BaseToast'
import { usePagedQuery } from '@/composables/usePagedQuery'
import { errorMessage } from '@/utils/async'
import { needsTimedAccountRefresh } from '../utils/accountRefresh'
import { useAccountUsage } from './useAccountUsage'

type AccountRow = Awaited<ReturnType<typeof getAccounts>>['items'][number]
type AccountSummary = Awaited<ReturnType<typeof getAccounts>>['summary']
type AccountSummaryStatusKey = Exclude<keyof AccountSummary, 'total'>

const summaryKeyByStatus = {
  normal: 'normal',
  quota_exhausted: 'quotaExhausted',
  rate_limited: 'rateLimited',
  disabled: 'disabled',
  error: 'error',
} as const satisfies Record<AccountRow['status'], AccountSummaryStatusKey>

export function useAccountsQuery() {
  const searchQuery = shallowRef('')
  const providerQuery = shallowRef('')
  const statusQuery = shallowRef('')
  const groupQuery = shallowRef('')
  const sort = shallowRef<BaseTableSort>()
  const hasLoaded = shallowRef(false)
  const accountSummary = shallowRef({
    total: 0,
    normal: 0,
    quotaExhausted: 0,
    rateLimited: 0,
    disabled: 0,
    error: 0,
  })

  const { loadUsage, usageState, withUsage, retryUsage } = useAccountUsage(getAccounts)
  const query = usePagedQuery({
    initialPageSize: 20,
    load: async ({ page, pageSize }, signal) => {
      const params = {
        page,
        pageSize,
        search: searchQuery.value,
        provider: providerQuery.value || undefined,
        status: statusQuery.value || undefined,
        groupId: groupQuery.value || undefined,
        sortBy: sort.value?.key,
        sortDirection: sort.value?.direction,
      }
      const result = await getAccounts({ ...params, view: 'directory' }, signal)
      return { ...result, params }
    },
    onSuccess: (result) => {
      accountSummary.value = result.summary
      hasLoaded.value = true
      void loadUsage(result.params, result.items, result.page.total)
    },
    onError: (error) => {
      toast.error(errorMessage(error, '账号加载失败'))
    },
  })
  const accounts = computed(() => query.items.value.map(withUsage))
  const usageFailed = computed(() => accounts.value.some(row => usageState(row) === 'failed'))

  const accountPagination = computed(() => ({
    currentPage: query.page.value,
    pageSize: query.pageSize.value,
    total: query.total.value,
  }))

  const visibility = useDocumentVisibility()
  let lastVisibleCheck = Date.now()
  function refreshTimedAccounts() {
    if (visibility.value !== 'visible' || query.loading.value)
      return

    // 给后台复查和一次重试留出时间，切回页面时也覆盖隐藏期间到期的窗口
    const since = lastVisibleCheck - 10 * 60_000
    const now = Date.now()
    lastVisibleCheck = now
    const shouldRefresh = accounts.value.some(account => needsTimedAccountRefresh(account, since, now))
    if (shouldRefresh)
      void query.execute({ silent: true })
  }
  useIntervalFn(refreshTimedAccounts, 60_000)
  watch(visibility, refreshTimedAccounts)

  function handlePageChange(page: number) {
    query.page.value = page
    void query.execute()
  }

  function handlePageSizeChange(pageSize: number) {
    query.pageSize.value = pageSize
    query.page.value = 1
    void query.execute()
  }

  function handleSortChange(nextSort: BaseTableSort | undefined) {
    sort.value = nextSort
    query.page.value = 1
    void query.execute()
  }

  function replaceAccount(updated: AccountRow) {
    const index = query.items.value.findIndex(account => account.id === updated.id)
    if (index < 0)
      return false

    const current = query.items.value[index]
    if (!current)
      return false

    updateAccountSummary(current.status, updated.status)

    if (statusQuery.value && statusQuery.value !== updated.status) {
      query.items.value = query.items.value.filter(account => account.id !== updated.id)
      query.total.value = Math.max(0, query.total.value - 1)
      return false
    }

    const rows = [...query.items.value]
    rows[index] = updated
    query.items.value = rows
    return true
  }

  function updateAccountSummary(
    previousStatus: AccountRow['status'],
    nextStatus: AccountRow['status'],
  ) {
    if (previousStatus === nextStatus)
      return

    const previousKey = summaryKeyByStatus[previousStatus]
    const nextKey = summaryKeyByStatus[nextStatus]
    const summary = { ...accountSummary.value }
    summary[previousKey] = Math.max(0, summary[previousKey] - 1)
    summary[nextKey] += 1
    accountSummary.value = summary
  }

  watchDebounced(
    searchQuery,
    () => {
      void query.reloadFromStart()
    },
    { debounce: 250 },
  )

  watch([providerQuery, statusQuery, groupQuery], () => {
    void query.reloadFromStart()
  })

  onMounted(() => {
    void query.execute()
  })

  return {
    page: query.page,
    pageSize: query.pageSize,
    totalAccounts: query.total,
    loading: query.loading,
    hasLoaded,
    loadError: computed(() => query.error.value ? errorMessage(query.error.value, '账号加载失败') : ''),
    accounts,
    usageState,
    usageFailed,
    retryUsage,
    loadAccounts: query.execute,
    refreshAccountsSilently: () => query.execute({ silent: true }),
    searchQuery,
    providerQuery,
    statusQuery,
    groupQuery,
    sort,
    accountSummary,
    accountPagination,
    replaceAccount,
    handlePageChange,
    handlePageSizeChange,
    handleSortChange,
  }
}
