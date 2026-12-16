<script setup lang="ts">
import type { UsageState } from '../../composables/useAccountUsage'
import type { AccountRow } from '../../constants'

import { computed } from 'vue'
import { groupedAccountQuotaWindows, visibleSummaryQuotaWindows } from '../../constants'
import { accountUsageWindowLabel } from '../../utils/quotaPresentation'
import AccountUsageWindow from '../AccountUsageWindow/index.vue'
import { quotaWindowPresentation } from '../AccountUsageWindow/presenter'
import AccountQuotaSummaryEntry from './Entry.vue'
import { recentlyUsedQuotaEntry, representativeQuotaWindow } from './presenter'

const props = defineProps<{
  account: AccountRow
  usageState: UsageState
}>()

const quotaWindows = computed(() => props.account.quota.windows)
const visibleQuotaWindows = computed(() => visibleSummaryQuotaWindows(quotaWindows.value))
const summaryEntries = computed(() => groupedAccountQuotaWindows(visibleQuotaWindows.value))
const hasUsage = computed(() => (props.account.usage.requestCount ?? 0) > 0)
const recentUsageEntry = computed(() => recentlyUsedQuotaEntry(
  summaryEntries.value,
  props.account.usage.models,
))
const currentUsageWindow = computed(() => representativeQuotaWindow(recentUsageEntry.value))
const currentUsageDisplay = computed(() => currentUsageWindow.value?.usedPercentDisplay ?? '—')
const currentUsageTextClass = computed(() => currentUsageWindow.value
  ? quotaWindowPresentation(currentUsageWindow.value, '2px').percentTextClass
  : 'text-cp-text-quaternary')
const usageWindowLabel = computed(() => accountUsageWindowLabel(props.account.usage))
const additionalEntryCount = computed(() => Math.max(summaryEntries.value.length - 1, 0))
</script>

<template>
  <div class="box-border grid min-h-16.5 w-full min-w-0 content-center gap-1.5 py-1.5">
    <span v-if="usageState !== 'ready' && account.authenticationKind === 'api_key'" class="text-cp-xs text-cp-text-tertiary">
      {{ usageState === 'loading' ? '用量加载中…' : '用量暂不可用' }}
    </span>
    <template v-else-if="account.authenticationKind === 'api_key'">
      <span
        class="flex min-w-0 items-baseline gap-1 font-mono tabular-nums"
        title="本地累计总 Token"
      >
        <strong class="truncate text-cp-xs font-heavy text-cp-text">{{ account.usage.totalTokensDisplay }}</strong>
        <span class="shrink-0 text-[9px] font-emphasis tracking-[0.02em] text-cp-text-quaternary">Tokens</span>
      </span>
      <div class="grid min-w-0 gap-1.5">
        <span class="text-[10px] leading-3 font-bold text-cp-text-quaternary">{{ usageWindowLabel }}</span>
        <div class="h-1 w-full rounded-full bg-cp-success" title="上游额度未提供；绿色条不表示剩余额度" aria-hidden="true" />
      </div>
    </template>
    <template v-else-if="summaryEntries.length > 0">
      <div
        v-if="usageState !== 'ready' || hasUsage || currentUsageWindow"
        class="flex min-w-0 items-baseline justify-between gap-2 leading-none"
      >
        <span v-if="usageState !== 'ready'" class="text-cp-xs text-cp-text-tertiary">
          {{ usageState === 'loading' ? '用量加载中…' : '用量暂不可用' }}
        </span>
        <span
          v-else-if="hasUsage"
          class="flex min-w-0 items-baseline gap-1 font-mono tabular-nums"
          :title="`${usageWindowLabel}总 Token`"
        >
          <strong class="truncate text-cp-xs font-heavy text-cp-text">
            {{ account.usage.totalTokensDisplay }}
          </strong>
          <span class="shrink-0 text-[9px] font-emphasis tracking-[0.02em] text-cp-text-quaternary">
            Tokens
          </span>
        </span>
        <span
          v-if="currentUsageWindow"
          class="ml-auto flex shrink-0 items-baseline gap-1 text-[9px] font-emphasis text-cp-text-quaternary"
          title="最近使用额度的当前已用比例"
        >
          <span>使用率</span>
          <strong class="font-mono font-heavy tabular-nums" :class="currentUsageTextClass">
            {{ currentUsageDisplay }}
          </strong>
        </span>
      </div>

      <div v-if="recentUsageEntry" class="flex min-w-0 items-end gap-2">
        <div class="flex min-w-0 flex-1">
          <AccountQuotaSummaryEntry
            :label="recentUsageEntry.label"
            :windows="recentUsageEntry.windows"
            :show-percentage="false"
          />
        </div>
        <span
          v-if="additionalEntryCount > 0"
          class="grid h-5 min-w-5 shrink-0 place-items-center rounded-cp bg-cp-fill-quaternary px-1.5 font-mono text-[9px] font-heavy tabular-nums text-cp-text-tertiary"
          :title="`另有 ${additionalEntryCount} 个额度组，可展开账号查看`"
        >
          +{{ additionalEntryCount }}
        </span>
      </div>
    </template>
    <AccountUsageWindow v-else variant="compact" />
  </div>
</template>
