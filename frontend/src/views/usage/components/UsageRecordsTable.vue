<script setup lang="ts">
import type { Ref } from 'vue'
import type { UsageDisplayRecord } from '../utils/records'
import type { BaseTableColumn } from '@/components/base/BaseTable/columns'
import { Minimize2 } from '@lucide/vue'
import { inject } from 'vue'
import BaseTable from '@/components/base/BaseTable/index.vue'
import ProviderIconGroup from '@/components/ProviderIconGroup.vue'
import { usageAccountText } from '../utils/account'
import {
  usageAuthenticationKind,
  usageIsCompact,
  usageUserAgent,
} from '../utils/records'
import { usageUserDisplay } from '../utils/user'
import UsageBillingCell from './UsageBillingCell.vue'
import UsageClientIpCell from './UsageClientIpCell.vue'
import UsageLatencyCell from './UsageLatencyCell.vue'
import UsageModelCell from './UsageModelCell.vue'
import UsageRateCell from './UsageRateCell.vue'
import UsageReasoningEffortCell from './UsageReasoningEffortCell.vue'
import UsageRecordTimeCell from './UsageRecordTimeCell.vue'
import UsageTokenCell from './UsageTokenCell.vue'
import UsageTransportBadge from './UsageTransportBadge.vue'
import UsageTurnStateCell from './UsageTurnStateCell.vue'

withDefaults(
  defineProps<{
    columns: BaseTableColumn<UsageDisplayRecord>[]
    rows: UsageDisplayRecord[]
    toolbarTarget?: HTMLElement | null
    scrollMaxHeight?: string
    loading?: boolean
    emptyText?: string
    all?: boolean
  }>(),
  {
    loading: false,
    emptyText: '暂无使用记录',
  },
)
// 使用记录表只负责该领域的单元格呈现；筛选与分页由页面组合。
const personal = inject<Readonly<Ref<boolean>>>('personalUsage')
const outcomeLabels: Record<string, string> = {
  succeeded: '成功',
  failed: '失败',
  incomplete: '未完成',
  cancelled: '已取消',
  running: '进行中',
}
</script>

<template>
  <BaseTable
    :key="personal ? 'personal' : 'admin'"
    :table-id="personal ? 'personal-usage-records' : 'usage-records'"
    :toolbar-target="toolbarTarget"
    :scroll-max-height="scrollMaxHeight"
    :columns="columns"
    :rows="rows"
    :loading="loading"
    :empty-text="emptyText"
  >
    <template v-if="$slots.toolbar" #toolbar>
      <slot name="toolbar" />
    </template>
    <template v-if="$slots['toolbar-actions']" #toolbar-actions>
      <slot name="toolbar-actions" />
    </template>
    <template v-if="all" #logicalOutcome="{ row }">
      <span class="text-cp-xs font-bold" :class="row.logicalOutcome === 'succeeded' ? 'text-cp-success-text' : row.logicalOutcome === 'cancelled' ? 'text-cp-text-secondary' : 'text-cp-warning-text'">
        {{ outcomeLabels[row.logicalOutcome ?? ''] || row.logicalOutcome || '—' }}
      </span>
    </template>
    <template #createdAtDisplay="{ row }">
      <UsageRecordTimeCell :display="row.createdAtDisplay" :datetime="row.createdAt" />
    </template>
    <template #userEmail="{ row }">
      <div class="grid min-w-0 gap-1">
        <span class="truncate text-cp-sm font-bold" :title="usageUserDisplay(row).description">
          {{ usageUserDisplay(row).label }}
        </span>
        <span v-if="row.username && row.userEmail" class="truncate text-cp-xs text-cp-text-secondary" :title="row.userEmail">
          {{ row.userEmail }}
        </span>
      </div>
    </template>
    <template #provider="{ row }">
      <ProviderIconGroup
        :provider="String(row.provider || '')"
        :authentication-kind="personal ? undefined : usageAuthenticationKind(row)"
      />
    </template>

    <template #accountEmail="{ row }">
      <span
        class="block max-w-full truncate font-mono text-cp-sm leading-none font-bold text-cp-text"
        :title="usageAccountText(row)"
      >
        {{ usageAccountText(row) }}
      </span>
    </template>

    <template #clientIp="{ row }">
      <UsageClientIpCell :record="row" />
    </template>

    <template #userAgent="{ row }">
      <span class="block max-w-full wrap-break-word whitespace-normal font-mono text-cp-sm leading-[1.4] font-emphasis text-cp-text-secondary">
        {{ usageUserAgent(row) }}
      </span>
    </template>

    <template #model="{ row }">
      <UsageModelCell :record="row" />
    </template>

    <template #reasoningEffort="{ row }">
      <UsageReasoningEffortCell :record="row" />
    </template>

    <template #route="{ row }">
      <div class="inline-flex max-w-full items-center gap-1.5 whitespace-nowrap">
        <code class="font-mono text-cp-sm font-emphasis">{{ row.route || '—' }}</code>
        <span
          v-if="usageIsCompact(row)"
          class="inline-flex shrink-0 text-cp-orange-text"
          title="压缩请求"
          aria-label="压缩请求"
        >
          <Minimize2 class="size-3.5" stroke-width="2.4" />
        </span>
      </div>
    </template>

    <template #clientTransport="{ row }">
      <UsageTransportBadge :transport="row.clientTransport" />
    </template>

    <template #upstreamTransport="{ row }">
      <UsageTransportBadge :transport="row.upstreamTransport" />
    </template>

    <template #tokenDetails="{ row }">
      <UsageTokenCell :record="row" />
    </template>

    <template #billing="{ row }">
      <UsageBillingCell :record="row" />
    </template>

    <template #latency="{ row }">
      <UsageLatencyCell :record="row" />
    </template>

    <template #generationRate="{ row }">
      <UsageRateCell :record="row" />
    </template>

    <template #turnState="{ row }">
      <UsageTurnStateCell :value="row.turnState" :source="row.turnStateSource" />
    </template>

    <template v-if="$slots.actions" #actions="scope">
      <slot name="actions" v-bind="scope" />
    </template>
  </BaseTable>
</template>
