<script setup lang="ts">
import type { UsageState } from '../composables/useAccountUsage'
import type { AccountRow } from '../constants'
import { getAccountQuota } from '@/api'
import { useAccountForecast } from '../composables/useAccountForecast'
import AccountQuotaPanel from './AccountQuotaPanel/index.vue'
import AccountUsagePanel from './AccountUsagePanel.vue'

const props = defineProps<{
  account: AccountRow
  usageState: UsageState
  refreshing: boolean
}>()
const emit = defineEmits<{
  refreshQuota: [accountId: string]
  accountUpdated: [account: AccountRow]
}>()

const { account: details, loading, failed, retry } = useAccountForecast(props, getAccountQuota)
</script>

<template>
  <div class="grid items-stretch gap-3 p-4 lg:grid-cols-[1.05fr_2.45fr] xl:min-h-[19.25rem]">
    <AccountQuotaPanel
      :account="details"
      :refreshing="refreshing"
      @account-updated="emit('accountUpdated', $event)"
      @refresh-quota="emit('refreshQuota', $event)"
    >
      <p v-if="loading" role="status" class="m-0 mb-2 text-cp-xs text-cp-text-tertiary">
        正在计算额度预测…
      </p>
      <p v-else-if="failed" role="alert" class="m-0 mb-2 text-cp-xs text-cp-text-secondary">
        额度预测暂不可用
        <button type="button" class="ml-1 cursor-pointer text-cp-primary" @click="retry">
          重试预测
        </button>
      </p>
    </AccountQuotaPanel>
    <AccountUsagePanel
      v-if="usageState === 'ready'"
      :account="details"
      :refreshing="refreshing"
      :forecast-loading="loading"
      @refresh-quota="emit('refreshQuota', $event)"
    />
    <div v-else role="status" class="grid place-items-center rounded-lg bg-cp-bg-container p-4 text-cp-sm text-cp-text-tertiary">
      {{ usageState === 'loading' ? '正在加载用量…' : '用量暂不可用，请重试用量。' }}
    </div>
  </div>
</template>
