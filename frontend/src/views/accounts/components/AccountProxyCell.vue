<script setup lang="ts">
import type { AccountRow } from '../constants'
import { Globe } from '@lucide/vue'
import { computed } from 'vue'
import BasePopover from '@/components/base/BasePopover.vue'

const props = defineProps<{ proxy: AccountRow['outboundProxySummary'], endpoint: string | null }>()
const label = computed(() => props.proxy?.name || props.endpoint || '默认出口')
const location = computed(() => props.proxy?.lastTestSuccess && props.proxy.exitIp ? props.proxy.location : null)
const flag = computed(() => {
  const country = location.value?.country
  if (!country || !/^[A-Z]{2}$/.test(country))
    return ''
  return String.fromCodePoint(...Array.from(country, char => char.charCodeAt(0) + 0x1F1E6 - 65))
})
</script>

<template>
  <BasePopover placement="top" trigger="hover-click" :hover-delay="240" role="tooltip">
    <template #trigger="{ open }">
      <button type="button" class="inline-flex h-7 min-w-7 cursor-help items-center justify-center" :aria-label="label" :aria-expanded="open">
        <span v-if="flag" class="text-lg">{{ flag }}</span>
        <Globe v-else-if="proxy || endpoint" class="size-4 text-cp-text-secondary" aria-hidden="true" />
        <span v-else>—</span>
      </button>
    </template>
    <div class="grid max-w-xs gap-1 px-3 py-2 text-xs wrap-anywhere text-cp-text-secondary">
      <strong class="text-sm text-cp-text">{{ label }}</strong>
      <span v-if="endpoint && endpoint !== label" class="font-mono">{{ endpoint }}</span>
      <span v-if="location">{{ location.country }} · {{ location.region }} · {{ location.city }} · {{ location.timezone }}</span>
      <span v-else-if="proxy">{{ proxy.lastTestSuccess === null ? '尚未测试' : proxy.lastTestSuccess ? '未识别出口地区' : '上次连通性测试失败' }}</span>
      <span v-if="proxy?.lastTestSuccess && proxy.exitIp" class="font-mono">{{ proxy.exitIp }}</span>
    </div>
  </BasePopover>
</template>
