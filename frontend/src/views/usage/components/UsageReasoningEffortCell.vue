<script setup lang="ts">
import type { UsageReasoningRecord } from '../utils/reasoning'

import { Bot, SquareDashedBottomCode } from '@lucide/vue'
import { computed } from 'vue'
import { usageReasoningEffort } from '../utils/reasoning'

const props = defineProps<{
  record: UsageReasoningRecord
}>()

const effort = computed(() => usageReasoningEffort(props.record))
const effortTitle = computed(() => {
  const raw = props.record.reasoningEffort
  return raw && raw !== effort.value ? `请求中的 reasoning.effort 为 ${raw}` : undefined
})
</script>

<template>
  <span
    class="inline-flex items-center gap-1 whitespace-nowrap text-cp-sm font-bold text-cp-text"
  >
    <span :title="effortTitle">{{ effort }}</span>
    <span
      v-if="record.subagentKind"
      class="inline-flex shrink-0 text-cp-purple-text"
      title="子代理请求"
      aria-label="子代理请求"
    >
      <Bot class="size-3.5" stroke-width="2.2" />
    </span>
    <span
      v-if="record.subagentKind === 'review'"
      class="inline-flex shrink-0 text-cp-purple-text"
      title="Review 子代理请求"
      aria-label="Review 子代理请求"
    >
      <SquareDashedBottomCode class="size-3.25" stroke-width="2.2" />
    </span>
  </span>
</template>
