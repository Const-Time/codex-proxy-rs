<script setup lang="ts">
import { Pencil, Plus, Trash2 } from '@lucide/vue'

import BaseButton from '@/components/base/BaseButton.vue'

defineProps<{
  batchEditing: boolean
  batchDeleting: boolean
  selectedCount: number
}>()

const emit = defineEmits<{
  create: []
  editSelected: []
  deleteSelected: []
}>()
</script>

<template>
  <div
    class="flex min-w-0 flex-wrap items-center gap-2"
    role="group"
    aria-label="API Key 筛选与操作"
  >
    <div class="flex min-w-0 flex-wrap items-center justify-end gap-2">
      <BaseButton
        v-if="selectedCount > 0"
        variant="secondary"
        :disabled="batchEditing || batchDeleting"
        @click="emit('editSelected')"
      >
        <template #icon>
          <Pencil class="size-4 text-cp-link" />
        </template>
        批量编辑
      </BaseButton>
      <BaseButton
        v-if="selectedCount > 0"
        variant="destructive"
        :disabled="batchDeleting || batchEditing"
        @click="emit('deleteSelected')"
      >
        <template #icon>
          <Trash2 class="size-4" />
        </template>
        删除选中 ({{ selectedCount }})
      </BaseButton>
      <BaseButton variant="primary" @click="emit('create')">
        <template #icon>
          <Plus class="size-4" />
        </template>
        创建 API Key
      </BaseButton>
    </div>
  </div>
</template>
