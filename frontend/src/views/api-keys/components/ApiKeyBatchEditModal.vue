<script setup lang="ts">
import type { ApiKeyBatchEditForm } from '../composables/useApiKeyMutations'
import type { UserGroup } from '@/api/modules/users'
import { computed } from 'vue'
import BaseButton from '@/components/base/BaseButton.vue'
import BaseFormItem from '@/components/base/BaseForm/FormItem.vue'
import BaseForm from '@/components/base/BaseForm/index.vue'
import BaseInput from '@/components/base/BaseInput.vue'
import BaseModal from '@/components/base/BaseModal/index.vue'
import BaseSegmented from '@/components/base/BaseSegmented.vue'
import BaseSelect from '@/components/base/BaseSelect.vue'
import { useAuthStore } from '@/stores/modules/auth'

const props = defineProps<{
  groups: UserGroup[]
  groupLoading: boolean
  selectedCount: number
  saving: boolean
}>()
const emit = defineEmits<{ save: [] }>()
const open = defineModel<boolean>({ required: true })
const form = defineModel<ApiKeyBatchEditForm>('form', { required: true })
const authStore = useAuthStore()

const statusOptions = [
  { value: 'preserve', label: '保留' },
  { value: 'enable', label: '启用' },
  { value: 'disable', label: '禁用' },
]
const groupOptions = computed(() => [
  { value: '', label: '保留现有授权分组' },
  ...props.groups.filter(group => group.enabled).map(group => ({ value: group.id, label: group.name })),
])
const canSave = computed(() => {
  const { enabled, groupId, maxConcurrency, requestsPerMinute } = form.value
  const groupValid = !groupId || (!props.groupLoading && groupOptions.value.some(option => option.value === groupId))
  const changesLimits = authStore.isAdmin && Boolean(maxConcurrency.trim() || requestsPerMinute.trim())
  return groupValid && (enabled !== 'preserve' || Boolean(groupId) || changesLimits)
})
</script>

<template>
  <BaseModal
    v-model="open"
    title="批量编辑 API Key"
    :description="`将更改应用到选中的 ${selectedCount} 个 API Key。`"
    size="md"
    :dismissible="!saving"
  >
    <BaseForm class="grid gap-5">
      <BaseFormItem label="密钥状态">
        <BaseSegmented v-model="form.enabled" class="w-full" label="密钥状态" :options="statusOptions" :disabled="saving" />
      </BaseFormItem>

      <BaseFormItem label="授权分组" description="选择新分组将替换这些密钥原有的授权分组。">
        <BaseSelect v-model="form.groupId" :options="groupOptions" :disabled="saving || groupLoading" />
        <p v-if="!groupLoading && groupOptions.length === 1" class="mt-2 mb-0 text-cp-sm text-cp-text-secondary" role="status">
          暂无可用的授权分组。
        </p>
      </BaseFormItem>

      <template v-if="authStore.isAdmin">
        <div class="grid gap-4 sm:grid-cols-2">
          <BaseFormItem label="最大并发">
            <BaseInput v-model="form.maxConcurrency" inputmode="numeric" placeholder="留空保留" :disabled="saving" />
          </BaseFormItem>
          <BaseFormItem label="每分钟请求数（RPM）">
            <BaseInput v-model="form.requestsPerMinute" inputmode="numeric" placeholder="留空保留" :disabled="saving" />
          </BaseFormItem>
        </div>
        <p class="m-0 text-cp-sm text-cp-text-secondary">
          0 表示密钥不限，用户级限制仍然生效。
        </p>
      </template>
    </BaseForm>

    <template #footer>
      <BaseButton variant="secondary" :disabled="saving" @click="open = false">
        取消
      </BaseButton>
      <BaseButton variant="primary" :loading="saving" :disabled="saving || !canSave" @click="emit('save')">
        保存更改
      </BaseButton>
    </template>
  </BaseModal>
</template>
