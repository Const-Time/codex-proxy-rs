<script setup lang="ts">
import type { AccountGroupFormValue } from '../composables/useAccountGroups'
import type { AccountGroup } from '@/api'
import { computed } from 'vue'
import BaseButton from '@/components/base/BaseButton.vue'

import BaseColorPicker from '@/components/base/BaseColorPicker/index.vue'
import BaseFormItem from '@/components/base/BaseForm/FormItem.vue'
import BaseForm from '@/components/base/BaseForm/index.vue'
import BaseInput from '@/components/base/BaseInput.vue'
import BaseModal from '@/components/base/BaseModal/index.vue'
import BaseSelect from '@/components/base/BaseSelect.vue'
import BaseSwitch from '@/components/base/BaseSwitch.vue'
import BaseTextarea from '@/components/base/BaseTextarea.vue'
import MultiplierScopeSelect from '@/components/MultiplierScopeSelect.vue'
import AccountDispatchHoursField from '@/views/accounts/components/AccountDispatchHoursField.vue'
import AccountModelAccessField from '@/views/accounts/components/AccountModelAccessField.vue'
import { useGroupModelOptions } from '../composables/useGroupModelOptions'
import { ACCOUNT_GROUP_COLOR_PRESETS } from '../constants'

const props = defineProps<{
  group: AccountGroup | null
  saving: boolean
}>()
const emit = defineEmits<{
  save: []
}>()
const open = defineModel<boolean>({ required: true })
const form = defineModel<AccountGroupFormValue>('form', { required: true })
const { options: modelOptions, loading: loadingModels, message: modelMessage, reload: reloadModels } = useGroupModelOptions(open, () => props.group)
const title = computed(() => props.group ? '编辑分组' : '创建分组')
const fastModeOptions = [
  { value: 'default', label: '跟随客户端' },
  { value: 'disabled', label: '禁用 Fast 和 Ultrafast' },
  { value: 'enabled', label: '强制 Fast' },
  { value: 'ultrafast', label: '强制 Ultrafast' },
]
</script>

<template>
  <BaseModal
    v-model="open"
    :title="title"
    :description="group ? undefined : '创建后，可在账号管理中将账号加入这个分组。'"
    size="md"
    :dismissible="!saving"
  >
    <BaseForm class="grid gap-5">
      <BaseFormItem label="分组名称" required>
        <BaseInput
          v-model="form.name"
          aria-label="分组名称"
          placeholder="例如：生产账号"
          :disabled="saving"
        />
      </BaseFormItem>
      <BaseFormItem label="分组颜色" required>
        <BaseColorPicker
          v-model="form.color"
          label="选择分组颜色"
          :presets="ACCOUNT_GROUP_COLOR_PRESETS"
          :disabled="saving"
        />
      </BaseFormItem>
      <AccountDispatchHoursField v-model="form.dispatchHours" :disabled="saving" />
      <p v-if="form.dispatchHours.enabled" class="m-0 text-cp-xs text-cp-text-secondary">
        账号和分组都在允许时段内才会分配请求。密钥绑定多个分组时，只从当前可用且允许该模型的分组选择账号。
      </p>
      <AccountModelAccessField v-model="form.modelAccess" :model-options="modelOptions" :model-options-loading="loadingModels" :disabled="saving" />
      <BaseFormItem label="Fast 模式">
        <BaseSelect v-model="form.fastMode" :options="fastModeOptions" :disabled="saving" />
      </BaseFormItem>
      <div class="flex flex-wrap gap-x-6 gap-y-3">
        <BaseSwitch v-model="form.allowImageGeneration" label="允许生成图片" show-label :disabled="saving" />
        <BaseSwitch v-model="form.allowSubagents" label="允许协作子代理" show-label :disabled="saving" />
      </div>
      <div class="grid gap-4 sm:grid-cols-2">
        <BaseFormItem label="每用户日限额（USD）">
          <BaseInput v-model="form.dailyLimitUsd" type="number" min="0" step="any" aria-label="每用户日限额" :disabled="saving" />
        </BaseFormItem>
        <BaseFormItem label="每用户周限额（USD）">
          <BaseInput v-model="form.weeklyLimitUsd" type="number" min="0" step="any" aria-label="每用户周限额" :disabled="saving" />
        </BaseFormItem>
      </div>
      <p class="m-0 text-cp-sm text-cp-text-secondary">
        0 表示不限。每位用户在本组的所有密钥共享额度；用户之间独立计算。
      </p>
      <div class="grid gap-3" role="group" aria-label="模型计费倍率">
        <div class="flex items-center justify-between gap-3">
          <span class="text-cp-sm font-semibold">模型计费倍率</span>
          <BaseButton size="sm" :loading="loadingModels" :disabled="saving || !group" @click="reloadModels">
            刷新模型
          </BaseButton>
          <BaseButton size="sm" :disabled="saving || loadingModels || !modelOptions.length || form.modelMultipliers.length >= 200" @click="form.modelMultipliers.push({ model: '', multiplier: '1', scope: 'all' })">
            添加模型
          </BaseButton>
        </div>
        <p class="m-0 text-cp-sm text-cp-text-secondary">
          按请求模型名称精确匹配，未配置时为 1 倍。选中费用项按倍率计入消费及日/周限额；仅新请求生效，历史请求不变。
        </p>
        <p v-if="modelMessage" role="status" class="m-0 text-cp-sm text-cp-text-secondary">
          {{ modelMessage }}
        </p>
        <div v-for="(row, index) in form.modelMultipliers" :key="index" class="grid grid-cols-[minmax(0,1fr)_6rem_auto] items-center gap-2">
          <BaseSelect v-model="row.model" :aria-label="`模型名称 ${index + 1}`" :options="modelOptions.filter(option => option.value === row.model || !form.modelMultipliers.some(other => other.model === option.value))" :placeholder="loadingModels ? '加载模型中...' : '选择分组账号的模型'" :disabled="saving || loadingModels" />
          <BaseInput v-model="row.multiplier" :aria-label="`计费倍率 ${index + 1}`" type="number" min="0" max="1000" step="any" :disabled="saving" />
          <BaseButton size="sm" :disabled="saving" @click="form.modelMultipliers.splice(index, 1)">
            移除
          </BaseButton>
          <MultiplierScopeSelect v-model="row.scope" class="col-span-full rounded-cp bg-cp-fill-quaternary p-3" :disabled="saving" />
        </div>
      </div>
      <BaseFormItem label="描述（可选）">
        <BaseTextarea
          v-model="form.description"
          aria-label="分组描述"
          :rows="4"
          placeholder="说明这个分组的用途..."
          :disabled="saving"
        />
      </BaseFormItem>
    </BaseForm>

    <template #footer>
      <BaseButton variant="secondary" :disabled="saving" @click="open = false">
        取消
      </BaseButton>
      <BaseButton
        variant="primary"
        :loading="saving"
        :disabled="!form.name.trim()"
        @click="emit('save')"
      >
        保存分组
      </BaseButton>
    </template>
  </BaseModal>
</template>
