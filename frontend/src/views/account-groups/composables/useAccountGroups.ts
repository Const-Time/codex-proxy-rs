import type { AccountGroup, AccountGroupPolicy, ApiKey, MultiplierScope } from '@/api'
import { watchDebounced } from '@vueuse/core'
import { computed, onMounted, ref, shallowRef, watch } from 'vue'
import {
  createAccountGroup,
  deleteAccountGroup,
  disableAccountGroup,
  enableAccountGroup,
  getAccountGroups,
  getApiKeys,
  updateAccountGroup,
} from '@/api'

import { toast } from '@/components/base/BaseToast'
import { useAsyncAction } from '@/composables/useAsyncAction'
import { useIdSet } from '@/composables/useIdSet'
import { usePagedQuery } from '@/composables/usePagedQuery'
import { errorMessage } from '@/utils/async'
import { normalizeRgbaHexColor } from '@/utils/color'
import { formatDateTime } from '@/utils/date'
import { validScope } from '@/utils/multiplierScope'
import { copyDispatchHours, dispatchHoursError } from '@/views/accounts/utils/dispatchHours'
import { accountModelAccessError } from '@/views/accounts/utils/modelAccess'
import { DEFAULT_ACCOUNT_GROUP_COLOR } from '../constants'

export interface AccountGroupFormValue extends AccountGroupPolicy {
  modelMultipliers: { model: string, multiplier: string, scope: MultiplierScope }[]
  dailyLimitUsd: string
  weeklyLimitUsd: string
  name: string
  description: string
  color: string
}

export function useAccountGroups() {
  const searchQuery = shallowRef('')
  const statusQuery = shallowRef('')
  const showFormModal = shallowRef(false)
  const showDeleteModal = shallowRef(false)
  const showBatchDeleteModal = shallowRef(false)
  const showDisableModal = shallowRef(false)
  const selectedIds = ref<Set<string>>(new Set())
  const editingGroup = shallowRef<AccountGroup | null>(null)
  const pendingDeleteGroup = shallowRef<AccountGroup | null>(null)
  const pendingDisableGroup = shallowRef<AccountGroup | null>(null)
  const clientKeys = shallowRef<ApiKey[]>([])
  const form = ref<AccountGroupFormValue>(emptyForm())
  const savingAction = useAsyncAction()
  const deletingAction = useAsyncAction()
  const batchDeletingAction = useAsyncAction()
  const disablingAction = useAsyncAction()
  const updatingStatusGroups = useIdSet<string>()

  const query = usePagedQuery({
    initialPageSize: 20,
    load: ({ page, pageSize }, signal) =>
      getAccountGroups({
        page,
        pageSize,
        search: searchQuery.value.trim() || undefined,
        enabled: statusQuery.value ? statusQuery.value === 'enabled' : undefined,
      }, signal),
    onError: error => toast.error(errorMessage(error, '账号分组加载失败')),
  })

  const groups = computed(() => query.items.value.map(group => ({
    ...group,
    updatedAtDisplay: formatDateTime(group.updatedAt),
  })))
  const pagination = computed(() => ({
    currentPage: query.page.value,
    pageSize: query.pageSize.value,
    total: query.total.value,
  }))
  const saving = savingAction.loading
  const deleting = deletingAction.loading
  const batchDeleting = batchDeletingAction.loading
  const disabling = disablingAction.loading
  const updatingStatusGroupIds = updatingStatusGroups.ids
  const referencedKeyNames = computed(() => {
    const groupId = pendingDisableGroup.value?.id
    if (!groupId)
      return []
    return referenceKeyNamesFor(groupId)
  })

  function referenceKeyNamesFor(groupId: string) {
    return clientKeys.value
      .filter(key => key.groups.some(group => group.id === groupId))
      .map(key => key.name || key.prefix)
  }

  async function loadReferenceKeys() {
    clientKeys.value = []
    try {
      const items: ApiKey[] = []
      let cursor: string | undefined
      do {
        const result = await getApiKeys({ limit: 200, cursor })
        items.push(...result.items)
        cursor = result.nextCursor ?? undefined
      } while (cursor)
      clientKeys.value = items
    }
    catch {
      clientKeys.value = []
    }
  }

  function openCreate() {
    editingGroup.value = null
    form.value = emptyForm()
    showFormModal.value = true
  }

  function openEdit(group: AccountGroup) {
    editingGroup.value = group
    form.value = {
      modelAccess: { mode: group.modelAccess?.mode ?? 'all', models: [...(group.modelAccess?.models ?? [])] },
      dispatchHours: copyDispatchHours(group.dispatchHours),
      fastMode: group.fastMode ?? 'default',
      allowImageGeneration: group.allowImageGeneration ?? true,
      allowSubagents: group.allowSubagents ?? true,
      modelMultipliers: Object.entries(group.modelMultipliers).map(([model, multiplier]) => ({ model, multiplier: typeof multiplier === 'string' ? multiplier : multiplier.multiplier, scope: typeof multiplier === 'string' ? 'all' : JSON.parse(JSON.stringify(multiplier.scope)) })),
      dailyLimitUsd: group.dailyLimitUsd,
      weeklyLimitUsd: group.weeklyLimitUsd,
      name: group.name,
      description: group.description ?? '',
      color: group.color,
    }
    showFormModal.value = true
  }

  async function save() {
    if (saving.value)
      return
    const name = form.value.name.trim()
    if (!name) {
      toast.warning('请输入分组名称')
      return
    }
    const { dispatchHours, modelAccess, fastMode, allowImageGeneration, allowSubagents } = form.value
    const hoursError = dispatchHoursError(dispatchHours)
    if (hoursError) {
      toast.warning(hoursError)
      return
    }
    const modelError = accountModelAccessError(modelAccess)
    if (modelError) {
      toast.warning(modelError)
      return
    }
    const dailyLimitUsd = form.value.dailyLimitUsd.trim() || '0'
    const weeklyLimitUsd = form.value.weeklyLimitUsd.trim() || '0'
    if (![dailyLimitUsd, weeklyLimitUsd].every(value => /^\d{1,10}(?:\.\d{1,10})?$/.test(value))) {
      toast.warning('限额须为非负金额，最多 10 位小数')
      return
    }
    const rates = form.value.modelMultipliers
    if (rates.length > 200 || rates.some(row => !validScope(row.scope) || !row.model.trim() || !/^\d{1,4}(?:\.\d{1,10})?$/.test(row.multiplier) || Number(row.multiplier) > 1000)
      || new Set(rates.map(row => row.model.trim())).size !== rates.length) {
      toast.warning('模型名称不能重复或为空；倍率须为 0 至 1000，最多 10 位小数，且至少选择一个费用项')
      return
    }
    const modelMultipliers = Object.fromEntries(rates.map(row => [row.model.trim(), row.scope === 'all' ? row.multiplier : { multiplier: row.multiplier, scope: row.scope }]))
    const color = normalizeRgbaHexColor(form.value.color)
    if (!color) {
      toast.warning('请选择有效的分组颜色')
      return
    }

    await savingAction.run(async () => {
      const current = editingGroup.value
      const payload = {
        name,
        description: form.value.description.trim() || null,
        color,
        dailyLimitUsd,
        weeklyLimitUsd,
        modelMultipliers,
        dispatchHours,
        modelAccess,
        fastMode,
        allowImageGeneration,
        allowSubagents,
      }
      if (current)
        await updateAccountGroup({ id: current.id, ...payload })
      else
        await createAccountGroup(payload)
      showFormModal.value = false
      editingGroup.value = null
      form.value = emptyForm()
      await Promise.all([query.execute(), loadReferenceKeys()])
      toast.success(current ? '分组已更新' : '分组已创建')
    }, {
      errorText: editingGroup.value ? '分组更新失败' : '分组创建失败',
    })
  }

  function requestToggle(group: AccountGroup) {
    if (group.enabled) {
      pendingDisableGroup.value = group
      showDisableModal.value = true
      return
    }
    void toggleStatus(group)
  }

  async function confirmDisable() {
    const group = pendingDisableGroup.value
    if (!group)
      return
    await disablingAction.run(async () => {
      await disableAccountGroup({ id: group.id })
      showDisableModal.value = false
      pendingDisableGroup.value = null
      await query.execute()
      toast.success('分组已禁用')
    }, { errorText: '禁用分组失败' })
  }

  async function toggleStatus(group: AccountGroup) {
    await updatingStatusGroups.run(group.id, async () => {
      try {
        const mutation = group.enabled ? disableAccountGroup : enableAccountGroup
        await mutation({ id: group.id })
        await query.execute()
        toast.success(group.enabled ? '分组已禁用' : '分组已启用')
      }
      catch (error: unknown) {
        toast.error(errorMessage(error, '分组状态更新失败'))
      }
    })
  }

  function requestDelete(group: AccountGroup) {
    pendingDeleteGroup.value = group
    showDeleteModal.value = true
  }

  async function confirmDelete() {
    const group = pendingDeleteGroup.value
    if (!group || deleting.value)
      return
    await deletingAction.run(async () => {
      await deleteAccountGroup({ id: group.id })
      const remaining = new Set(selectedIds.value)
      remaining.delete(group.id)
      selectedIds.value = remaining
      showDeleteModal.value = false
      pendingDeleteGroup.value = null
      await query.execute()
      toast.success('分组已删除')
    }, { errorText: '删除分组失败', onError: () => void query.execute() })
  }

  async function confirmBatchDelete() {
    if (batchDeleting.value || selectedIds.value.size === 0)
      return

    let deletedCount = 0
    await batchDeletingAction.run(async () => {
      const failures: unknown[] = []
      for (const groupId of [...selectedIds.value]) {
        try {
          await deleteAccountGroup({ id: groupId })
          deletedCount += 1
          const remaining = new Set(selectedIds.value)
          remaining.delete(groupId)
          selectedIds.value = remaining
        }
        catch (error: unknown) {
          failures.push(error)
        }
      }

      if (failures.length > 0)
        throw failures[0]

      await query.execute()
      showBatchDeleteModal.value = false
      toast.success(`已删除 ${deletedCount} 个分组`)
    }, {
      errorText: false,
      onError: (error) => {
        void query.execute().catch(() => undefined)
        toast.error(
          deletedCount > 0
            ? `已删除 ${deletedCount} 个分组，其余未删除：${errorMessage(error, '操作失败')}`
            : errorMessage(error, '批量删除失败'),
        )
      },
    })
  }

  function handlePageChange(page: number) {
    query.page.value = page
    void query.execute()
  }

  function handlePageSizeChange(pageSize: number) {
    query.pageSize.value = pageSize
    query.page.value = 1
    void query.execute()
  }

  watchDebounced(searchQuery, () => {
    void query.reloadFromStart()
  }, { debounce: 250 })
  watch(statusQuery, () => {
    void query.reloadFromStart()
  })
  watch(showFormModal, (open) => {
    if (!open && !saving.value) {
      editingGroup.value = null
      form.value = emptyForm()
    }
  })

  onMounted(() => {
    void query.execute()
  })
  watch(showDisableModal, (disabling) => {
    if (disabling)
      void loadReferenceKeys()
  })

  return {
    groups,
    loading: query.loading,
    pagination,
    searchQuery,
    statusQuery,
    showFormModal,
    showDeleteModal,
    showBatchDeleteModal,
    showDisableModal,
    selectedIds,
    editingGroup,
    pendingDeleteGroup,
    pendingDisableGroup,
    form,
    saving,
    deleting,
    batchDeleting,
    disabling,
    updatingStatusGroupIds,
    referencedKeyNames,
    openCreate,
    openEdit,
    save,
    requestToggle,
    confirmDisable,
    requestDelete,
    confirmDelete,
    confirmBatchDelete,
    handlePageChange,
    handlePageSizeChange,
  }
}

function emptyForm(): AccountGroupFormValue {
  return {
    modelAccess: { mode: 'all', models: [] },
    dispatchHours: copyDispatchHours(),
    fastMode: 'default',
    allowImageGeneration: true,
    allowSubagents: true,
    modelMultipliers: [],
    dailyLimitUsd: '0',
    weeklyLimitUsd: '0',
    name: '',
    description: '',
    color: DEFAULT_ACCOUNT_GROUP_COLOR,
  }
}
