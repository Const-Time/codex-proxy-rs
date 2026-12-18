<script setup lang="ts">
import type { AccountExportFormat } from './utils/codexAuthExport'
import { ChevronDown, Grid2X2 } from '@lucide/vue'
import { defineAsyncComponent, ref, shallowRef, watch } from 'vue'

import AccountGroupMarks from '@/components/AccountGroupMarks.vue'
import BaseButton from '@/components/base/BaseButton.vue'
import BaseCard from '@/components/base/BaseCard.vue'
import BaseCheckbox from '@/components/base/BaseCheckbox.vue'
import BaseConfirmModal from '@/components/base/BaseConfirmModal.vue'
import BasePageHeader from '@/components/base/BasePageHeader.vue'
import BaseTablePagination from '@/components/base/BaseTable/BaseTablePagination.vue'
import BaseTable from '@/components/base/BaseTable/index.vue'
import LastUsedAtCell from '@/components/LastUsedAtCell.vue'
import ProviderIconGroup from '@/components/ProviderIconGroup.vue'
import { useAccountGroupCatalog } from '@/composables/useAccountGroupCatalog'
import AccountFilters from './components/AccountFilters.vue'
import AccountIdentityCell from './components/AccountIdentityCell.vue'
import AccountOverviewCards from './components/AccountOverviewCards.vue'
import AccountPlanBadge from './components/AccountPlanBadge.vue'
import AccountProxyCell from './components/AccountProxyCell.vue'
import AccountQuotaSummaryCell from './components/AccountQuotaSummaryCell/index.vue'
import AccountStatusBadge from './components/AccountStatusBadge/index.vue'
import AccountTableActions from './components/AccountTableActions.vue'
import AccountToolbarActions from './components/AccountToolbarActions.vue'
import { useAccountBatchEditor } from './composables/useAccountBatchEditor'
import { useAccountConnectionTest } from './composables/useAccountConnectionTest'
import { useAccountEditor } from './composables/useAccountEditor'
import { useAccountMutations } from './composables/useAccountMutations'
import { useAccountsQuery } from './composables/useAccountsQuery'
import { useAccountsTable } from './composables/useAccountsTable'
import { accountColumns, derivedAccountStatus } from './constants'

const AccountBatchEditModal = defineAsyncComponent(() => import('./components/AccountBatchEditModal.vue'))
const AccountDetails = defineAsyncComponent(() => import('./components/AccountDetails.vue'))
const AccountConnectionTestModal = defineAsyncComponent(() => import('./components/AccountConnectionTestModal.vue'))
const AccountCreateModal = defineAsyncComponent(() => import('./components/AccountCreateModal/index.vue'))
const AccountEditModal = defineAsyncComponent(() => import('./components/AccountEditModal.vue'))
const AccountExportModal = defineAsyncComponent(() => import('./components/AccountExportModal.vue'))

const selectedIds = ref<Set<string>>(new Set())
const showExportModal = ref(false)
const connectionTestModalLoaded = shallowRef(false)
const exportModalLoaded = shallowRef(false)
const createModalLoaded = shallowRef(false)
const editModalLoaded = shallowRef(false)
const batchEditModalLoaded = shallowRef(false)
const {
  loading,
  hasLoaded,
  loadError,
  accounts,
  usageState,
  usageFailed,
  retryUsage,
  loadAccounts,
  refreshAccountsSilently,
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
} = useAccountsQuery()

const {
  groups,
  loading: groupsLoading,
  loadGroups,
} = useAccountGroupCatalog()

const {
  showCreateModal,
  showDeleteModal,
  showSingleDeleteModal,
  pendingDeleteAccount,
  recoveringAccountIds,
  refreshingAccountIds,
  refreshingQuotaAccountIds,
  deletingAccount,
  creatingAccount,
  authorizingOAuth,
  batchDeleting,
  exportingAccounts,
  reauthorizingAccount,
  createForm,
  handleCreate,
  handleAuthorizeOAuth,
  openCreateAccount,
  openReauthorizeAccount,
  requestDeleteAccount,
  handleDelete,
  handleBatchDelete,
  handleExportAccounts,
  handleRecover,
  handleRefresh,
  handleRefreshQuota,
} = useAccountMutations({
  accounts,
  selectedIds,
  reload: () => Promise.all([loadAccounts(), loadGroups()]),
  replaceAccount,
})

async function exportSelected(format: AccountExportFormat) {
  if (await handleExportAccounts(format))
    showExportModal.value = false
}

const {
  showConnectionTestModal,
  testingAccount,
  connectionTestStatus,
  connectionTestModel,
  connectionTestLogs,
  connectionTestError,
  connectionTestStartedAt,
  connectionTestFinishedAt,
  connectionTestDurationMs,
  testingConnectionId,
  loadingConnectionTestModels,
  refreshingConnectionTestModels,
  connectionTestSelectedModel,
  connectionTestModelOptions,
  connectionTestStatusView,
  openConnectionTest,
  handleRefreshConnectionTestModels,
  handleTestConnection,
} = useAccountConnectionTest({ reload: refreshAccountsSilently })

const {
  expandedAccountIds,
  allSelected,
  indeterminate,
  selectedRowKeys,
  expandedRowKeys,
  toggleSelection,
  toggleExpanded,
  toggleAll,
} = useAccountsTable(accounts, selectedIds)

const {
  showBatchEditModal,
  schedulingEnabled: batchSchedulingEnabled,
  concurrencyLimit: batchConcurrencyLimit,
  weight: batchWeight,
  modelAccess: batchModelAccess,
  updateScheduling: batchUpdateScheduling,
  catalogAccountId: batchCatalogAccountId,
  catalogProvider: batchCatalogProvider,
  proxyMode: batchProxyMode,
  proxyId: batchProxyId,
  selectedGroupIds: batchGroupIds,
  saving: savingBatchEdit,
  open: openBatchEdit,
  save: saveBatchEdit,
} = useAccountBatchEditor({
  accounts,
  selectedIds,
  reloadAccounts: loadAccounts,
  reloadGroups: loadGroups,
})

const {
  apiKey: editingApiKey,
  configurationLoading,
  configurationReady,
  showEditModal,
  editingAccount,
  schedulingEnabled,
  concurrencyLimit: editingConcurrencyLimit,
  weight: editingWeight,
  dispatchHours: editingDispatchHours,
  modelAccess: editingModelAccess,
  proxyMode: editingProxyMode,
  proxyId: editingProxyId,
  selectedGroupIds: editingGroupIds,
  saving: savingAccountEdit,
  open: openAccountEdit,
  save: saveAccountEdit,
} = useAccountEditor({
  accounts,
  reloadAccounts: loadAccounts,
  reloadGroups: loadGroups,
})

watch(showConnectionTestModal, (open) => {
  if (open)
    connectionTestModalLoaded.value = true
})
watch(showExportModal, (open) => {
  if (open)
    exportModalLoaded.value = true
})
watch(showCreateModal, (open) => {
  if (open)
    createModalLoaded.value = true
})
watch(showEditModal, (open) => {
  if (open)
    editModalLoaded.value = true
})
watch(showBatchEditModal, (open) => {
  if (open)
    batchEditModalLoaded.value = true
})
</script>

<template>
  <div class="flex min-h-0 w-full flex-col xl:h-full xl:overflow-hidden">
    <BasePageHeader
      class="h-17"
      title="账号管理"
      description="维护账号池，查看可用性、配额与使用状态"
    />

    <AccountOverviewCards :summary="accountSummary" :pending="!hasLoaded" />

    <BaseCard
      class="cp-mobile-table-host mt-4 flex flex-col xl:h-[calc(100dvh-250px)] xl:min-h-125"
    >
      <template #body>
        <div class="flex min-h-0 flex-col xl:h-full">
          <div v-if="loadError" role="alert" class="mb-3 flex shrink-0 flex-wrap items-center justify-between gap-2 rounded-cp bg-cp-error-container px-4 py-3 text-cp-sm text-cp-error">
            <span>账号加载失败：{{ loadError }}。{{ hasLoaded ? '当前保留上次加载的数据。' : '无法读取账号数据，不代表账号已被删除。' }}</span>
            <BaseButton size="sm" :loading="loading" @click="loadAccounts()">
              重新加载
            </BaseButton>
          </div>
          <div v-else-if="usageFailed" role="alert" class="mb-3 flex shrink-0 flex-wrap items-center justify-between gap-2 rounded-cp bg-cp-fill-quaternary px-4 py-2 text-cp-sm text-cp-text-secondary">
            部分账号用量未能加载，仍可管理账号。
            <BaseButton size="sm" :disabled="loading" @click="retryUsage">
              重试用量
            </BaseButton>
          </div>
          <BaseTable
            table-id="accounts"
            class="flex-none [--cp-table-row-height:72px] sm:h-100! sm:min-h-100 xl:h-auto! xl:min-h-0 xl:flex-1"
            mobile-actions-first
            :columns="accountColumns"
            :rows="accounts"
            :loading="loading"
            :selected-row-keys="selectedRowKeys"
            :expanded-row-keys="expandedRowKeys"
            :sort="sort"
            :empty-text="loadError ? '账号数据读取失败，请重试' : '暂无账号数据'"
            @sort-change="handleSortChange"
          >
            <template #toolbar-actions>
              <AccountToolbarActions
                :selected-count="selectedIds.size"
                :batch-deleting="batchDeleting"
                :exporting-accounts="exportingAccounts"
                @delete-selected="showDeleteModal = true"
                @export-selected="showExportModal = true"
                @create="openCreateAccount"
                @edit-selected="openBatchEdit"
              />
            </template>
            <template #toolbar>
              <AccountFilters
                v-model:search="searchQuery"
                v-model:status="statusQuery"
                v-model:provider="providerQuery"
                v-model:group="groupQuery"
                :groups="groups"
                :groups-loading="groupsLoading"
              />
            </template>
            <template #expander="{ row }">
              <button
                type="button"
                class="inline-flex size-6 cursor-pointer items-center justify-center rounded-md border-0 bg-transparent text-cp-text-secondary transition hover:bg-cp-bg-text-hover hover:text-cp-text"
                :title="expandedAccountIds.has(row.id) ? '收起统计' : '展开统计'"
                :aria-expanded="expandedAccountIds.has(row.id)"
                @click.stop="toggleExpanded(row.id)"
              >
                <ChevronDown
                  class="size-3.5 transition-transform"
                  :class="expandedAccountIds.has(row.id) ? '' : '-rotate-90'"
                />
              </button>
            </template>

            <template #header-selection>
              <BaseCheckbox
                :model-value="allSelected"
                :indeterminate="indeterminate"
                label="选择当前页账号"
                @update:model-value="toggleAll"
              />
            </template>

            <template #selection="{ row }">
              <BaseCheckbox
                :model-value="selectedIds.has(row.id)"
                label="选择账号"
                @update:model-value="toggleSelection(row.id)"
              />
            </template>

            <template #identity="{ row }">
              <AccountIdentityCell :account="row" title-mode="email" />
            </template>

            <template #provider="{ row }">
              <ProviderIconGroup
                :provider="row.provider"
                :authentication-kind="row.authenticationKind"
              />
            </template>

            <template #outboundProxy="{ row }">
              <AccountProxyCell :proxy="row.outboundProxySummary ?? null" :endpoint="row.outboundProxyEndpoint" />
            </template>

            <template #status="{ row }">
              <AccountStatusBadge
                :status="derivedAccountStatus(row)"
                :error-reason="row.errorReason"
                :error-message="row.errorMessage"
                :rate-limited-until="row.quota.rateLimitedUntil"
                :model-rate-limits="row.quota.modelRateLimits"
                :next-refresh-at="row.nextRefreshAt"
              />
            </template>

            <template #planType="{ row }">
              <AccountPlanBadge :authentication-kind="row.authenticationKind" :plan-type="row.planType" :plan-type-display="row.planTypeDisplay" />
            </template>

            <template #usage="{ row }">
              <AccountQuotaSummaryCell :account="row" :usage-state="usageState(row)" />
            </template>

            <template #groups="{ row }">
              <div class="flex w-full justify-center">
                <AccountGroupMarks :groups="row.groups" />
              </div>
            </template>

            <template #capacity="{ row }">
              <span
                class="inline-flex items-center gap-1 whitespace-nowrap text-xs leading-none"
                :class="(row.usedSlots ?? 0) > 0 ? 'text-cp-success' : 'text-cp-text'"
                title="当前占用 / 并发总容量"
              >
                <Grid2X2 class="size-3 shrink-0" aria-hidden="true" />
                <span class="font-mono font-semibold tabular-nums">{{ row.usedSlots ?? '未知' }} / {{ row.totalSlots }}</span>
              </span>
            </template>

            <template #lastUsedAt="{ row }">
              <LastUsedAtCell v-if="usageState(row) === 'ready'" :value="row.usage.lastUsedAt" />
              <span v-else class="text-cp-xs text-cp-text-tertiary">
                {{ usageState(row) === 'loading' ? '加载中…' : '暂不可用' }}
              </span>
            </template>

            <template #actions="{ row }">
              <AccountTableActions
                :account="row"
                :deleting="deletingAccount"
                :recovering="recoveringAccountIds.has(row.id)"
                :refreshing="refreshingAccountIds.has(row.id)"
                :testing="testingConnectionId === row.id"
                @edit="openAccountEdit"
                @delete="requestDeleteAccount"
                @recover="handleRecover"
                @refresh="handleRefresh"
                @reauthorize="openReauthorizeAccount"
                @test="openConnectionTest"
              />
            </template>

            <template #expanded="{ row }">
              <AccountDetails
                :account="row"
                :usage-state="usageState(row)"
                :refreshing="refreshingQuotaAccountIds.has(row.id)"
                @account-updated="replaceAccount"
                @refresh-quota="handleRefreshQuota"
              />
            </template>
          </BaseTable>
          <BaseTablePagination
            :pagination="accountPagination"
            :loading="loading"
            @page-change="handlePageChange"
            @page-size-change="handlePageSizeChange"
          />
        </div>
      </template>
    </BaseCard>

    <AccountConnectionTestModal
      v-if="connectionTestModalLoaded"
      v-model="showConnectionTestModal"
      v-model:selected-model="connectionTestSelectedModel"
      :account="testingAccount"
      :duration-ms="connectionTestDurationMs"
      :error="connectionTestError"
      :finished-at="connectionTestFinishedAt"
      :loading-models="loadingConnectionTestModels"
      :refreshing-models="refreshingConnectionTestModels"
      :logs="connectionTestLogs"
      :model="connectionTestModel"
      :model-options="connectionTestModelOptions"
      :started-at="connectionTestStartedAt"
      :status="connectionTestStatus"
      :status-view="connectionTestStatusView"
      @refresh-models="handleRefreshConnectionTestModels()"
      @test="handleTestConnection()"
    />

    <AccountExportModal
      v-if="exportModalLoaded"
      v-model="showExportModal"
      :selected-count="selectedIds.size"
      :loading="exportingAccounts"
      @export="exportSelected"
    />

    <AccountCreateModal
      v-if="createModalLoaded"
      v-model="showCreateModal"
      v-model:form="createForm"
      :account="reauthorizingAccount"
      :groups="groups"
      :groups-loading="groupsLoading"
      :oauth-loading="authorizingOAuth"
      :reauthorizing="Boolean(reauthorizingAccount)"
      :saving="creatingAccount"
      @create="handleCreate"
      @generate-oauth="handleAuthorizeOAuth"
    />

    <AccountEditModal
      v-if="editModalLoaded"
      v-model="showEditModal"
      v-model:api-key="editingApiKey"
      v-model:enabled="schedulingEnabled"
      v-model:concurrency-limit="editingConcurrencyLimit"
      v-model:weight="editingWeight"
      v-model:dispatch-hours="editingDispatchHours"
      v-model:model-access="editingModelAccess"
      v-model:proxy-mode="editingProxyMode"
      v-model:proxy-id="editingProxyId"
      v-model:selected-group-ids="editingGroupIds"
      :configuration-loading="configurationLoading"
      :configuration-ready="configurationReady"
      :account="editingAccount"
      :groups="groups"
      :groups-loading="groupsLoading"
      :saving="savingAccountEdit"
      @save="saveAccountEdit"
    />

    <AccountBatchEditModal
      v-if="batchEditModalLoaded"
      v-model="showBatchEditModal"
      v-model:enabled="batchSchedulingEnabled"
      v-model:concurrency-limit="batchConcurrencyLimit"
      v-model:weight="batchWeight"
      v-model:model-access="batchModelAccess"
      v-model:update-scheduling="batchUpdateScheduling"
      v-model:proxy-mode="batchProxyMode"
      v-model:proxy-id="batchProxyId"
      v-model:selected-group-ids="batchGroupIds"
      :catalog-account-id="batchCatalogAccountId"
      :catalog-provider="batchCatalogProvider"
      :selected-count="selectedIds.size"
      :groups="groups"
      :groups-loading="groupsLoading"
      :saving="savingBatchEdit"
      @save="saveBatchEdit"
    />

    <BaseConfirmModal
      v-model="showDeleteModal"
      title="确认删除"
      description="删除后该账号将不再参与调度，此操作不可撤销"
      destructive
      confirm-text="确认删除"
      :loading="batchDeleting"
      @confirm="handleBatchDelete"
    >
      <p class="m-0">
        确定要删除选中的 {{ selectedIds.size }} 个账号吗？此操作不可撤销
      </p>
    </BaseConfirmModal>

    <BaseConfirmModal
      v-model="showSingleDeleteModal"
      title="删除账号"
      description="删除后该账号将不再参与调度，此操作不可撤销"
      destructive
      confirm-text="确认删除"
      :loading="deletingAccount"
      @confirm="handleDelete"
    >
      <p class="m-0">
        确定要删除
        {{
          pendingDeleteAccount?.email
            || pendingDeleteAccount?.accountId
            || pendingDeleteAccount?.id
            || '该账号'
        }}
        吗？
      </p>
    </BaseConfirmModal>
  </div>
</template>
