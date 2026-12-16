<script setup lang="ts">
import type { AccountRow } from '../../constants'
import { RefreshCw, UserRound } from '@lucide/vue'

import { computed, defineAsyncComponent, shallowRef } from 'vue'
import BaseEmpty from '@/components/base/BaseEmpty.vue'
import BaseIconButton from '@/components/base/BaseIconButton.vue'
import { groupedAccountQuotaWindows, orderedPanelQuotaWindows } from '../../constants'
import { accountQuotaSubtitle } from '../../utils/quotaPresentation'
import AccountPlanBadge from '../AccountPlanBadge.vue'
import AccountQuotaCredits from './Credits.vue'
import AccountQuotaPanelEntry from './Entry.vue'
import AccountResetCredits from './ResetCredits.vue'
import UsageCap from './UsageCap.vue'

const props = defineProps<{
  account: AccountRow
  refreshing: boolean
}>()

const emit = defineEmits<{
  refreshQuota: [accountId: string]
  accountUpdated: [account: AccountRow]
}>()

const AccountProfileModal = defineAsyncComponent(() => import('../AccountProfileModal/index.vue'))

const quotaEntries = computed(() => groupedAccountQuotaWindows(
  orderedPanelQuotaWindows(props.account.quota.windows),
))
const quotaSubtitle = computed(() => accountQuotaSubtitle(props.account.provider))
const showHeaderPlanBadge = computed(() =>
  props.account.authenticationKind === 'oauth'
  && (props.account.provider === 'openai' || (props.account.provider === 'antigravity' && Boolean(props.account.planType))),
)
const supportsQuotaPolicy = computed(() => props.account.authenticationKind === 'oauth'
  && (props.account.provider === 'openai' || props.account.provider === 'antigravity'))
const profileOpen = shallowRef(false)
const profileLoaded = shallowRef(false)

function openProfile() {
  profileLoaded.value = true
  profileOpen.value = true
}
</script>

<template>
  <section class="flex min-h-0 flex-col rounded-lg bg-cp-bg-container p-4 shadow-cp-tertiary">
    <div class="mb-3 flex shrink-0 items-start justify-between gap-3">
      <div class="min-w-0">
        <h3 class="m-0 text-cp-lg font-heavy text-cp-text">
          账号额度
        </h3>
        <p
          v-if="account.authenticationKind !== 'api_key'"
          class="m-0 mt-1 flex min-w-0 items-center gap-1.5 text-cp-xs font-emphasis text-cp-text-secondary"
        >
          <span>{{ quotaSubtitle }}</span>
          <template v-if="showHeaderPlanBadge">
            <span>·</span>
            <AccountPlanBadge :plan-type="account.planType" :plan-type-display="account.planTypeDisplay" size="sm" />
          </template>
          <span>·</span>
          <span>最近刷新: {{ account.quota.refreshedAtDisplay }}</span>
        </p>
      </div>
      <div v-if="account.authenticationKind !== 'api_key'" class="flex shrink-0 items-center gap-0.5">
        <BaseIconButton
          v-if="account.provider === 'openai' && account.authenticationKind === 'oauth'"
          label="查看个人资料"
          size="sm"
          variant="ghost"
          :pressed="profileOpen"
          @click="openProfile"
        >
          <UserRound class="size-3.5" />
        </BaseIconButton>
        <AccountResetCredits
          v-if="account.provider === 'openai' && account.authenticationKind === 'oauth'"
          :account="account"
          @account-updated="emit('accountUpdated', $event)"
        />
        <BaseIconButton
          variant="ghost"
          size="sm"
          label="刷新额度"
          :loading="refreshing"
          :disabled="refreshing"
          @click="emit('refreshQuota', account.id)"
        >
          <template #loading>
            <RefreshCw class="size-3.5 animate-spin motion-reduce:animate-none" />
          </template>
          <RefreshCw class="size-3.5" />
        </BaseIconButton>
      </div>
    </div>

    <slot />
    <div v-if="account.authenticationKind === 'api_key'" class="grid flex-1 place-items-center">
      <BaseEmpty title="暂不支持查询上游额度" surface="none" />
    </div>
    <div v-else class="grid min-h-0 gap-3">
      <AccountQuotaPanelEntry
        v-for="entry in quotaEntries"
        :key="entry.key"
        :label="entry.label"
        :windows="entry.windows"
      />
      <p v-if="quotaEntries.length === 0" class="m-0 text-cp-sm font-emphasis text-cp-text-secondary">
        额度待观测
      </p>
    </div>
    <AccountQuotaCredits v-if="supportsQuotaPolicy && account.provider === 'antigravity'" class="mt-3" :account="account" @account-updated="emit('accountUpdated', $event)" />
    <UsageCap v-if="supportsQuotaPolicy" :account="account" @account-updated="emit('accountUpdated', $event)" />
  </section>

  <AccountProfileModal
    v-if="profileLoaded && account.provider === 'openai' && account.authenticationKind === 'oauth'"
    v-model="profileOpen"
    :account="account"
  />
</template>
