<script setup lang="ts">
import DashboardContent from './components/DashboardContent.vue'
import { useDashboard } from './composables/useDashboard'

const {
  loading,
  refreshing,
  activeTrendKind,
  metrics,
  trendPoints,
  trendSummary,
  trendLoading,
  trendError,
  summaryError,
  healthTimeline,
  accountUsage,
  wireProfiles,
  releaseRefreshingProvider,
  releaseRefreshError,
  refreshWireRelease,
  usageRecords,
  poolSummary,
  capacityInfo,
  rotationStrategy,
  lastRefreshedAt,
  refresh,
  loadTrend,
} = useDashboard()
</script>

<template>
  <DashboardContent
    v-model:trend-kind="activeTrendKind"
    :loading="loading"
    :refreshing="refreshing"
    :last-refreshed-at="lastRefreshedAt"
    :metrics="metrics"
    :trend-points="trendPoints"
    :trend-summary="trendSummary"
    :trend-loading="trendLoading"
    :trend-error="trendError"
    :summary-error="summaryError"
    :health-timeline="healthTimeline"
    :account-usage="accountUsage"
    :wire-profiles="wireProfiles"
    show-release-refresh
    :release-refreshing-provider="releaseRefreshingProvider"
    :release-refresh-error="releaseRefreshError"
    :usage-records="usageRecords"
    :pool-summary="poolSummary"
    :capacity-info="capacityInfo"
    :rotation-strategy="rotationStrategy"
    @refresh="refresh"
    @refresh-wire-release="refreshWireRelease"
    @trend-change="loadTrend"
  />
</template>
