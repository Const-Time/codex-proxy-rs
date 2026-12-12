import type { UsageListRecord } from '@/api'

export type UsageReasoningRecord = Pick<UsageListRecord, 'reasoningEffort' | 'reasoningPreset' | 'subagentKind'>

export function usageReasoningEffort(record: UsageReasoningRecord) {
  if (!record.subagentKind && record.reasoningPreset)
    return record.reasoningPreset
  return record.reasoningEffort || '—'
}
