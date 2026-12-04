import type { OpsErrorMetadata, UsageListRecord } from '@/api'

type UsageAccountRecord = Pick<UsageListRecord, 'accountEmail' | 'accountName' | 'accountId'> & {
  metadata?: Pick<OpsErrorMetadata, 'accountLabel'>
}

export function usageAccountText(record: UsageAccountRecord, emptyText = '—') {
  return record.accountEmail?.trim()
    || record.accountName?.trim()
    || record.metadata?.accountLabel?.trim()
    || record.accountId
    || emptyText
}
