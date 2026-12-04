import assert from 'node:assert/strict'
// eslint-disable-next-line test/no-import-node-test -- Use the existing native Node test runner.
import test from 'node:test'
import { usageAccountText } from '../src/views/usage/utils/account.ts'

test('request account labels prefer the full email snapshot and handle missing identities', () => {
  const account = { accountId: 'acct-1', accountName: 'openai OAuth', accountEmail: ' dev@example.test ' }
  assert.equal(usageAccountText(account), 'dev@example.test')
  assert.equal(usageAccountText({ ...account, accountName: 'Team account' }), 'dev@example.test')
  assert.equal(usageAccountText({ ...account, accountEmail: ' ' }), 'openai OAuth')

  const legacy = { ...account, accountEmail: null, accountName: null }
  assert.equal(usageAccountText({ ...legacy, metadata: { accountLabel: 'Legacy account' } }), 'Legacy account')
  assert.equal(usageAccountText(legacy), 'acct-1')
  assert.equal(usageAccountText({ ...legacy, accountId: null }, '未调用上游'), '未调用上游')
})
