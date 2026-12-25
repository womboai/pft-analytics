/**
 * Tests for api/refresh-data.ts against a local mock network.
 *
 * Usage:
 *   npm run test:refresh
 */

import assert from 'node:assert/strict';
import { after, beforeEach, test } from 'node:test';
import {
  MEMO,
  PRIMARY,
  advanceClock,
  archive,
  blob,
  buildLedger,
  live,
  loadHandler,
  payment,
  recentOnly,
} from './refresh-mock.mjs';

const HOUR = 60 * 60 * 1000;
const DAY_SEC = 24 * 60 * 60;
const refresh = await loadHandler();
for (const method of ['error', 'warn']) console[method] = () => {};

let ledger;

beforeEach(async () => {
  archive.reset();
  live.reset();
  await archive.start();
  await live.start();
  ledger = buildLedger();
  archive.accounts = ledger.accounts;
  live.accounts = recentOnly(ledger.accounts, 0);
  blob.published = {};
  blob.writes = 0;
});

after(async () => {
  await archive.stop();
  await live.stop();
});

async function publishGoodData() {
  const { body } = await refresh();
  assert.equal(body.success, true);
  assert.equal(blob.writes, 1);
  return structuredClone(blob.published);
}

function assertHeld(outcome, good) {
  assert.equal(outcome.status, 503);
  assert.equal(outcome.body.reason, 'history_truncated');
  assert.equal(outcome.body.last_good_at, good.metadata.generated_at);
  assert.equal(blob.writes, 1);
  assert.deepEqual(blob.published, good);
}

test('first run publishes, even with no history at all', async () => {
  archive.accounts = {};
  const { body } = await refresh();
  assert.equal(body.success, true);
  assert.equal(blob.published.metadata.memo_txs_fetched, 0);
});

test('archive refused and live node empty: keeps the last good data, then recovers', async () => {
  const good = await publishGoodData();
  await archive.stop();
  assertHeld(await refresh(), good);

  await archive.start();
  archive.accounts[PRIMARY].unshift(payment(PRIMARY, ledger.users[0], 7, undefined, true));
  const { body } = await refresh();
  assert.equal(body.success, true);
  assert.equal(blob.published.metadata.reward_txs_fetched, good.metadata.reward_txs_fetched + 1);
});

test('archive refused and live node has partial history: keeps the last good data', async () => {
  const good = await publishGoodData();
  await archive.stop();
  for (const days of [2, 5, 9]) {
    live.accounts = recentOnly(ledger.accounts, days);
    assertHeld(await refresh(), good);
  }
});

test('one reward wallet with missing history is enough to hold', async () => {
  const good = await publishGoodData();
  archive.accounts = { ...ledger.accounts, [PRIMARY]: ledger.accounts[PRIMARY].slice(0, 500) };
  const outcome = await refresh();
  assertHeld(outcome, good);
  assert.match(outcome.body.losses.join(), new RegExp(PRIMARY));
});

test('a complete live node still publishes when the archive is refused', async () => {
  await publishGoodData();
  await archive.stop();
  live.accounts = ledger.accounts;
  const { body } = await refresh();
  assert.equal(body.success, true);
});

test('data published before per-wallet counts existed is still protected', async () => {
  const good = await publishGoodData();
  delete good.metadata.tx_counts_by_wallet;
  blob.published = structuredClone(good);
  await archive.stop();
  assertHeld(await refresh(), good);
});

test('small losses do not add up across runs', async () => {
  await publishGoodData();
  const drop = (count) => {
    archive.accounts = { ...ledger.accounts, [MEMO]: ledger.accounts[MEMO].slice(0, -count) };
  };
  drop(4);
  assert.equal((await refresh()).body.success, true);
  drop(8);
  assert.equal((await refresh()).body.reason, 'history_truncated');
});

test('a relay leaving the memo window is not a loss', async () => {
  await publishGoodData();
  archive.accounts = {
    ...ledger.accounts,
    [MEMO]: ledger.accounts[MEMO].map((tx) =>
      tx.tx_json.Destination === ledger.relays[0] ? payment(ledger.users[0], MEMO, 1, tx.tx_json.date) : tx
    ),
  };
  const { body } = await refresh();
  assert.equal(body.success, true);
  assert.ok(!blob.published.metadata.reward_addresses.includes(ledger.relays[0]));
});

test('testnet reset with a ledger rollback publishes at once', async () => {
  await publishGoodData();
  archive.accounts = recentOnly(ledger.accounts, 0);
  archive.ledgerIndex = 5_000;
  const { body } = await refresh();
  assert.equal(body.success, true);
  assert.equal(blob.published.metadata.tx_counts_by_wallet[PRIMARY], 0);
});

test('a node that is merely far behind is not a reset', async () => {
  const good = await publishGoodData();
  archive.accounts = recentOnly(ledger.accounts, 5);
  archive.ledgerIndex = 8_000_000;
  archive.ledgerAgeSec = 46 * DAY_SEC;
  assertHeld(await refresh(), good);
});

test('reset without a rollback: accepted from the archive after a day, never from the fallback', async () => {
  const good = await publishGoodData();
  const reset = recentOnly(ledger.accounts, 0);
  archive.accounts = reset;
  advanceClock(23 * HOUR);
  assertHeld(await refresh(), good);

  advanceClock(2 * HOUR);
  await archive.stop();
  live.accounts = reset;
  assertHeld(await refresh(), good);

  await archive.start();
  assert.equal((await refresh()).body.success, true);
});

test('unreadable published data aborts without writing', async () => {
  blob.published = null;
  const { body } = await refresh();
  assert.equal(body.reason, 'historical_fetch_failed');
  assert.equal(blob.writes, 0);
});

test('a failed balance lookup is an error, not a zero balance', async () => {
  const good = await publishGoodData();
  archive.onRequest = (query) => (query.command === 'account_info' ? 'internal' : undefined);
  assert.equal((await refresh()).status, 500);
  assert.deepEqual(blob.published, good);

  archive.onRequest = (query) => (query.command === 'account_info' ? 'actNotFound' : undefined);
  assert.equal((await refresh()).body.success, true);
});

test('archive dropping mid-scan and staying down leaves the published data alone', async () => {
  const good = await publishGoodData();
  let pages = 0;
  archive.onRequest = (query) => (query.command === 'account_tx' && ++pages > 8 ? 'drop' : undefined);
  assert.equal((await refresh()).status, 500);
  assert.deepEqual(blob.published, good);
});

// Volatile fields differ between any two runs
function stable(published) {
  const copy = structuredClone(published);
  delete copy.network_health;
  return copy;
}

test('wallets are paged at most 8 at a time and the output does not depend on order', async () => {
  const good = await publishGoodData();
  assert.equal(archive.maxInFlight, 8);
  assert.deepEqual(good.metadata.relay_wallets_discovered_behavior, [ledger.candidates[1]]);

  let calls = 0;
  archive.onRequest = () => {
    archive.pageMs = 1 + ((calls++ * 7) % 23);
  };
  blob.published = {};
  await refresh();
  assert.deepEqual(stable(blob.published), stable(good));
});

test('candidate paging stops at the lookback cutoff, reward paging does not', async () => {
  // Candidate history: 10 txs a day, so the 30-day cutoff is on the second page of 200
  ledger = buildLedger({ candidateTxs: 1600 });
  archive.accounts = ledger.accounts;
  await publishGoodData();
  const pages = (wallet) =>
    archive.requests.filter((q) => q.command === 'account_tx' && q.account === wallet).length;
  assert.equal(pages(ledger.candidates[0]), 2);
  assert.equal(pages(ledger.candidates[1]), 2 + 8); // a match is then read in full as a reward wallet
  assert.equal(pages(PRIMARY), 3);
  assert.equal(blob.published.metadata.relay_behavior_matches[0].ptr_tx_count, 151);
});

test('a dropped socket and rate limiting are retried without losing data', async () => {
  const good = await publishGoodData();
  for (const verdict of ['drop', 'slowDown']) {
    let pages = 0;
    archive.onRequest = (query) => (query.command === 'account_tx' && ++pages === 9 ? verdict : undefined);
    blob.published = {};
    assert.equal((await refresh()).body.success, true);
    assert.deepEqual(stable(blob.published), stable(good));
  }
});

test('one wallet failing fails the refresh and leaves the published data alone', async () => {
  const good = await publishGoodData();
  archive.onRequest = (query) => (query.account === ledger.candidates[5] ? 'internal' : undefined);
  const outcome = await refresh();
  assert.equal(outcome.status, 500);
  assert.match(outcome.body.error, new RegExp(ledger.candidates[5]));
  assert.deepEqual(blob.published, good);
});
