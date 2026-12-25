/**
 * Runs api/refresh-data.ts against a local mock network: two XRPL WebSocket servers
 * (archive and live), an in-memory blob and a stubbed fetch. Nothing leaves 127.0.0.1.
 *
 * Needs Node 22.18+ (module.registerHooks and native TypeScript).
 */

import { createHash } from 'node:crypto';
import { registerHooks } from 'node:module';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { encodeAccountID } from 'ripple-address-codec';
import { WebSocketServer } from 'ws';

const RIPPLE_EPOCH = 946684800;
const DAY = 86400;
export const MEMO = 'rwdm72S9YVKkZjeADKU2bbUMuY4vPnSfH7';
export const PRIMARY = 'rGBKxoTcavpfEso7ASRELZAMcCMqKa8oFk';
const REWARD_WALLETS = [
  PRIMARY,
  'rKt4peDozpRW9zdYGiTZC54DSNU3Af6pQE',
  'rJNwqDPKSkbqDPNoNxbW6C3KCS84ZaQc96',
  'rKddMw1hqMGwfgJvzjbWQHtBQT8hDcZNCP',
];

export const address = (seed) =>
  encodeAccountID(createHash('sha256').update(seed).digest().subarray(0, 20));

let nowMs = Date.UTC(2026, 11, 25, 1);
const RealDate = Date;
globalThis.Date = class extends RealDate {
  constructor(...args) {
    if (args.length) super(...args);
    else super(nowMs);
  }
  static now() {
    return nowMs;
  }
};
export const advanceClock = (ms) => (nowMs += ms);
const rippleNow = () => Math.floor(nowMs / 1000) - RIPPLE_EPOCH;

let nextHash = 0;
export function payment(from, to, pft, date = rippleNow(), memo = false) {
  return {
    tx_json: {
      TransactionType: 'Payment',
      Account: from,
      Destination: to,
      DeliverMax: String(Math.round(pft * 1e6)),
      date,
      Memos: memo ? [{ Memo: { MemoType: '70662e707472', MemoData: '00' } }] : [],
    },
    hash: (nextHash++).toString(16).padStart(64, '0'),
  };
}

// Full history, newest first. Candidate 1 behaves like a relay; the others do not.
export function buildLedger({ memoTxs = 900, primaryTxs = 600, candidates = 12, candidateTxs = 400 } = {}) {
  const now = rippleNow();
  const users = Array.from({ length: 40 }, (_, i) => address(`user${i}`));
  const relays = Array.from({ length: 5 }, (_, i) => address(`relay${i}`));
  const candidateList = Array.from({ length: candidates }, (_, i) => address(`candidate${i}`));
  const accounts = {};

  accounts[MEMO] = Array.from({ length: memoTxs }, (_, i) => {
    const date = now - DAY - i * 900;
    if (i < relays.length) return payment(MEMO, relays[i], 20000, date);
    if (i < relays.length + candidates) return payment(MEMO, candidateList[i - relays.length], 500, date);
    return payment(users[i % users.length], MEMO, 1, date, true);
  });
  [...REWARD_WALLETS, ...relays].forEach((wallet, k) => {
    const count = k < 3 ? primaryTxs : Math.ceil(primaryTxs / 6);
    accounts[wallet] = Array.from({ length: count }, (_, i) =>
      payment(wallet, users[(i * 7 + k) % users.length], 50, now - DAY - i * 3000, i % 5 !== 0)
    );
  });
  candidateList.forEach((wallet, k) => {
    accounts[wallet] = Array.from({ length: candidateTxs }, (_, i) =>
      payment(wallet, users[i % users.length], 1 + (i % 9), now - i * DAY * 0.1, k === 1 && i % 2 === 0)
    );
  });
  return { accounts, users, relays, candidates: candidateList };
}

// Only what a node that keeps the last `days` days would still have
export function recentOnly(accounts, days) {
  const cutoff = rippleNow() - days * DAY;
  return Object.fromEntries(
    Object.entries(accounts).map(([wallet, txs]) => [wallet, txs.filter((tx) => tx.tx_json.date >= cutoff)])
  );
}

class MockNode {
  constructor() {
    this.reset();
    this.port = 0;
  }

  reset() {
    this.accounts = {};
    this.ledgerIndex = 9_000_000;
    this.ledgerAgeSec = 3;
    this.pageMs = 1;
    this.pageSize = 200;
    // onRequest(query, socket) may return an error code, 'drop' (close the socket) or 'silent'
    this.onRequest = () => undefined;
    this.requests = [];
    this.inFlight = 0;
    this.maxInFlight = 0;
  }

  async start() {
    if (this.server) return;
    this.server = new WebSocketServer({ port: this.port, host: '127.0.0.1' });
    await new Promise((resolve, reject) => this.server.once('listening', resolve).once('error', reject));
    this.port = this.server.address().port;
    this.server.on('connection', (socket) => socket.on('message', (raw) => this.answer(socket, JSON.parse(raw))));
  }

  async stop() {
    if (!this.server) return;
    for (const socket of this.server.clients) socket.terminate();
    await new Promise((resolve) => this.server.close(resolve));
    this.server = undefined;
  }

  answer(socket, query) {
    this.requests.push(query);
    const verdict = this.onRequest(query, socket);
    if (verdict === 'silent') return;
    if (verdict === 'drop') {
      socket.terminate();
      return;
    }
    const isPage = query.command === 'account_tx';
    if (isPage) this.maxInFlight = Math.max(this.maxInFlight, ++this.inFlight);
    const reply = verdict
      ? { id: query.id, status: 'error', type: 'response', error: verdict }
      : { id: query.id, status: 'success', type: 'response', result: this.result(query) };
    setTimeout(() => {
      if (isPage) this.inFlight--;
      socket.send(JSON.stringify(reply));
    }, isPage ? this.pageMs : Math.min(this.pageMs, 70));
  }

  result(query) {
    switch (query.command) {
      case 'account_tx': {
        const txs = this.accounts[query.account] ?? [];
        const start = query.marker?.offset ?? 0;
        const end = start + this.pageSize;
        return {
          account: query.account,
          transactions: txs.slice(start, end),
          ...(end < txs.length ? { marker: { offset: end } } : {}),
        };
      }
      case 'account_info':
        return { account_data: { Balance: '1000000000' } };
      case 'ledger_current':
        return { ledger_current_index: this.ledgerIndex };
      case 'server_info':
        return { info: { validated_ledger: { close_time: rippleNow() - this.ledgerAgeSec } } };
      case 'ping': // xrpl.js heartbeat
        return {};
      default:
        throw new Error(`unexpected command ${query.command}`);
    }
  }
}

export const archive = new MockNode();
export const live = new MockNode();
await archive.start();
await live.start();

// The published network.json; null means the blob cannot be read
export const blob = { published: {}, writes: 0 };
globalThis.__putBlob = (body) => {
  blob.published = JSON.parse(body);
  blob.writes += 1;
  return { url: 'mock://network.json' };
};
globalThis.fetch = async (url) => {
  if (!String(url).includes('network.json')) return new Response('{}', { status: 403 });
  return blob.published === null
    ? new Response('', { status: 500 })
    : new Response(JSON.stringify(blob.published));
};

registerHooks({
  resolve(specifier, context, next) {
    if (specifier === '@vercel/blob') {
      return {
        url: 'data:text/javascript,export const put = async (name, body) => globalThis.__putBlob(body);',
        shortCircuit: true,
      };
    }
    return next(specifier, context);
  },
  load(url, context, next) {
    const loaded = next(url, context);
    if (!url.endsWith('refresh-data.ts')) return loaded;
    const source = String(loaded.source)
      .replace('wss://ws-archive.testnet.postfiat.org', `ws://127.0.0.1:${archive.port}`)
      .replace('wss://ws.testnet.postfiat.org', `ws://127.0.0.1:${live.port}`);
    if (source.includes('wss://')) throw new Error('refresh-data.ts still points at a real endpoint');
    return { ...loaded, source };
  },
});

for (const name of ['PFT_RPC_WS_URL', 'PFT_NETWORK_DATA_URL', 'PFT_ACCEPT_SHORT_HISTORY', 'CRON_SECRET']) {
  delete process.env[name];
}

export async function loadHandler(
  file = fileURLToPath(new URL('../api/refresh-data.ts', import.meta.url))
) {
  const { default: handler } = await import(pathToFileURL(file).href);
  return async function refresh() {
    const outcome = { status: 0, body: undefined };
    const response = {
      status(code) {
        outcome.status = code;
        return this;
      },
      json(body) {
        outcome.body = body;
        return this;
      },
    };
    await handler({ headers: {} }, response);
    return outcome;
  };
}
