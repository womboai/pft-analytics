/**
 * Tests that dev activity summaries are written by OpenAI once and then reused.
 * XRPL, GitHub, OpenAI and the blob are all local stubs; nothing leaves 127.0.0.1.
 *
 * Usage (Node 22.18+):
 *   npm run test:summaries
 */

import assert from 'node:assert/strict';
import { registerHooks } from 'node:module';
import { after, beforeEach, test } from 'node:test';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { WebSocketServer } from 'ws';

const REPO = 'postfiatorg/demo';
const HOUR = 60 * 60 * 1000;
const T0 = Date.now();

// XRPL node with no transactions
const node = new WebSocketServer({ port: 0, host: '127.0.0.1' });
await new Promise((resolve) => node.once('listening', resolve));
node.on('connection', (socket) =>
  socket.on('message', (raw) => {
    const { id, command } = JSON.parse(raw);
    const result = {
      account_tx: { transactions: [] },
      account_info: { account_data: { Balance: '0' } },
      ledger_current: { ledger_current_index: 1 },
      server_info: { info: {} },
    }[command];
    socket.send(JSON.stringify({ id, status: 'success', type: 'response', result }));
  })
);

let published;
let github; // { commits, pulls }, or null when rate limited
let openai; // { fail, omit }: every call fails / titles missing from the answer
let calls; // one entry per OpenAI request: the event titles it asked about

function answerOpenAI({ model, max_tokens, messages }) {
  const titles = messages[1].content.match(/^\d+\. .*$/gm).map((line) => line.replace(/^.*?: /, ''));
  calls.push({ model, titles });
  if (openai.fail === true || openai.fail === model) return new Response('no', { status: 500 });
  const rows = titles.map((title, i) => ({ index: i + 1, summary: `LLM: ${title}` }));
  const content = JSON.stringify(rows.filter((_, i) => !openai.omit?.includes(titles[i])));
  // Cut the answer at max_tokens, at about four characters per token
  return Response.json({ choices: [{ message: { content: content.slice(0, max_tokens * 4) } }] });
}

globalThis.fetch = async (url, init) => {
  const { hostname, pathname } = new URL(String(url));
  if (pathname.endsWith('/network.json')) return Response.json(published);
  if (hostname === 'api.openai.com') return answerOpenAI(JSON.parse(init.body));
  if (hostname === 'api.github.com' && github) {
    if (pathname === '/orgs/postfiatorg/repos') return Response.json([{ full_name: REPO }]);
    if (pathname === `/repos/${REPO}/commits`) return Response.json(github.commits);
    if (pathname === `/repos/${REPO}/pulls`) return Response.json(github.pulls);
    return Response.json({ items: [] });
  }
  return new Response('{}', { status: 403 });
};
globalThis.__putBlob = (body) => {
  published = JSON.parse(body);
  return { url: 'mock://network.json' };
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
});

for (const name of ['PFT_GPT_MODEL', 'PFT_OPENAI_MODEL', 'OPENAI_MODEL', 'PFT_NETWORK_DATA_URL', 'CRON_SECRET']) {
  delete process.env[name];
}
process.env.PFT_RPC_WS_URL = `ws://127.0.0.1:${node.address().port}`;
process.env.OPENAI_API_KEY = 'sk-test';

const file = process.env.REFRESH_DATA_FILE || fileURLToPath(new URL('../api/refresh-data.ts', import.meta.url));
const { default: handler } = await import(pathToFileURL(file).href);
console.warn = () => {};

async function refresh() {
  calls = [];
  let body;
  const response = {
    status() {
      return this;
    },
    json(value) {
      body = value;
      return this;
    },
  };
  await handler({ headers: {} }, response);
  assert.equal(body.success, true, body.error);
  return published.dev_activity.events;
}

const commit = (n, title = `change ${n}`) => ({
  sha: `sha${n}`,
  html_url: `https://github.com/${REPO}/commit/sha${n}`,
  commit: { message: title, author: { date: new Date(T0 - HOUR - n * 60_000).toISOString() } },
  author: { login: 'alice' },
});
const pull = (n, title) => ({
  number: n,
  title,
  html_url: `https://github.com/${REPO}/pull/${n}`,
  merged_at: new Date(T0 - HOUR).toISOString(),
  user: { login: 'bob' },
});

const range = (count) => Array.from({ length: count }, (_, i) => i);
const allFromLlm = (events) =>
  events.every((e) => e.summary_is_llm_generated && e.summary === `LLM: ${e.title}`);

beforeEach(() => {
  published = {};
  github = { commits: range(3).map((n) => commit(n)), pulls: [pull(7, 'add feature')] };
  openai = {};
});

after(() => {
  for (const socket of node.clients) socket.terminate();
  node.close();
});

test('stored summaries are reused, whether or not GitHub answers', async () => {
  assert.ok(allFromLlm(await refresh()));
  assert.equal(calls.length, 1);

  const stored = published.dev_activity.events;
  for (const reachable of [true, false, false, true, true]) {
    if (!reachable) github = null;
    else github = { commits: range(3).map((n) => commit(n)), pulls: [pull(7, 'add feature')] };
    assert.deepEqual(await refresh(), stored);
    assert.equal(calls.length, 0);
    assert.equal(published.dev_activity.spend_monitor.run_event_count, 0);
  }
});

test('only new events are sent', async () => {
  await refresh();
  github.commits.push(commit(3));
  assert.ok(allFromLlm(await refresh()));
  assert.deepEqual(calls.map((c) => c.titles), [['change 3']]);
});

test('a retitled pull request is summarised again', async () => {
  await refresh();
  github.pulls = [pull(7, 'add better feature')];
  assert.ok(allFromLlm(await refresh()));
  assert.deepEqual(calls.map((c) => c.titles), [['add better feature']]);
});

test('failed summaries are marked as such and retried until they succeed', async () => {
  openai = { fail: true };
  for (let run = 0; run < 2; run++) {
    const events = await refresh();
    assert.ok(calls.length > 0);
    assert.ok(events.every((e) => !e.summary_is_llm_generated));
    assert.ok(events.some((e) => e.summary === 'Merged PR in demo by bob.'));
    assert.ok(published.metadata.github_request_failures.includes('openai summarize failed for 4 of 4 events'));
  }
  openai = {};
  assert.ok(allFromLlm(await refresh()));
});

test('an event missing from the answer is retried on its own', async () => {
  openai = { omit: ['change 1'] };
  await refresh();
  openai = {};
  assert.ok(allFromLlm(await refresh()));
  assert.deepEqual(calls.map((c) => c.titles), [['change 1']]);
});

test('a summary from a fallback model is kept', async () => {
  openai = { fail: 'gpt-4o-mini' };
  assert.ok(allFromLlm(await refresh()));
  assert.deepEqual(calls.map((c) => c.model), ['gpt-4o-mini', 'gpt-4o']);
});

test('failures stored earlier with the LLM flag are summarised again', async () => {
  await refresh();
  for (const event of published.dev_activity.events) {
    event.summary = event.type === 'merged_pr' ? 'Merged PR in demo by bob.' : 'Commit by alice in demo.';
  }
  github = null;
  assert.ok(allFromLlm(await refresh()));
});

test('a full backlog drains 20 events per run, then no more calls', async () => {
  const words = 'with a title long enough that its one sentence summary is about eighteen words in all, as asked';
  github = { commits: range(45).map((n) => commit(n, `change ${n} ${words}`)), pulls: [] };
  const sent = [];
  for (let run = 0; run < 5; run++) {
    await refresh();
    sent.push(calls.map((c) => c.titles.length));
  }
  assert.deepEqual(sent, [[20], [20], [5], [], []]);
  assert.ok(allFromLlm(published.dev_activity.events));
});
