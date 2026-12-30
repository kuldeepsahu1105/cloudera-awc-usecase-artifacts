"use strict";

const assert = require("node:assert/strict");
const {readFileSync} = require("node:fs");
const {test} = require("node:test");
const vm = require("node:vm");

function client(fetch) {
  let now = 1_000;
  const context = vm.createContext({
    document: {body: {dataset: {defaultSource: "trino"}}},
    URLSearchParams,
    Date: {now: () => now},
    fetch,
  });
  const source = readFileSync(`${__dirname}/app.js`, "utf8");
  vm.runInContext(source.slice(0, source.indexOf("function renderChart(")), context);
  return {context, get: context.getJSON, advance: (ms) => { now += ms; }};
}

const response = (payload = {source: "trino"}, ok = true) => ({ok, json: async () => payload});

test("reuses completed and pending requests with canonical source/filter keys", async () => {
  let calls = 0;
  let resolve;
  const c = client(() => { calls++; return new Promise((done) => { resolve = done; }); });
  const params = {workflow: "service", source: "trino", q: "Ada"};
  const first = c.get("/api/workflow", params);
  const second = c.get("/api/workflow", {q: "Ada", source: "trino", workflow: "service"});
  assert.equal(calls, 1);
  resolve(response());
  assert.equal(await first, await second);
  assert.equal((await c.get("/api/workflow", params)).reused, true);
  assert.equal(calls, 1);
});

test("separates source, workflow, filters, sorting, pages and detail IDs", async () => {
  let calls = 0;
  const c = client(async () => { calls++; return response(); });
  const params = {source: "trino", workflow: "service"};
  for (const extra of [{}, {source: "sample"}, {workflow: "customers"}, {q: "Ada"}, {sort: "status"}, {page: 1}]) {
    await c.get("/api/workflow", {...params, ...extra});
  }
  await c.get("/api/details", {...params, id: 1});
  await c.get("/api/details", {...params, id: 2});
  assert.equal(calls, 8);
});

test("expires after 60 seconds and does not cache failures or partial results", async () => {
  let calls = 0;
  let payload = {source: "trino"};
  let ok = true;
  const c = client(async () => { calls++; return response(payload, ok); });
  const params = {source: "trino", workflow: "service"};
  await c.get("/api/workflow", params);
  c.advance(60_000);
  await c.get("/api/workflow", params);
  assert.equal(calls, 2);
  c.advance(60_000);
  ok = false;
  await assert.rejects(c.get("/api/workflow", params));
  ok = true;
  payload = {analytics_errors: {trend: "Unavailable"}};
  await c.get("/api/workflow", params);
  payload = {source: "trino"};
  await c.get("/api/workflow", params);
  assert.equal(calls, 5);
});

test("refresh invalidates only the current workflow/source, including details", async () => {
  let calls = 0;
  const c = client(async () => { calls++; return response(); });
  const params = {source: "trino", workflow: "service"};
  await c.get("/api/workflow", params);
  await c.get("/api/details", {...params, id: 1});
  await c.get("/api/workflow", {...params, source: "sample"});
  c.context.invalidateWorkflowCache();
  await c.get("/api/workflow", params);
  await c.get("/api/details", {...params, id: 1});
  await c.get("/api/workflow", {...params, source: "sample"});
  assert.equal(calls, 5);
});

test("an invalidated pending response cannot replace a newer entry", async () => {
  const pending = [];
  const c = client(() => new Promise((resolve) => pending.push(resolve)));
  const params = {source: "trino", workflow: "service"};
  const old = c.get("/api/workflow", params);
  c.context.invalidateWorkflowCache();
  const fresh = c.get("/api/workflow", params);
  pending[1](response({total: 2}));
  await fresh;
  pending[0](response({total: 1}));
  await old;
  assert.equal((await c.get("/api/workflow", params)).total, 2);
});

test("bounds the cache and retries synchronous network failures", async () => {
  let calls = 0;
  let fail = true;
  const c = client(() => {
    calls++;
    if (fail) throw new Error("Network unavailable");
    return Promise.resolve(response());
  });
  const params = {source: "trino", workflow: "service"};
  await assert.rejects(c.get("/api/workflow", params), /Network unavailable/);
  fail = false;
  await c.get("/api/workflow", params);
  assert.equal(calls, 2);
  for (let page = 1; page <= 40; page++) await c.get("/api/workflow", {...params, page});
  assert.equal(vm.runInContext("requestCache.size", c.context), 40);
  await c.get("/api/workflow", params);
  assert.equal(calls, 43);
});
