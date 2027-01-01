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

test("tracks the 30-minute activation threshold without expiring cached snapshots on a timer", async () => {
  let calls = 0;
  const c = client(async () => { calls++; return response(); });
  const params = {source: "trino", workflow: "service"};
  const first = await c.get("/api/workflow", params);
  const isStale = vm.runInContext("isStale", c.context);
  c.advance(30 * 60 * 1000 - 1);
  assert.equal(isStale(first.fetchedAt), false);
  c.advance(1);
  assert.equal(isStale(first.fetchedAt), true);
  const reused = await c.get("/api/workflow", params);
  assert.equal(calls, 1);
  assert.equal(reused.fetchedAt, first.fetchedAt);
  assert.equal(reused.reused, true);
});

test("does not cache failed or partially unavailable results", async () => {
  let calls = 0;
  let payload = {source: "trino"};
  let ok = false;
  const c = client(async () => { calls++; return response(payload, ok); });
  const params = {source: "trino", workflow: "service"};
  await assert.rejects(c.get("/api/workflow", params));
  ok = true;
  payload = {analytics_errors: {trend: "Unavailable"}};
  await c.get("/api/workflow", params);
  payload = {section_errors: {calls: "Unavailable"}};
  await c.get("/api/details", params);
  payload = {source: "trino"};
  await c.get("/api/workflow", params);
  await c.get("/api/details", params);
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

test("evicts the least recently used entry rather than a revisited snapshot", async () => {
  let calls = 0;
  const c = client(async () => { calls++; return response(); });
  const params = {source: "trino", workflow: "service"};
  for (let page = 0; page < 40; page++) await c.get("/api/workflow", {...params, page});
  await c.get("/api/workflow", {...params, page: 0});
  await c.get("/api/workflow", {...params, page: 40});
  await c.get("/api/workflow", {...params, page: 0});
  assert.equal(calls, 41);
  await c.get("/api/workflow", {...params, page: 1});
  assert.equal(calls, 42);
});

test("alternate visuals preserve counts, time spacing and accessible text", () => {
  function node(tag) {
    const classes = new Set();
    return {
      tag, className: "", textContent: "", children: [], style: {}, attributes: {},
      classList: {
        add: (value) => classes.add(value),
        toggle: (value, enabled) => enabled ? classes.add(value) : classes.delete(value),
        contains: (value) => classes.has(value),
      },
      setAttribute(key, value) { this.attributes[key] = String(value); },
      append(...children) { this.children.push(...children); },
      replaceChildren(...children) { this.children = children; },
    };
  }
  const elements = Object.fromEntries([
    "total-count", "chart", "secondary-chart", "trend-chart", "heatmap-chart",
    "share-view", "category-view", "activity-view", "comparison-view",
  ].map((id) => [id, node(id)]));
  elements["share-view"].value = "stacked";
  elements["category-view"].value = "lollipop";
  elements["activity-view"].value = "columns";
  elements["comparison-view"].value = "bubble";
  const document = {
    body: {dataset: {defaultSource: "sample"}},
    getElementById: (id) => elements[id],
    createElement: node,
    createElementNS(namespace, tag) { return {...node(tag), namespaceURI: namespace}; },
  };
  const context = vm.createContext({document, URLSearchParams, Date});
  const source = readFileSync(`${__dirname}/app.js`, "utf8");
  vm.runInContext(source.slice(0, source.indexOf("function labelRecord(")), context);
  context.renderChart({
    total: 4,
    chart: [{label: "A", value: 3}, {label: "B", value: 1}],
    secondary_chart: [{label: "X", value: 4}, {label: "Y", value: 0}],
    analytics: {
      trend: [{day: "2026-01-01", value: 1}, {day: "2026-01-04", value: 3}, {day: "2026-01-10", value: 4}],
      heatmap: [{category: "A", series: "X", value: 3}, {category: "B", series: "X", value: 1}],
    },
  });
  const find = (root, predicate) => [root, ...root.children.flatMap((child) => find(child, predicate))].filter(predicate);
  const byClass = (root, name) => find(root, (item) => item.className.split(" ").includes(name));
  const segments = byClass(elements.chart, "share-stack-part");
  assert.deepEqual(segments.map((item) => item.style.width), ["75%", "25%"]);
  assert.deepEqual(byClass(elements.chart, "legend-value").map((item) => item.textContent), ["3 · 75.0%", "1 · 25.0%"]);
  assert.equal(elements["secondary-chart"].classList.contains("lollipop-chart"), true);
  assert.deepEqual(byClass(elements["secondary-chart"], "bar-value").map((item) => item.textContent), ["4", "0"]);
  const bars = find(elements["trend-chart"], (item) => item.tag === "rect");
  assert.equal(bars.length, 3);
  assert.ok(+bars[1].attributes.x - +bars[0].attributes.x < +bars[2].attributes.x - +bars[1].attributes.x);
  assert.deepEqual(byClass(elements["heatmap-chart"], "bubble-value").map((item) => item.textContent), ["3", "0", "1", "0"]);
  const bubbles = byClass(elements["heatmap-chart"], "bubble-marker");
  assert.equal(bubbles.length, 2);
  assert.ok(parseFloat(bubbles[0].style.width) > parseFloat(bubbles[1].style.width));
  assert.ok(bubbles.every((item) => item.attributes["aria-hidden"] === "true"));
});

test("stale activation keeps the current snapshot visible and reports refresh failure", async () => {
  const snapshot = {source: "sample", fetchedAt: 1_000, rows: [{}], page_size: 25, total: 1};
  const elements = Object.fromEntries(["refresh", "previous", "next", "source", "records", "detail",
    "record-count", "page-label", "total-count", "chart", "secondary-chart", "trend-chart", "heatmap-chart"]
    .map((id) => [id, {disabled: false, textContent: "", className: "", replaceChildren() { this.cleared = true; }}]));
  let rejectFetch;
  let invalidated = 0;
  const notices = [];
  const context = vm.createContext({
    state: {listVersion: 0, detailVersion: 0, workflow: "service", source: "sample", page: 0,
      sort: "date", direction: "desc", filters: {}, data: snapshot, dataKey: "key", selected: snapshot.rows[0]},
    requestCache: new Map([["key", {value: snapshot}]]),
    cacheKey: () => "key",
    isStale: () => true,
    invalidateWorkflowCache: () => { invalidated++; },
    getJSON: () => new Promise((resolve, reject) => { rejectFetch = reject; }),
    $: (id) => elements[id],
    notice: (message, error) => notices.push({message, error}),
    text: (value) => String(value),
    el: () => ({}),
    Date,
  });
  const source = readFileSync(`${__dirname}/app.js`, "utf8");
  vm.runInContext(source.slice(source.indexOf("async function load({activate"),
    source.indexOf("function updateSourceButtons()")), context);
  const pending = context.load({activate: true});
  assert.equal(invalidated, 1);
  assert.equal(elements.records.cleared, undefined);
  assert.equal(context.state.data, snapshot);
  assert.match(notices[0].message, /showing the previous snapshot/);
  rejectFetch(new Error("network down"));
  await pending;
  assert.equal(context.state.data, snapshot);
  assert.match(notices.at(-1).message, /Refresh failed.*network down.*may be outdated/);
  assert.equal(notices.at(-1).error, true);
  assert.equal(elements.refresh.disabled, false);
});

test("returning to the browser refreshes only stale, idle views", () => {
  let listener;
  let workflowLoads = 0;
  let statusLoads = 0;
  const document = {hidden: false, addEventListener: (_, callback) => { listener = callback; }};
  const state = {view: "workflow", data: {fetchedAt: 1}, awcFetchedAt: 1};
  const buttons = {refresh: {disabled: false}, "awc-refresh": {disabled: false}};
  const context = vm.createContext({document, state, $: (id) => buttons[id],
    isStale: (time) => time === 1,
    load: () => { workflowLoads++; },
    loadAWC: () => { statusLoads++; }});
  const source = readFileSync(`${__dirname}/app.js`, "utf8");
  vm.runInContext(source.slice(source.indexOf('document.addEventListener("visibilitychange"'),
    source.indexOf('for (const id of ["share-view"')), context);
  listener();
  assert.equal(workflowLoads, 1);
  buttons.refresh.disabled = true;
  listener();
  assert.equal(workflowLoads, 1);
  state.view = "awc";
  listener();
  assert.equal(statusLoads, 1);
  document.hidden = true;
  listener();
  assert.equal(statusLoads, 1);
  document.hidden = false;
  state.awcFetchedAt = 2;
  listener();
  assert.equal(statusLoads, 1);
});

test("restores only known tabs and keeps filters and record IDs out of the URL", () => {
  const urls = [];
  const context = vm.createContext({
    URLSearchParams,
    location: {pathname: "/", search: "?tab=campaigns", hash: ""},
    history: {pushState: (_s, _t, url) => urls.push(url), replaceState: (_s, _t, url) => urls.push(url)},
    document: {body: {dataset: {defaultSource: "trino"}}},
    state: {view: "workflow", workflow: "customers", source: "trino", filters: {customer_id: "1008"}},
  });
  const source = readFileSync(`${__dirname}/app.js`, "utf8");
  vm.runInContext(source.slice(source.indexOf("const TABS"), source.indexOf("function navigate(")), context);
  assert.equal(context.tabFromURL(), "campaigns");
  for (const search of ["", "?tab=unknown", "?tab=__proto__"]) {
    context.location.search = search;
    assert.equal(context.tabFromURL(), "service");
  }
  context.saveLocation({push: true});
  assert.equal(urls.at(-1), "/?tab=customers");
  Object.assign(context.state, {view: "awc", source: "sample"});
  context.location.hash = "#awc-setup";
  context.saveLocation();
  assert.equal(urls.at(-1), "/?tab=awc&source=sample#awc-setup");
});

test("reports non-JSON API responses without exposing parser errors", async () => {
  const c = client(async () => ({ok: false, status: 404, json: async () => { throw new SyntaxError("Unexpected token '<'"); }}));
  await assert.rejects(c.get("/api/workflow", {source: "trino"}), /unexpected response \(HTTP 404\)\. Restart the app server/);
});

test("creator credit supports hover, keyboard and touch dismissal", () => {
  const handlers = () => ({
    events: {},
    addEventListener(type, handler) { this.events[type] = handler; },
    emit(type, event = {}) { this.events[type]?.(event); },
  });
  const document = handlers();
  const trigger = {...handlers(), focus() { this.focused = true; }};
  const panel = {};
  const credit = {...handlers(), open: false, querySelector: () => trigger,
    contains: (target) => target === trigger || target === panel};
  const context = vm.createContext({document});
  const source = readFileSync(`${__dirname}/app.js`, "utf8");
  vm.runInContext(source.slice(source.indexOf("function setupCreatorCredit("),
    source.indexOf("function renderChart(")), context);
  context.setupCreatorCredit(credit);

  credit.emit("pointerenter", {pointerType: "mouse"});
  assert.equal(credit.open, true);
  trigger.emit("pointerdown", {pointerType: "mouse"});
  let prevented = false;
  trigger.emit("click", {detail: 1, preventDefault() { prevented = true; }});
  assert.equal(prevented, true);
  assert.equal(credit.open, true);
  credit.emit("pointerleave", {pointerType: "mouse"});
  assert.equal(credit.open, false);

  trigger.emit("click", {detail: 0, preventDefault() { throw new Error("keyboard activation blocked"); }});
  credit.open = true; // Native details activation opens the panel.
  credit.emit("keydown", {key: "Escape", preventDefault() { prevented = true; }});
  assert.equal(credit.open, false);
  assert.equal(trigger.focused, true);

  credit.emit("pointerenter", {pointerType: "touch"});
  assert.equal(credit.open, false);
  trigger.emit("pointerdown", {pointerType: "touch"});
  trigger.emit("click", {detail: 1, preventDefault() { throw new Error("touch activation blocked"); }});
  credit.open = true; // Native details activation opens the panel.
  document.emit("pointerdown", {target: panel});
  assert.equal(credit.open, true);
  document.emit("pointerdown", {target: {}});
  assert.equal(credit.open, false);
  credit.open = true;
  document.emit("focusin", {target: {}});
  assert.equal(credit.open, false);
});
