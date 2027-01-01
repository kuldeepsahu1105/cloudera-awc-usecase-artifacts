"use strict";

const configs = {
  service: {title: "Branch service", description: "Investigate feedback, customer context and call-center activity.", list: "Feedback queue", chart: "Feedback by status", secondary: "Feedback by type", id: "customer_id", search: "Feedback, customer or branch", status: true, branch: true},
  customers: {title: "Customer 360", description: "Explore customer accounts, transactions, feedback and calls together.", list: "Customers", chart: "Customers by status", secondary: "Customers by type", id: "customer_id", search: "Customer name, ID or city", status: true, branch: true},
  transactions: {title: "Transactions", description: "Review recorded transactions and related account information.", list: "Transactions", chart: "Transactions by type", secondary: "Transactions by status", id: "account_number", search: "Transaction, account or reference", status: true, branch: true},
  campaigns: {title: "Campaigns", description: "Review campaigns, seasonal context, performance and enrollments.", list: "Campaign-season rows", chart: "Campaign-season rows by channel", secondary: "Campaign-season rows by season", id: "campaignid", search: "Campaign, channel or season", status: true, branch: false},
  operations: {title: "Branch operations", description: "Explore daily operations, branch tasks and transactions.", list: "Daily operations", chart: "Operation records by branch", secondary: "Operation records by date", id: "branch_id", search: "Operation or branch", status: false, branch: true},
};
const columns = {
  service: [{key: "customer", title: "Customer ID", field: "customer_id"}, {key: "branch", title: "Branch", value: (r) => branchLabel(r)}, {key: "type", title: "Feedback type", field: "feedback_type"}, {key: "rating", title: "Rating", field: "feedback_rating"}, {key: "status", title: "Status", field: "feedback_status"}, {key: "date", title: "Date", field: "feedback_date"}],
  customers: [{key: "name", title: "Customer", value: (r) => `${text(r.first_name, "")} ${text(r.last_name, "")}`.trim() || `Customer ${text(r.customer_id)}`}, {key: "type", title: "Type", field: "customer_type"}, {key: "status", title: "Status", field: "customer_status"}, {key: "kyc", title: "KYC", field: "kyc_status"}, {key: "city", title: "City", field: "city"}, {key: "date", title: "Created", field: "created_at"}],
  transactions: [{key: "id", title: "Transaction ID", field: "transaction_id"}, {key: "account", title: "Account", field: "account_number"}, {key: "type", title: "Type", field: "transaction_type"}, {key: "amount", title: "Amount", value: (r) => `${text(r.amount)} ${text(r.currency_type, "")}`.trim()}, {key: "status", title: "Status", field: "transaction_status"}, {key: "date", title: "Date", field: "transaction_date"}],
  campaigns: [{key: "name", title: "Campaign", field: "campaignname"}, {key: "channel", title: "Channel", field: "channel"}, {key: "season", title: "Season", field: "seasonname"}, {key: "budget", title: "Budget", field: "budget"}, {key: "status", title: "Status", field: "status"}, {key: "date", title: "Start date", field: "startdate"}],
  operations: [{key: "branch", title: "Branch", value: (r) => branchLabel(r)}, {key: "customers", title: "Customers served", field: "customers_served"}, {key: "transactions", title: "Transactions processed", field: "transactions_processed"}, {key: "staff", title: "Staff", field: "staff_count"}, {key: "date", title: "Date", field: "operation_date"}],
};
const state = {workflow: "service", view: "workflow", source: document.body.dataset.defaultSource, data: null, dataKey: null, selected: null, filters: {}, page: 0, sort: "date", direction: "desc", listVersion: 0, detailVersion: 0, awcVersion: 0, awcFetchedAt: null};
const requestCache = new Map();
const CACHE_LIMIT = 40;
const REFRESH_AGE = 30 * 60 * 1000;
const $ = (id) => document.getElementById(id);
const text = (value, fallback = "Not available") => value === null || value === undefined || value === "" ? fallback : String(value);
const branchLabel = (row) => row.branch_name ? `${row.branch_name} · ID ${text(row.branch_id)}` : `Branch ID ${text(row.branch_id)}`;
const el = (tag, className, value) => {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (value !== undefined) node.textContent = text(value);
  return node;
};
const tag = (value) => {
  const cls = /^(active|closed|resolved|yes|completed)$/i.test(text(value, "")) ? "green" : /^(open|no|in progress)$/i.test(text(value, "")) ? "amber" : "";
  return el("span", `tag ${cls}`, value);
};
const section = (title) => {
  const node = el("section", "detail-section");
  node.append(el("h3", "", title));
  return node;
};
const facts = (items) => {
  const grid = el("div", "facts");
  for (const [label, value] of items) {
    const item = el("div", "");
    item.append(el("div", "fact-label", label), el("div", "fact-value", value));
    grid.append(item);
  }
  return grid;
};
const notice = (message, error = false) => {
  $("notice").classList.toggle("error", error);
  $("notice").lastElementChild.textContent = message;
};

function cacheKey(path, params) {
  const query = new URLSearchParams(params);
  query.sort();
  return `${path}?${query}`;
}

const isStale = (fetchedAt) => Date.now() - fetchedAt >= REFRESH_AGE;

async function readJSON(response) {
  try {
    const payload = await response.json();
    if (payload && typeof payload === "object") return payload;
  } catch {}
  throw new Error(`The app server returned an unexpected response (HTTP ${response.status}). Restart the app server if it was recently updated, then retry.`);
}

async function getJSON(path, params) {
  const key = cacheKey(path, params);
  const cached = requestCache.get(key);
  if (cached) {
    requestCache.delete(key);
    requestCache.set(key, cached);
    return cached.pending ? cached.promise : {...await cached.promise, reused: true};
  }
  const entry = {path, params: {...params}, pending: true};
  requestCache.set(key, entry);
  while (requestCache.size > CACHE_LIMIT) requestCache.delete(requestCache.keys().next().value);
  entry.promise = (async () => {
    try {
      const response = await fetch(key, {cache: "no-store"});
      const payload = await readJSON(response);
      if (!response.ok) throw new Error(payload.error || "Unable to load data.");
      const fetchedAt = Date.now();
      entry.pending = false;
      entry.value = {...payload, fetchedAt};
      if (Object.keys(payload.analytics_errors || {}).length || Object.keys(payload.section_errors || {}).length) {
        if (requestCache.get(key) === entry) requestCache.delete(key);
      }
      return entry.value;
    } catch (error) {
      if (requestCache.get(key) === entry) requestCache.delete(key);
      throw error;
    }
  })();
  return entry.promise;
}

function invalidateWorkflowCache() {
  for (const [key, entry] of requestCache) {
    if (entry.params.workflow === state.workflow && entry.params.source === state.source) requestCache.delete(key);
  }
}

function setupCreatorCredit(credit) {
  const trigger = credit.querySelector("summary");
  let pointerType = "";
  credit.addEventListener("pointerenter", (event) => {
    if (event.pointerType === "mouse" || event.pointerType === "pen") credit.open = true;
  });
  credit.addEventListener("pointerleave", (event) => {
    if (event.pointerType === "mouse" || event.pointerType === "pen") credit.open = false;
  });
  trigger.addEventListener("pointerdown", (event) => { pointerType = event.pointerType; });
  trigger.addEventListener("click", (event) => {
    if (event.detail > 0 && (pointerType === "mouse" || pointerType === "pen")) event.preventDefault();
    pointerType = "";
  });
  credit.addEventListener("keydown", (event) => {
    if (event.key === "Escape" && credit.open) {
      credit.open = false;
      trigger.focus();
      event.preventDefault();
    }
  });
  document.addEventListener("pointerdown", (event) => {
    if (!credit.contains(event.target)) credit.open = false;
  });
  document.addEventListener("focusin", (event) => {
    if (!credit.contains(event.target)) credit.open = false;
  });
}

function renderChart(data) {
  $("total-count").textContent = `${data.total.toLocaleString()} matching ${data.total === 1 ? "record" : "records"}`;
  for (const [id, items] of [["chart", data.chart], ["secondary-chart", data.secondary_chart]]) {
    const chart = $(id);
    chart.replaceChildren();
    if (!items.length) {
      chart.append(el("p", "chart-empty", "No records match these filters."));
      continue;
    }
    if (id === "chart") {
      const palette = ["#087758", "#2367a6", "#a85213", "#77529a", "#a73f4e", "#307681", "#79602d", "#52703f"];
      const total = items.reduce((sum, item) => sum + item.value, 0);
      if (!total) {
        chart.append(el("p", "chart-empty", "No category counts available."));
        continue;
      }
      const shareView = $("share-view").value;
      const layout = el("div", shareView === "stacked" ? "share-stack-layout" : "donut-layout");
      const visual = el("div", shareView === "stacked" ? "share-stack" : shareView === "pie" ? "donut pie" : "donut");
      visual.setAttribute("aria-hidden", "true");
      let position = 0;
      const stops = items.map((item, index) => {
        const start = position;
        position += 100 * item.value / total;
        if (shareView === "stacked") {
          const part = el("span", "share-stack-part");
          part.style.width = `${100 * item.value / total}%`;
          part.style.backgroundColor = palette[index % palette.length];
          visual.append(part);
        }
        return `${palette[index % palette.length]} ${start}% ${position}%`;
      });
      if (shareView !== "stacked") visual.style.background = `conic-gradient(${stops.join(", ")})`;
      const legend = el("div", "donut-legend");
      for (const [index, item] of items.entries()) {
        const line = el("div", "legend-row");
        const swatch = el("span", "legend-swatch");
        swatch.style.backgroundColor = palette[index % palette.length];
        swatch.setAttribute("aria-hidden", "true");
        const value = `${item.value.toLocaleString()} · ${(100 * item.value / total).toFixed(1)}%`;
        line.append(swatch, el("span", "legend-label", item.label), el("strong", "legend-value", value));
        legend.append(line);
      }
      layout.append(visual, legend);
      chart.append(layout, el("p", "chart-footnote", "Percentages are shares of the categories shown."));
      continue;
    }
    const max = Math.max(...items.map((item) => item.value), 1);
    const categoryView = $("category-view").value;
    const vertical = categoryView === "column";
    chart.classList.toggle("column-chart", vertical);
    chart.classList.toggle("lollipop-chart", categoryView === "lollipop");
    for (const item of items) {
      const row = el("div", "bar-row");
      const track = el("div", "bar-track");
      const fill = el("div", "bar-fill");
      if (vertical) fill.style.height = `${100 * item.value / max}%`;
      else fill.style.width = `${100 * item.value / max}%`;
      track.append(fill);
      const label = el("span", "bar-label", item.label);
      label.title = text(item.label);
      row.append(label, track, el("strong", "bar-value", item.value.toLocaleString()));
      chart.append(row);
    }
  }
  renderAnalytics(data);
}

function renderAnalytics(data) {
  const analytics = data.analytics || {};
  const errors = data.analytics_errors || {};
  const trend = $("trend-chart");
  trend.replaceChildren();
  if (errors.trend) {
    trend.append(el("p", "chart-empty", errors.trend));
  } else if (!analytics.trend || !analytics.trend.length) {
    trend.append(el("p", "chart-empty", "No valid record dates match these filters."));
  } else {
    const points = analytics.trend;
    const max = Math.max(...points.map((point) => point.value), 1);
    const dates = points.map((point) => Date.parse(`${point.day}T00:00:00Z`));
    const range = dates[dates.length - 1] - dates[0];
    const svg = document.createElementNS("http://www.w3.org/2000/svg", "svg");
    svg.setAttribute("viewBox", "0 0 400 130");
    svg.setAttribute("class", "trend-svg");
    svg.setAttribute("aria-hidden", "true");
    const coords = points.map((point, index) => [range ? 12 + 376 * (dates[index] - dates[0]) / range : 200, 112 - 96 * point.value / max]);
    const activityView = $("activity-view").value;
    if (activityView === "area" && coords.length > 1) {
      const area = document.createElementNS(svg.namespaceURI, "polygon");
      area.setAttribute("points", `${coords[0][0]},112 ${coords.map(([x, y]) => `${x},${y}`).join(" ")} ${coords[coords.length - 1][0]},112`);
      area.setAttribute("class", "trend-area");
      svg.append(area);
    }
    if (activityView === "columns") {
      const gap = coords.length > 1 ? Math.min(...coords.slice(1).map(([x], index) => x - coords[index][0])) : 24;
      const width = Math.min(20, gap * 0.7);
      for (const [x, y] of coords) {
        const bar = document.createElementNS(svg.namespaceURI, "rect");
        bar.setAttribute("x", x - width / 2);
        bar.setAttribute("y", y);
        bar.setAttribute("width", width);
        bar.setAttribute("height", 112 - y);
        bar.setAttribute("class", "trend-column");
        svg.append(bar);
      }
    } else {
      const polyline = document.createElementNS(svg.namespaceURI, "polyline");
      polyline.setAttribute("points", coords.map(([x, y]) => `${x},${y}`).join(" "));
      polyline.setAttribute("class", "trend-line");
      svg.append(polyline);
      for (const [x, y] of coords) {
        const circle = document.createElementNS(svg.namespaceURI, "circle");
        circle.setAttribute("cx", x);
        circle.setAttribute("cy", y);
        circle.setAttribute("r", "4");
        circle.setAttribute("class", "trend-point");
        svg.append(circle);
      }
    }
    const labels = el("div", "trend-values");
    for (const point of points) labels.append(el("span", "", `${point.day}: ${point.value.toLocaleString()}`));
    trend.append(svg, labels, el("p", "chart-footnote", "Latest 14 dates with records; dates without records are not shown."));
  }
  const heatmap = $("heatmap-chart");
  heatmap.replaceChildren();
  if (errors.heatmap) {
    heatmap.append(el("p", "chart-empty", errors.heatmap));
  } else if (!analytics.heatmap || !analytics.heatmap.length) {
    heatmap.append(el("p", "chart-empty", "No category combinations match these filters."));
  } else {
    const max = Math.max(...analytics.heatmap.map((cell) => cell.value), 1);
    const lookup = new Map(analytics.heatmap.map((cell) => [JSON.stringify([cell.category, cell.series]), cell.value]));
    const scroll = el("div", "heatmap-scroll");
    scroll.tabIndex = 0;
    scroll.setAttribute("role", "region");
    scroll.setAttribute("aria-label", "Category comparison; scroll to see all columns");
    const comparisonView = $("comparison-view").value;
    const table = el("table", comparisonView === "table" ? "heatmap-table plain-counts" : "heatmap-table");
    const head = el("thead", "");
    const heading = el("tr", "");
    heading.append(el("th", "", "Category"));
    for (const item of data.secondary_chart) {
      const th = el("th", "", item.label);
      th.scope = "col";
      heading.append(th);
    }
    head.append(heading);
    const body = el("tbody", "");
    for (const item of data.chart) {
      const row = el("tr", "");
      const th = el("th", "", item.label);
      th.scope = "row";
      row.append(th);
      for (const series of data.secondary_chart) {
        const value = lookup.get(JSON.stringify([item.label, series.label])) || 0;
        const cell = el("td", "heatmap-cell");
        if (comparisonView === "bubble") {
          cell.classList.add("bubble-cell");
          if (value) {
            const bubble = el("span", "bubble-marker");
            const size = 32 * Math.sqrt(value / max);
            bubble.style.width = `${size}px`;
            bubble.style.height = `${size}px`;
            bubble.setAttribute("aria-hidden", "true");
            cell.append(bubble);
          }
          cell.append(el("span", "bubble-value", value.toLocaleString()));
        } else {
          cell.textContent = value.toLocaleString();
          cell.style.backgroundColor = `rgba(8, 119, 88, ${0.08 + 0.72 * value / max})`;
          if (value / max > 0.55) cell.classList.add("heatmap-dark");
        }
        row.append(cell);
      }
      body.append(row);
    }
    table.append(head, body);
    scroll.append(table);
    heatmap.append(scroll, el("p", "chart-footnote", "Counts for displayed categories only. Scroll to see all columns."));
  }
}

function labelRecord(row) {
  switch (state.workflow) {
    case "service": return {title: `${branchLabel(row)} · #${text(row.feedback_id)}`, subtitle: `${text(row.feedback_type)} · Customer ${text(row.customer_id)}`, status: row.feedback_status};
    case "customers": return {title: `${text(row.first_name, "")} ${text(row.last_name, "")}`.trim() || `Customer ${text(row.customer_id)}`, subtitle: `Customer ${text(row.customer_id)} · ${text(row.customer_type)}`, status: row.customer_status};
    case "transactions": return {title: `Transaction ${text(row.transaction_id)}`, subtitle: `${text(row.transaction_type)} · Account ${text(row.account_number)}`, status: row.transaction_status};
    case "campaigns": return {title: text(row.campaignname), subtitle: `${text(row.channel)} · ${text(row.seasonname)}`, status: row.status};
    default: return {title: branchLabel(row), subtitle: `${text(row.transactions_processed)} transactions · ${text(row.customers_served)} customers served`, status: null};
  }
}

function renderList() {
  const list = $("records");
  list.replaceChildren();
  const data = state.data;
  $("list-description").textContent = data && data.source === "sample" && state.workflow === "service"
    ? "Sample feedback includes illustrative service requests; these are not tracked tickets."
    : "Select a row to investigate its details.";
  $("record-count").textContent = data ? `${data.total.toLocaleString()} matching` : "—";
  if (!data || !data.rows.length) {
    list.append(el("p", "empty", data ? "No records found. Try adjusting the filters." : "Records will appear when data is available."));
    renderDetail(null);
  } else {
    if (!data.rows.includes(state.selected)) state.selected = data.rows[0];
    const table = el("table", "data-table");
    table.setAttribute("aria-describedby", "table-hint");
    const head = el("thead", "");
    const headRow = el("tr", "");
    headRow.append(el("th", "select-heading", "Select"));
    for (const column of columns[state.workflow]) {
      const th = el("th", "");
      th.scope = "col";
      if (state.sort === column.key) th.setAttribute("aria-sort", state.direction === "asc" ? "ascending" : "descending");
      const button = el("button", "sort-button", `${column.title} ${state.sort === column.key ? (state.direction === "asc" ? "↑" : "↓") : "↕"}`);
      button.type = "button";
      button.addEventListener("click", () => {
        state.direction = state.sort === column.key && state.direction === "asc" ? "desc" : "asc";
        state.sort = column.key;
        state.page = 0;
        load();
      });
      th.append(button);
      headRow.append(th);
    }
    head.append(headRow);
    table.append(head);
    const body = el("tbody", "");
    for (const row of data.rows) {
      const label = labelRecord(row);
      const tr = el("tr", row === state.selected ? "selected" : "");
      const cell = el("td", "");
      const radio = el("input", "");
      radio.type = "radio";
      radio.name = "selected-record";
      radio.checked = row === state.selected;
      radio.setAttribute("aria-label", `Select ${label.title}`);
      radio.addEventListener("change", () => { state.selected = row; renderList(); });
      tr.addEventListener("click", (event) => {
        if (event.target !== radio) { state.selected = row; renderList(); }
      });
      cell.append(radio);
      tr.append(cell);
      for (const column of columns[state.workflow]) {
        const td = el("td", "");
        const value = column.value ? column.value(row) : row[column.field];
        if (column.key === "status") td.append(tag(value));
        else td.textContent = text(value);
        tr.append(td);
      }
      body.append(tr);
    }
    table.append(body);
    list.append(table);
    renderDetail(state.selected);
  }
  $("previous").disabled = !data || state.page === 0;
  $("next").disabled = !data || (state.page + 1) * data.page_size >= data.total || state.page >= 400;
  $("page-label").textContent = data ? `Page ${state.page + 1} · ${data.rows.length} shown` : "";
}

function relatedSection(title, rows, describe, error, action) {
  if (error) {
    const node = section(title);
    node.append(el("p", "related-error", error));
    return node;
  }
  const node = section(`${title} · ${rows.length}${rows.length === 25 ? "+" : ""}`);
  if (!rows.length) {
    node.append(el("p", "related-empty", "No matching records found."));
    return node;
  }
  for (const row of rows) {
    const item = el("div", "related");
    const copy = el("div", "");
    const [main, sub] = describe(row);
    copy.append(el("strong", "", main), el("small", "", sub));
    if (action) {
      const link = action(row);
      if (link) copy.append(link);
    }
    item.append(copy);
    node.append(item);
  }
  if (rows.length === 25) node.append(el("p", "related-empty", "Showing up to 25 related records."));
  return node;
}

function customerLink(id) {
  if (id === null || id === undefined) return null;
  const button = el("button", "text-button", `Open customer ${id} →`);
  button.type = "button";
  button.addEventListener("click", () => navigate("customers", String(id)));
  return button;
}

async function renderDetail(row) {
  const detail = $("detail");
  const version = ++state.detailVersion;
  detail.replaceChildren();
  if (!row) {
    const empty = el("div", "detail-empty");
    empty.append(el("strong", "", "Nothing selected"), el("p", "", "Select a record to see details and related activity."));
    detail.append(empty);
    return;
  }
  const workflow = state.workflow;
  const label = labelRecord(row);
  const top = el("div", "detail-top");
  const heading = el("div", "");
  heading.append(el("h2", "", label.title), el("p", "", label.subtitle));
  top.append(heading);
  if (label.status) top.append(tag(label.status));
  detail.append(top);
  const info = section("Details");
  if (workflow === "service") {
    info.append(el("p", "quote", text(row.feedback_comment, "No comment provided.")));
    info.append(facts([["Feedback ID", row.feedback_id], ["Customer ID", row.customer_id], ["Rating", row.feedback_rating], ["Branch ID", row.branch_id], ["Date", row.feedback_date], ["Type", row.feedback_type]]));
    const link = customerLink(row.customer_id);
    if (link) info.append(link);
  } else if (workflow === "customers") {
    info.append(facts([["Customer ID", row.customer_id], ["Customer type", row.customer_type], ["KYC status", row.kyc_status], ["City", row.city], ["Created", row.created_at]]));
  } else if (workflow === "transactions") {
    info.append(facts([["Transaction ID", row.transaction_id], ["Account number", row.account_number], ["Amount", `${text(row.amount)} ${text(row.currency_type, "")}`.trim()], ["Date", row.transaction_date], ["Mode", row.transaction_mode], ["Branch ID", row.branch_id], ["Reference", row.transaction_reference_id], ["Description", row.description]]));
    info.append(el("p", "data-note", "Account associations use the recorded account number, not a transfer counterparty or historical ownership."));
  } else if (workflow === "campaigns") {
    info.append(facts([["Campaign ID", row.campaignid], ["Start date", row.startdate], ["End date", row.enddate], ["Budget", row.budget], ["Season", row.seasonname], ["Season sales volume", row.salesvolume], ["Season revenue", row.revenuegenerated], ["Season retention rate", row.customerretentionrate]]));
    info.append(el("p", "data-note", "Season figures describe the season, not this campaign’s performance."));
  } else {
    info.append(facts([["Operation ID", row.operation_id], ["Branch ID", row.branch_id], ["Date", row.operation_date], ["Customers served", row.customers_served], ["Transactions processed", row.transactions_processed], ["Staff count", row.staff_count], ["Operational cost", row.operational_cost]]));
  }
  detail.append(info);
  const pending = el("p", "related-empty", "Loading related records…");
  detail.append(pending);
  const id = row[configs[workflow].id];
  if (id === null || id === undefined) {
    pending.textContent = "Related records can’t be loaded without an ID.";
    return;
  }
  try {
    const result = await getJSON("/api/details", {workflow, id, source: state.data.source});
    if (version !== state.detailVersion) return;
    pending.remove();
    const s = result.sections;
    const errors = result.section_errors || {};
    if (workflow === "service" || workflow === "customers") {
      if (workflow === "customers") {
        detail.append(relatedSection("Accounts", s.accounts || [], (r) => [`${text(r.account_type)} · Account ID ${text(r.account_id)}`, `Number ${text(r.account_number)} · ${text(r.account_status)} · Balance ${text(r.balance)} ${text(r.currency_type, "")} · Branch ${text(r.branch_id)}`], errors.accounts));
        detail.append(relatedSection("Transactions on customer accounts", s.transactions || [], (r) => [`${text(r.transaction_type)} · #${text(r.transaction_id)}`, `${text(r.transaction_date)} · ${text(r.transaction_status)} · ${text(r.amount)} ${text(r.currency_type, "")} · Account ${text(r.account_number)} · Branch ${text(r.branch_id)}`], errors.transactions));
        detail.append(relatedSection("Feedback", s.feedback || [], (r) => [`${text(r.feedback_type)} · #${text(r.feedback_id)}`, `${text(r.feedback_date)} · ${text(r.feedback_status)} · ${text(r.feedback_comment, "No comment")}`], errors.feedback));
      } else {
        detail.append(relatedSection("Related customer", s.customer || [], (r) => [`${text(r.first_name, "")} ${text(r.last_name, "")}`.trim() || `Customer ${text(r.customer_id)}`, `${text(r.customer_type)} · ${text(r.customer_status)} · KYC ${text(r.kyc_status)} · ${text(r.city)}`], errors.customer));
      }
      detail.append(relatedSection("Call-center interactions", s.calls || [], (r) => [`${text(r.calltype)} · #${text(r.interactionid)}`, `${text(r.interactiondate)} · Resolved: ${text(r.issueresolved)} · Rating: ${text(r.satisfactionrating)}`], errors.calls));
    } else if (workflow === "transactions") {
      detail.append(relatedSection("Accounts with this number", s.accounts || [], (r) => [`${text(r.account_type)} · Account ID ${text(r.account_id)}`, `Customer ${text(r.customer_id)} · ${text(r.account_status)} · Branch ${text(r.branch_id)}`], errors.accounts, (r) => customerLink(r.customer_id)));
    } else if (workflow === "campaigns") {
      detail.append(relatedSection("Customer enrollments", s.enrollments || [], (r) => [`Customer ${text(r.customer_id)}`, `Enrolled ${text(r.enrolled_at)} · #${text(r.customer_campaign_id)}`], errors.enrollments));
      detail.append(relatedSection("Campaign performance records", s.performance || [], (r) => [`Performance #${text(r.performanceid)}`, `Sales ${text(r.salesvolume)} · Revenue ${text(r.revenuegenerated)} · Conversion ${text(r.conversionrate)} · Responses ${text(r.totalresponses)}`], errors.performance));
    } else {
      detail.append(relatedSection("Branch tasks", s.tasks || [], (r) => [r.task_name, `${text(r.status)} · ${text(r.priority)} · Due ${text(r.due_date)}`], errors.tasks));
      detail.append(relatedSection("Branch transactions", s.transactions || [], (r) => [`${text(r.transaction_type)} · #${text(r.transaction_id)}`, `${text(r.transaction_date)} · ${text(r.transaction_status)} · ${text(r.amount)} ${text(r.currency_type, "")}`], errors.transactions));
    }
  } catch (error) {
    if (version === state.detailVersion) pending.textContent = `Related records unavailable: ${text(error.message)}`;
  }
}

const TABS = ["home", "service", "customers", "transactions", "campaigns", "operations", "awc"];
const currentTab = () => state.view === "workflow" ? state.workflow : state.view;

function tabFromURL() {
  const tab = new URLSearchParams(location.search).get("tab");
  return TABS.includes(tab) ? tab : "home";
}

// Only the tab and an explicit source choice go in the URL; filters and record IDs never do.
function saveLocation({push = false} = {}) {
  const params = new URLSearchParams({tab: currentTab()});
  if (state.source !== document.body.dataset.defaultSource) params.set("source", state.source);
  history[push ? "pushState" : "replaceState"](null, "", `${location.pathname}?${params}${push ? "" : location.hash}`);
}

function navigate(tab, search) {
  const previous = currentTab();
  switchWorkflow(tab, search);
  if (currentTab() !== previous) saveLocation({push: true});
}

function switchWorkflow(workflow, search = "") {
  if (workflow === "awc") {
    showAWC();
    return;
  }
  if (workflow === state.workflow && !search && state.data && state.view === "workflow") {
    if (isStale(state.data.fetchedAt) && !$("refresh").disabled) load({activate: true});
    return;
  }
  if (workflow === "home") {
    showHome();
    return;
  }
  const returning = state.view !== "workflow" && workflow === state.workflow && !search;
  state.view = "workflow";
  ++state.awcVersion;
  $("workflow-view").hidden = false;
  $("home-view").hidden = true;
  $("awc-view").hidden = true;
  $("notice").hidden = false;
  $("refresh").hidden = false;
  if (returning) {
    const config = configs[workflow];
    $("page-title").textContent = config.title;
    $("page-description").textContent = config.description;
    selectNav(workflow);
    load({activate: true});
    return;
  }
  state.workflow = workflow;
  state.page = 0;
  state.sort = "date";
  state.direction = "desc";
  state.selected = null;
  for (const id of ["filter-search", "filter-branch", "filter-status", "filter-from", "filter-to"]) $(id).value = "";
  $("filter-search").value = search;
  state.filters = search ? {customer_id: search} : {};
  const config = configs[workflow];
  $("page-title").textContent = config.title;
  $("page-description").textContent = config.description;
  $("filter-search").placeholder = config.search;
  $("list-title").textContent = config.list;
  $("list-description").textContent = "Select a row to investigate its details.";
  $("chart-title").textContent = config.chart;
  $("secondary-chart-title").textContent = config.secondary;
  $("chart-description").textContent = workflow === "campaigns"
    ? "Counts of joined campaign-season rows, not distinct campaigns. A campaign may appear more than once."
    : workflow === "operations" ? "Dates show the eight most frequent operation dates, not a chronological trend." : "Counts reflect the selected workflow and filters, not CDV dashboard filters.";
  $("branch-filter").hidden = !config.branch;
  $("status-filter").hidden = !config.status;
  selectNav(workflow);
  load({activate: true});
}

function selectNav(workflow) {
  document.querySelectorAll(".nav-item").forEach((button) => {
    const active = button.dataset.workflow === workflow;
    button.classList.toggle("active", active);
    if (active) button.setAttribute("aria-current", "page");
    else button.removeAttribute("aria-current");
  });
}

function showAWC() {
  if (state.view === "awc") return;
  state.view = "awc";
  ++state.listVersion;
  ++state.detailVersion;
  $("workflow-view").hidden = true;
  $("home-view").hidden = true;
  $("awc-view").hidden = false;
  $("notice").hidden = true;
  $("refresh").hidden = true;
  $("page-title").textContent = "AWC services";
  $("page-description").textContent = "Understand the services behind Project Axon and check their connection status.";
  $("source").className = "source";
  $("source").textContent = state.source === "sample" ? "●  Sample demo" : "●  Live checks";
  selectNav("awc");
  loadAWC();
}

function showHome() {
  if (state.view === "home") return;
  state.view = "home";
  ++state.listVersion;
  ++state.detailVersion;
  ++state.awcVersion;
  $("home-view").hidden = false;
  $("workflow-view").hidden = true;
  $("awc-view").hidden = true;
  $("notice").hidden = true;
  $("refresh").hidden = true;
  $("page-title").textContent = "Banking Analytics";
  $("page-description").textContent = "One place to explore Project Axon's branch, customer and banking records.";
  showSelectedSource();
  selectNav("home");
}

// Home queries nothing, so the badge names the chosen source without claiming a connection.
function showSelectedSource() {
  const sample = state.source === "sample";
  $("source").className = sample ? "source sample" : "source";
  $("source").textContent = sample ? "●  Sample demo" : "●  Live Trino selected";
}

function resourceList(title, items) {
  const block = el("details", "awc-resources");
  const list = el("ul");
  for (const item of items) {
    const entry = el("li");
    entry.append(el("strong", "", item.name));
    if (item.detail) entry.append(el("span", "", item.detail));
    if (item.source) entry.append(el("span", "awc-resource-source", item.source));
    list.append(entry);
  }
  block.append(el("summary", "", `${title} (${items.length})`), list);
  return block;
}

function configuredLink(url, label) {
  if (!url) return null;
  try {
    const parsed = new URL(url);
    if (parsed.protocol !== "https:" || parsed.username || parsed.password || parsed.search || parsed.hash || parsed.pathname !== "/") return null;
    const link = el("a", "awc-external-link", label);
    link.href = parsed.href;
    link.target = "_blank";
    link.rel = "noopener noreferrer";
    return link;
  } catch {
    return null;
  }
}

async function loadAWC({preserve = false} = {}) {
  const version = ++state.awcVersion;
  const source = state.source || "trino";
  const refresh = $("awc-refresh");
  refresh.disabled = true;
  $("awc-notice").textContent = source === "sample"
    ? "Sample mode: live service checks are disabled."
    : "Checking configured services. This does not verify the entire pipeline.";
  if (!preserve) $("awc-services").replaceChildren(el("p", "awc-loading", "Loading service status…"));
  try {
    const response = await fetch(`/api/awc-status?${new URLSearchParams({source})}`, {cache: "no-store"});
    const payload = await readJSON(response);
    if (!response.ok) throw new Error(payload.error || "Unable to check services.");
    if (!Array.isArray(payload.services)) throw new Error("The app server returned an unexpected response. Restart the app server if it was recently updated, then retry.");
    if (version !== state.awcVersion || state.view !== "awc" || source !== state.source) return;
    state.awcFetchedAt = Date.now();
    $("awc-notice").textContent = source === "sample"
      ? "Sample mode: live service checks are disabled. Switch to Live Trino to check configured services."
      : "Status reflects only the check described for each service. Refresh to check again.";
    const console = $("awc-console");
    const consoleLink = configuredLink(payload.console_url, "Open configured AWC console ↗");
    console.replaceChildren(consoleLink || document.createTextNode("AWC console link not configured."));
    const list = $("awc-services");
    list.replaceChildren();
    for (const service of payload.services) {
      const row = el("article", "awc-service");
      const top = el("div", "awc-service-top");
      const title = el("h3", "", service.name);
      const badge = el("span", `awc-status ${["Verified", "Resources listed", "Token accepted"].includes(service.status) ? "verified" : service.status === "Blocked" ? "blocked" : ""}`, service.status);
      top.append(title, badge);
      const metadata = el("p", "awc-asset", `Repository assets: ${service.asset}`);
      const detail = el("p", "awc-detail", service.detail);
      const action = el("p", "awc-action");
      action.append(el("strong", "", "What you can do: "), document.createTextNode(service.action));
      if (service.checked_at) {
        const time = el("time", "awc-time", `Checked ${new Date(service.checked_at).toLocaleString()}`);
        time.dateTime = service.checked_at;
        row.append(top, el("p", "awc-role", service.role), metadata, detail, action, time);
      } else {
        row.append(top, el("p", "awc-role", service.role), metadata, detail, action);
      }
      if (service.resources?.length) row.append(resourceList("Live resources", service.resources));
      if (service.assets?.length) row.append(resourceList("Repository examples, not live", service.assets));
      const link = configuredLink(service.endpoint_url, "Open configured endpoint host ↗");
      if (link) row.append(link);
      list.append(row);
    }
  } catch (error) {
    if (version !== state.awcVersion || state.view !== "awc") return;
    $("awc-notice").textContent = `Service checks unavailable: ${text(error.message)}${preserve ? " Previous results remain visible and may be outdated." : ""}`;
    if (!preserve) {
      $("awc-console").textContent = "Configured console link unavailable. Check the server and retry.";
      $("awc-services").replaceChildren();
    }
  } finally {
    if (version === state.awcVersion) refresh.disabled = false;
  }
}

async function load({activate = false} = {}) {
  const version = ++state.listVersion;
  ++state.detailVersion;
  const params = {workflow: state.workflow, page: state.page, sort: state.sort, direction: state.direction, ...state.filters};
  if (state.source) params.source = state.source;
  const key = cacheKey("/api/workflow", params);
  const snapshot = activate ? requestCache.get(key)?.value || (state.dataKey === key ? state.data : null) : null;
  const refreshingSnapshot = snapshot && isStale(snapshot.fetchedAt);
  if (refreshingSnapshot) {
    invalidateWorkflowCache();
    if (state.dataKey !== key || !state.data) {
      state.data = snapshot;
      state.dataKey = key;
      state.selected = null;
      renderChart(snapshot);
      renderList();
    }
  }
  $("refresh").disabled = true;
  $("previous").disabled = true;
  $("next").disabled = true;
  notice(refreshingSnapshot
    ? `Refreshing data; showing the previous snapshot from ${new Date(snapshot.fetchedAt).toLocaleString()}.`
    : "Loading matching records from the selected source…");
  $("source").className = "source";
  $("source").textContent = refreshingSnapshot ? "●  Refreshing snapshot" : state.source === "sample" ? "●  Loading sample data" : "●  Connecting to Trino";
  if (!refreshingSnapshot) {
    state.data = null;
    state.dataKey = null;
    state.selected = null;
    $("records").replaceChildren(el("p", "empty", "Loading records…"));
    $("detail").replaceChildren(el("p", "empty", "Loading record details…"));
    $("record-count").textContent = "Loading";
    $("page-label").textContent = "";
    $("total-count").textContent = "Loading…";
    for (const id of ["chart", "secondary-chart", "trend-chart", "heatmap-chart"]) $(id).replaceChildren(el("p", "chart-empty", "Loading summary…"));
  }
  try {
    const data = await getJSON("/api/workflow", params);
    if (version !== state.listVersion) return;
    state.source = data.source;
    updateSourceButtons();
    state.data = data;
    state.dataKey = key;
    state.selected = null;
    $("source").className = `source ${data.source === "sample" ? "sample" : "connected"}`;
    const syncedAt = new Date(data.fetchedAt).toLocaleTimeString([], {hour: "numeric", minute: "2-digit"});
    $("source").textContent = data.source === "sample" ? "●  Sample demo" : data.reused ? `●  Trino connected · ${syncedAt}` : "●  Connected · Live Trino";
    const sourceNotice = data.source === "sample" ? "Sample mode · Illustrative records, not data from your AWC environment." : "Read-only Trino data · Filters apply to this workspace, not the CDV dashboard.";
    const freshness = ` Last synced (app fetch): ${new Date(data.fetchedAt).toLocaleString()}. Snapshots 30 minutes old refresh when you return to a tab; Refresh data fetches again now.`;
    notice((state.filters.customer_id ? `${sourceNotice} Showing customer ID ${state.filters.customer_id}; clear filters to see all customers.` : sourceNotice) + freshness);
    renderChart(data);
    renderList();
  } catch (error) {
    if (version !== state.listVersion) return;
    if (refreshingSnapshot) {
      $("source").className = "source disconnected";
      $("source").textContent = "●  Refresh failed · snapshot";
      notice(`Refresh failed: ${text(error.message)}. Showing the previous snapshot from ${new Date(snapshot.fetchedAt).toLocaleString()}; it may be outdated.`, true);
      $("previous").disabled = state.page === 0;
      $("next").disabled = (state.page + 1) * snapshot.page_size >= snapshot.total || state.page >= 400;
      return;
    }
    state.data = null;
    state.dataKey = null;
    state.selected = null;
    $("source").className = "source disconnected";
    $("source").textContent = "●  Data unavailable";
    for (const id of ["chart", "secondary-chart", "trend-chart", "heatmap-chart"]) $(id).replaceChildren(el("p", "chart-empty", "Summary unavailable."));
    $("total-count").textContent = "—";
    notice(text(error.message, "Unable to load data. Check the server and retry."), true);
    renderList();
  } finally {
    if (version === state.listVersion) $("refresh").disabled = false;
  }
}

function updateSourceButtons() {
  for (const source of ["trino", "sample"]) {
    $(`source-${source}`).setAttribute("aria-pressed", String((state.source || "trino") === source));
  }
}

for (const source of ["trino", "sample"]) {
  $(`source-${source}`).addEventListener("click", () => {
    if (state.source === source) return;
    state.source = source;
    state.page = 0;
    updateSourceButtons();
    saveLocation();
    if (state.view === "awc") {
      $("source").className = "source";
      $("source").textContent = source === "sample" ? "●  Sample demo" : "●  Live checks";
      loadAWC();
    } else if (state.view === "home") showSelectedSource();
    else load();
  });
}
setupCreatorCredit(document.querySelector(".creator-credit"));
document.querySelectorAll(".nav-item").forEach((button) => button.addEventListener("click", () => navigate(button.dataset.workflow)));
document.querySelectorAll("[data-tab]").forEach((link) => link.addEventListener("click", (event) => {
  if (event.button || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
  event.preventDefault();
  navigate(link.dataset.tab);
  $("main-content").focus({preventScroll: true});
  window.scrollTo(0, 0);
}));
window.addEventListener("popstate", () => {
  // In-page anchors also fire popstate; leave the current tab and its filters alone.
  if (tabFromURL() !== currentTab()) switchWorkflow(tabFromURL());
  saveLocation();
});
$("sidebar-toggle").addEventListener("click", () => {
  const collapsed = document.querySelector(".shell").classList.toggle("sidebar-collapsed");
  const button = $("sidebar-toggle");
  button.setAttribute("aria-expanded", String(!collapsed));
  button.setAttribute("aria-label", collapsed ? "Expand navigation" : "Collapse navigation");
  button.title = collapsed ? "Expand navigation" : "Collapse navigation";
  button.textContent = collapsed ? "›" : "‹";
});
$("filters").addEventListener("submit", (event) => {
  event.preventDefault();
  state.filters = Object.fromEntries([["q", $("filter-search").value.trim()], ["branch", $("filter-branch").value], ["status", $("filter-status").value.trim()], ["from", $("filter-from").value], ["to", $("filter-to").value]].filter(([, value]) => value));
  state.page = 0;
  load();
});
$("filters").addEventListener("reset", () => { state.filters = {}; state.page = 0; load(); });
$("previous").addEventListener("click", () => { if (state.page > 0) { state.page--; load(); } });
$("next").addEventListener("click", () => { state.page++; load(); });
$("refresh").addEventListener("click", () => {
  invalidateWorkflowCache();
  load();
});
$("awc-refresh").addEventListener("click", loadAWC);
document.addEventListener("visibilitychange", () => {
  if (document.hidden) return;
  if (state.view === "awc") {
    if (state.awcFetchedAt !== null && isStale(state.awcFetchedAt) && !$("awc-refresh").disabled) loadAWC({preserve: true});
  } else if (state.view === "workflow" && state.data && isStale(state.data.fetchedAt) && !$("refresh").disabled) {
    load({activate: true});
  }
});
for (const id of ["share-view", "category-view", "activity-view", "comparison-view"]) {
  $(id).addEventListener("change", () => { if (state.data) renderChart(state.data); });
}
const savedSource = new URLSearchParams(location.search).get("source");
if (savedSource === "sample" || savedSource === "trino") state.source = savedSource;
updateSourceButtons();
// No tab is set up yet, so a start on AWC still configures the first data tab opened later.
state.workflow = null;
switchWorkflow(tabFromURL());
saveLocation();
