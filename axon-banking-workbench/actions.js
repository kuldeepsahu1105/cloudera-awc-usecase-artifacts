const OUTCOMES = {accepted: "Accepted", rejected: "Rejected", unknown: "Outcome unknown"};

function actionField(label, control) {
  const wrap = el("label", "awc-field");
  wrap.append(el("span", "", label), control);
  return wrap;
}

function choice(options) {
  const select = el("select");
  for (const [value, label] of options) {
    const option = el("option", "", label);
    option.value = value;
    select.append(option);
  }
  return select;
}

async function postAction(path, body) {
  const response = await fetch(path, {
    method: "POST",
    cache: "no-store",
    headers: {"Content-Type": "application/json", "X-Axon-Action": "1", "X-Axon-Operator-Key": $("action-key").value},
    body: JSON.stringify(body),
  });
  const payload = await readJSON(response);
  if (!response.ok) throw new Error(payload.error || "The request failed.");
  return payload;
}

function actionForm(action, info) {
  const form = el("form", "awc-action-form");
  const inputs = {};
  if (action.id === "note") {
    inputs.target = el("input");
    inputs.target.inputMode = "numeric";
    inputs.target.required = true;
    inputs.status = choice(info.note_statuses.map((status) => [status, status]));
    inputs.note = el("textarea");
    inputs.note.maxLength = info.note_limit;
    inputs.note.rows = 2;
    form.append(actionField("Feedback ID", inputs.target), actionField("App status", inputs.status), actionField("Note", inputs.note));
  } else {
    inputs.target = choice(action.targets.map((target) => [target, target]));
    const label = {cde: "Job", airflow: "DAG", dataflow: "Process group ID"}[action.id];
    form.append(actionField(label, inputs.target));
    if (action.id === "dataflow") {
      inputs.state = choice([["STOPPED", "Stop"], ["RUNNING", "Start"]]);
      form.append(actionField("Change", inputs.state));
    }
  }
  const review = el("button", "refresh", "Review");
  review.type = "submit";
  const panel = el("div", "awc-review");
  panel.setAttribute("role", "status");
  let version = 0;
  const discard = () => { version++; panel.replaceChildren(); };
  form.addEventListener("input", discard);
  form.addEventListener("submit", async (event) => {
    event.preventDefault();
    discard();
    const current = version;
    const params = {action: action.id};
    for (const [name, input] of Object.entries(inputs)) params[name] = input.value;
    review.disabled = true;
    panel.replaceChildren(el("p", "", "Reading the target…"));
    try {
      const plan = await postAction("/api/actions/preview", params);
      if (current === version) showReview(panel, plan);
    } catch (error) {
      if (current === version) panel.replaceChildren(el("p", "awc-outcome rejected", error.message));
    } finally {
      review.disabled = false;
    }
  });
  form.append(review, panel);
  return form;
}

function showReview(panel, plan) {
  const confirm = el("button", "awc-confirm", "Confirm and run on live AWC");
  confirm.type = "button";
  const cancel = el("button", "refresh", "Cancel");
  cancel.type = "button";
  cancel.addEventListener("click", () => panel.replaceChildren());
  confirm.addEventListener("click", async () => {
    confirm.disabled = true;
    cancel.disabled = true;
    try {
      const result = await postAction("/api/actions/execute", {confirmation: plan.confirmation, operator: $("action-operator").value});
      panel.replaceChildren(el("p", `awc-outcome ${result.outcome}`, `${OUTCOMES[result.outcome]}: ${result.message} Audit ID ${result.request_id}.`));
    } catch (error) {
      // A lost response does not show whether the server ran the action.
      const message = error instanceof TypeError
        ? "Outcome unknown: the app server did not answer. Check the target service and the audit log before retrying."
        : error.message;
      panel.replaceChildren(el("p", "awc-outcome rejected", message));
    }
  });
  const box = el("div", "awc-review-box");
  box.append(el("h5", "", plan.target), el("p", "", plan.effect));
  for (const detail of plan.details) box.append(el("p", "awc-review-detail", detail));
  if (plan.history.length) {
    const history = el("ul");
    for (const entry of plan.history) history.append(el("li", "", entry));
    box.append(el("p", "awc-review-detail", "Earlier app notes:"), history);
  }
  box.append(el("p", "awc-review-detail", `Confirm within ${Math.round(plan.expires_seconds / 60)} minutes.`), confirm, cancel);
  panel.replaceChildren(box);
}

async function loadActions() {
  const list = $("action-list");
  try {
    const response = await fetch("/api/actions", {cache: "no-store"});
    const info = await readJSON(response);
    if (!response.ok || !Array.isArray(info.actions)) throw new Error(info.error || "Unable to read action settings.");
    $("action-identity").hidden = !info.actions.some((action) => action.enabled);
    list.replaceChildren();
    for (const action of info.actions) {
      const row = el("article", "awc-service");
      const top = el("div", "awc-service-top");
      top.append(el("h4", "", action.name), el("span", `awc-status ${action.enabled ? "verified" : ""}`, action.enabled ? "Enabled" : "Off"));
      row.append(top);
      if (action.enabled) {
        row.append(actionForm(action, info));
      } else {
        const details = el("details", "awc-resources");
        const problems = el("ul");
        for (const problem of action.problems) problems.append(el("li", "", problem));
        details.append(el("summary", "", `What's needed (${action.problems.length})`), problems);
        row.append(details);
      }
      list.append(row);
    }
  } catch (error) {
    $("action-identity").hidden = true;
    list.replaceChildren(el("p", "awc-notice", `Actions unavailable: ${error.message}`));
  }
}

loadActions();
