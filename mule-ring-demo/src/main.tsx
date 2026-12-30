import React, { useCallback, useEffect, useMemo, useState } from "react";
import { createRoot } from "react-dom/client";
import {
  Activity,
  ArrowRight,
  BookOpen,
  Check,
  CheckCircle2,
  CircleAlert,
  Database,
  FileCheck2,
  GitFork,
  LayoutDashboard,
  LockKeyhole,
  Network,
  PanelLeftClose,
  PanelLeftOpen,
  Play,
  Radio,
  RefreshCw,
  Search,
  Send,
  Server,
  ShieldCheck,
  SlidersHorizontal,
  Sparkles,
} from "lucide-react";
import type {
  Alert,
  Case,
  GraphResult,
  Payment,
  Service,
  State,
} from "./types";
import { PaymentsTable, money } from "./PaymentsTable";
import { Graph } from "./Graph";
import "./styles.css";

const empty: State = {
  payments: [],
  alerts: [],
  cases: [],
  published: [],
  reviewer: "",
};
type Tab = "overview" | "payments" | "cases" | "connections";
const serviceIcons = [Radio, Activity, Database, Server, Network, Sparkles];

function App() {
  const [tab, setTab] = useState<Tab>("overview");
  const [state, setState] = useState<State>(empty);
  const [services, setServices] = useState<Service[]>([]);
  const [preview, setPreview] = useState<Payment[]>([]);
  const [source, setSource] = useState<"staged" | "stream">("staged");
  const [error, setError] = useState("");
  const [notice, setNotice] = useState("");
  const [busy, setBusy] = useState("");
  const [checked, setChecked] = useState("");
  const [alertId, setAlertId] = useState("");
  const [token, setToken] = useState("");
  const [tokenInput, setTokenInput] = useState("");
  const [activeCase, setActiveCase] = useState("");
  const [note, setNote] = useState("");
  const [graph, setGraph] = useState<GraphResult>();
  const [graphPayments, setGraphPayments] = useState<Payment[]>([]);
  const [guide, setGuide] = useState("");
  const [sidebarCollapsed, setSidebarCollapsed] = useState(
    () => window.matchMedia("(max-width: 900px)").matches,
  );
  useEffect(() => {
    const query = window.matchMedia("(max-width: 900px)");
    const change = () => setSidebarCollapsed(query.matches);
    query.addEventListener("change", change);
    return () => query.removeEventListener("change", change);
  }, []);

  const api = useCallback(
    async <T,>(url: string, body?: unknown): Promise<T> => {
      const response = await fetch(`/api${url}`, {
        method: body === undefined ? "GET" : "POST",
        headers: {
          ...(body === undefined ? {} : { "Content-Type": "application/json" }),
          ...(token ? { Authorization: `Bearer ${token}` } : {}),
        },
        ...(body === undefined ? {} : { body: JSON.stringify(body) }),
      });
      const result = await response.json();
      if (!response.ok)
        throw new Error(result.error || `Request failed (${response.status}).`);
      return result as T;
    },
    [token],
  );
  const refresh = useCallback(async () => {
    const result = await api<State>("/state");
    setState(result);
  }, [api]);
  useEffect(() => {
    let active = true;
    const load = async () => {
      try {
        const result = await api<State>("/state");
        if (active) setState(result);
      } catch (problem) {
        if (active)
          setError(
            problem instanceof Error
              ? problem.message
              : "Unable to load payment state.",
          );
      }
    };
    void load();
    const timer = setInterval(() => {
      void load();
    }, 5000);
    return () => {
      active = false;
      clearInterval(timer);
    };
  }, [api]);
  useEffect(() => {
    let active = true;
    api<{ checked_at: string; services: Service[] }>("/health")
      .then((result) => {
        if (active) {
          setServices(result.services);
          setChecked(result.checked_at);
        }
      })
      .catch((problem) => {
        if (active) setError(problem.message);
      });
    return () => {
      active = false;
    };
  }, [api]);
  async function action(name: string, fn: () => Promise<void>) {
    setBusy(name);
    setError("");
    setNotice("");
    try {
      await fn();
    } catch (problem) {
      setError(problem instanceof Error ? problem.message : "Request failed.");
    } finally {
      setBusy("");
    }
  }
  const generate = () =>
    action("generate", async () => {
      const result = await api<{ payments: Payment[] }>(
        "/payments/preview",
        {},
      );
      setPreview(result.payments);
      setSource("staged");
      setGraph(undefined);
      setGraphPayments(result.payments);
      const analysis = await api<GraphResult>("/graph/preview", {
        payments: result.payments,
        account_id: "SYN-A100",
      });
      setGraph(analysis);
      setNotice(
        `24 synthetic payments staged. ${analysis.cycles.length} structural cycles found by the ${analysis.provider} graph provider. Nothing sent to AWC.`,
      );
    });
  const openGuide = () =>
    action("guide", async () => {
      const result = await api<{ markdown: string }>("/guide");
      setGuide(result.markdown);
      setTab("connections");
    });
  const publish = () =>
    action("publish", async () => {
      const result = await api<{ accepted: number }>("/payments/publish", {
        payments: preview,
      });
      setNotice(
        `${result.accepted} payments acknowledged by Kafka. Waiting for the actual consumer and Flink alerts.`,
      );
      setSource("stream");
      await refresh();
    });
  const checkHealth = () =>
    action("health", async () => {
      const result = await api<{ checked_at: string; services: Service[] }>(
        "/health",
      );
      setServices(result.services);
      setChecked(result.checked_at);
      await refresh();
    });
  const selectedAlert =
    state.alerts.find((alert) => alert.alert_id === alertId) || state.alerts[0];
  const enrich = () =>
    action("graph", async () => {
      if (!selectedAlert) return;
      const result = await api<{ graph: GraphResult; payments: Payment[] }>(
        `/alerts/${encodeURIComponent(selectedAlert.alert_id)}/graph`,
      );
      setGraph(result.graph);
      setGraphPayments(result.payments);
      setNotice(
        `Graph enrichment complete for ${selectedAlert.account_id}. Provider: ${result.graph.provider}; ${result.graph.cycles.length} bounded cycles. Case drafting re-runs this core step.`,
      );
    });
  const draft = () =>
    action("draft", async () => {
      if (!selectedAlert) return;
      const result = await api<Case>("/cases/draft", {
        alert_id: selectedAlert.alert_id,
      });
      setActiveCase(result.case_id);
      setTab("cases");
      setNotice(
        "Agent draft saved with its Lakehouse evidence and Harmony metadata. Human review is required.",
      );
      await refresh();
    });
  const caseFile =
    state.cases.find((item) => item.case_id === activeCase) || state.cases[0];
  const displayed = source === "staged" ? preview : state.payments;
  const connected = services.filter((service) =>
    ["verified", "connected"].includes(service.state),
  ).length;
  const streamsConnected = services.some(
    (service) => service.id === "streams" && service.state === "connected",
  );
  const channels = ["mobile", "web", "branch"];
  const maxAmount = Math.max(
    1,
    ...channels.map((channel) =>
      displayed
        .filter((payment) => payment.channel === channel)
        .reduce((sum, payment) => sum + payment.amount, 0),
    ),
  );
  const publishDisabled =
    !preview.length ||
    !!busy ||
    !streamsConnected ||
    preview.some((payment) => state.published.includes(payment.event_id));
  const counts = useMemo(() => {
    const times = displayed.map((payment) => Date.parse(payment.event_time));
    const start = Math.min(...times),
      end = Math.max(...times);
    const buckets: number[] = Array(8).fill(0);
    for (const time of times)
      buckets[
        Math.min(
          7,
          Math.floor(((time - start) / Math.max(1, end - start + 1)) * 8),
        )
      ]++;
    return buckets;
  }, [displayed]);

  return (
    <div className={`app-shell${sidebarCollapsed ? " sidebar-collapsed" : ""}`}>
      <aside className="sidebar" id="investigation-sidebar">
        <a
          href="#"
          className="brand"
          aria-label="Project Axon detection overview"
          onClick={(event) => {
            event.preventDefault();
            setTab("overview");
          }}
        >
          <span className="brand-mark">
            <GitFork size={24} />
          </span>
          <span>
            Project <strong>Axon</strong>
            <small>AWC INTELLIGENCE</small>
          </span>
        </a>
        <button
          className="sidebar-toggle"
          aria-label={
            sidebarCollapsed ? "Expand left pane" : "Collapse left pane"
          }
          title={sidebarCollapsed ? "Expand left pane" : "Collapse left pane"}
          aria-expanded={!sidebarCollapsed}
          aria-controls="investigation-sidebar"
          onClick={() => setSidebarCollapsed((value) => !value)}
        >
          {sidebarCollapsed ? (
            <PanelLeftOpen size={18} />
          ) : (
            <PanelLeftClose size={18} />
          )}
          <span>Collapse pane</span>
        </button>
        <div className="workspace-label">INVESTIGATION WORKSPACE</div>
        <nav aria-label="Main navigation">
          {(
            [
              {
                id: "overview",
                icon: LayoutDashboard,
                text: "Detection overview",
              },
              { id: "payments", icon: Activity, text: "Payment events" },
              { id: "cases", icon: FileCheck2, text: "Investigator cases" },
              {
                id: "connections",
                icon: SlidersHorizontal,
                text: "AWC connections",
              },
            ] as const
          ).map((item) => (
            <button
              key={item.id}
              title={item.text}
              aria-current={tab === item.id ? "page" : undefined}
              onClick={() => setTab(item.id)}
              className={tab === item.id ? "nav-item active" : "nav-item"}
            >
              <item.icon size={18} />
              {item.text}
              {item.id === "cases" && (
                <span className="nav-count">{state.cases.length}</span>
              )}
            </button>
          ))}
        </nav>
        <div className="sidebar-pipeline">
          <span className="workspace-label">YOUR EVIDENCE PATH</span>
          <p>
            <Radio size={14} />
            Payments stream
          </p>
          <div />
          <p>
            <Activity size={14} />
            Pattern detection
          </p>
          <div />
          <p>
            <Network size={14} />
            Linked accounts
          </p>
          <div />
          <p>
            <ShieldCheck size={14} />
            Human decision
          </p>
        </div>
        <a
          href="/api/guide"
          className="guide-link"
          onClick={(event) => {
            event.preventDefault();
            void openGuide();
          }}
        >
          <BookOpen size={17} />
          <span>
            Setup & integration guide<small>docs/AWC_SETUP.md</small>
          </span>
          <ArrowRight size={15} />
        </a>
        <div className="reviewer">
          <span className="avatar">IN</span>
          <span>
            Investigator<small>{state.reviewer || "Not authenticated"}</small>
          </span>
          <LockKeyhole size={15} />
        </div>
      </aside>
      <main>
        <header className="topbar">
          <div className="breadcrumbs">
            Financial crime analytics<span>/</span>
            <strong>Mule-account detection</strong>
          </div>
          <span className="environment">
            <span className="status-dot" />
            Synthetic payments only
          </span>
        </header>
        <div className="main-content">
          <div className="page-heading">
            <div>
              <h1>
                {tab === "overview"
                  ? "Mule ring intelligence"
                  : tab === "payments"
                    ? "Payment events"
                    : tab === "cases"
                      ? "Investigator case files"
                      : "AWC connections"}
              </h1>
              <p>
                {tab === "overview"
                  ? "Follow the money. Connect the accounts. Keep the decision human."
                  : tab === "payments"
                    ? "Explore event records without changing the underlying payment data."
                    : tab === "cases"
                      ? "Evidence-grounded drafts, with an explicit human approval step."
                      : "Configuration is not connectivity. Verify each part of the evidence path."}
              </p>
            </div>
            <button
              className="secondary-button"
              disabled={!!busy}
              onClick={checkHealth}
            >
              <RefreshCw
                size={15}
                className={busy === "health" ? "spinning" : ""}
              />
              Refresh connections
            </button>
          </div>
          {error && (
            <div className="message error" role="alert">
              <CircleAlert size={18} />
              <span>{error}</span>
              <button aria-label="Dismiss error" onClick={() => setError("")}>
                ×
              </button>
            </div>
          )}
          {notice && (
            <div className="message success" role="status">
              <CheckCircle2 size={18} />
              <span>{notice}</span>
              <button
                aria-label="Dismiss notification"
                onClick={() => setNotice("")}
              >
                ×
              </button>
            </div>
          )}
          <div className="integration-banner">
            <CircleAlert size={18} />
            <div>
              <strong>
                {connected === 4
                  ? "Core data service checks passed"
                  : "Live integration is not yet verified"}
              </strong>
              <span>
                {connected}/4 data services connected or verified. Agent
                invocation is verified only by a saved draft. PuppyGraph is an
                authorized dummy.
              </span>
            </div>
            <button onClick={() => setTab("connections")}>
              View setup <ArrowRight size={15} />
            </button>
          </div>

          {(tab === "overview" || tab === "payments") && (
            <>
              <div className="metrics-strip">
                <div>
                  <span>Streamed payments</span>
                  <strong>{state.payments.length.toLocaleString()}</strong>
                  <small>
                    <Radio size={12} />
                    Kafka-consumed records
                  </small>
                </div>
                <div>
                  <span>Flagged patterns</span>
                  <strong>{state.alerts.length}</strong>
                  <small>From Streaming Analytics</small>
                </div>
                <div>
                  <span>Under investigation</span>
                  <strong>
                    {
                      state.cases.filter((item) => item.status === "draft")
                        .length
                    }
                  </strong>
                  <small>Awaiting human approval</small>
                </div>
                <div>
                  <span>Approved cases</span>
                  <strong>
                    {
                      state.cases.filter((item) => item.status === "approved")
                        .length
                    }
                  </strong>
                  <small>
                    <ShieldCheck size={12} />
                    Decision recorded
                  </small>
                </div>
              </div>
              <div className="data-controls">
                <div>
                  <h2>Payment activity</h2>
                  <p>
                    {source === "staged"
                      ? "Unsent synthetic staging · not a live AWC stream"
                      : "Kafka-consumed synthetic events · most recent 5,000 retained"}
                  </p>
                </div>
                <div className="actions">
                  <div className="segmented" aria-label="Payment data source">
                    <button
                      aria-pressed={source === "staged"}
                      onClick={() => setSource("staged")}
                    >
                      Staged example
                    </button>
                    <button
                      aria-pressed={source === "stream"}
                      onClick={() => setSource("stream")}
                    >
                      AWC stream
                    </button>
                  </div>
                  <button
                    className="secondary-button"
                    disabled={!!busy}
                    onClick={generate}
                  >
                    <Play size={14} />
                    {busy === "generate" ? "Generating..." : "Generate batch"}
                  </button>
                  <button
                    className="primary-button"
                    disabled={publishDisabled}
                    title={
                      !streamsConnected
                        ? "Configure Streams Messaging before publishing."
                        : "Publish the full synthetic batch, unaffected by table filters."
                    }
                    onClick={publish}
                  >
                    <Send size={14} />
                    {busy === "publish" ? "Publishing..." : "Publish to AWC"}
                  </button>
                </div>
              </div>
              {tab === "overview" && (
                <div className="analytics-grid">
                  <Graph payments={graphPayments} result={graph} />
                  <div className="charts-column">
                    <section className="panel distribution">
                      <div className="section-heading">
                        <div>
                          <h2>Volume by channel</h2>
                          <p>
                            {source === "staged"
                              ? "Staged example"
                              : "Consumed events"}{" "}
                            · USD
                          </p>
                        </div>
                        <span className="chart-total">
                          {money(
                            displayed.reduce(
                              (sum, payment) => sum + payment.amount,
                              0,
                            ),
                          )}
                        </span>
                      </div>
                      <div
                        className="bar-chart"
                        role="img"
                        aria-label={`Payment volume by channel. ${channels.map((channel) => `${channel}: ${money(displayed.filter((payment) => payment.channel === channel).reduce((sum, payment) => sum + payment.amount, 0))}`).join(". ")}`}
                      >
                        {channels.map((channel) => {
                          const amount = displayed
                            .filter((payment) => payment.channel === channel)
                            .reduce((sum, payment) => sum + payment.amount, 0);
                          return (
                            <div className="bar-row" key={channel}>
                              <div>
                                <span>{channel}</span>
                                <strong>{money(amount)}</strong>
                              </div>
                              <div className="bar-track">
                                <span
                                  style={{
                                    width: `${(amount / maxAmount) * 100}%`,
                                  }}
                                />
                              </div>
                            </div>
                          );
                        })}
                      </div>
                    </section>
                    <section className="panel activity-chart">
                      <div className="section-heading">
                        <div>
                          <h2>Payment distribution</h2>
                          <p>8 equal time intervals across displayed events</p>
                        </div>
                        <Activity size={18} />
                      </div>
                      <div
                        className="histogram"
                        role="img"
                        aria-label={`Payment counts in successive intervals: ${counts.join(", ")}`}
                      >
                        {counts.map((count, index) => (
                          <div key={index}>
                            <span className="histogram-value">{count}</span>
                            <div
                              style={{
                                height: `${(count / Math.max(1, ...counts)) * 62}px`,
                              }}
                            />
                            <small>{index + 1}</small>
                          </div>
                        ))}
                      </div>
                      <div className="chart-note">
                        Observed event window · no simulated live traffic
                      </div>
                    </section>
                  </div>
                </div>
              )}
              <PaymentsTable
                key={source}
                rows={displayed}
                title={
                  source === "staged"
                    ? "Synthetic payment staging"
                    : "Streamed payment events"
                }
                source={
                  source === "staged"
                    ? "Generate a batch to explore controls. Publishing sends the whole batch, not selected rows."
                    : "Search, filter, sort and select affect this table view only."
                }
              />
              {tab === "overview" && (
                <section className="panel alerts-panel">
                  <div className="section-heading">
                    <div>
                      <h2>Detection queue</h2>
                      <p>Screening signals are not proof of a mule ring.</p>
                    </div>
                    <span className="badge">{state.alerts.length} alerts</span>
                  </div>
                  {state.alerts.length ? (
                    <>
                      <div className="alert-list">
                        {state.alerts.map((alert: Alert) => (
                          <label className="alert-item" key={alert.alert_id}>
                            <input
                              type="radio"
                              name="alert"
                              checked={
                                selectedAlert?.alert_id === alert.alert_id
                              }
                              onChange={() => setAlertId(alert.alert_id)}
                            />
                            <span className="badge amber">
                              {alert.severity}
                            </span>
                            <strong>{alert.rule.replace("_", " ")}</strong>
                            <span>{alert.account_id}</span>
                            <span>
                              {alert.counterparty_count} counterparties ·{" "}
                              {money(alert.total_amount)}
                            </span>
                          </label>
                        ))}
                      </div>
                      <div className="queue-footer">
                        <span>
                          Draft path: Lakehouse + Harmony → core graph
                          enrichment → Agent Studio.
                        </span>
                        <div className="actions">
                          <button
                            className="secondary-button"
                            disabled={!!busy}
                            onClick={enrich}
                          >
                            <Network size={15} />
                            {busy === "graph"
                              ? "Querying graph..."
                              : "Analyze linked accounts"}
                          </button>
                          <button
                            className="primary-button"
                            disabled={!!busy}
                            onClick={draft}
                          >
                            <Sparkles size={15} />
                            {busy === "draft"
                              ? "Drafting case..."
                              : "Draft selected case"}
                          </button>
                        </div>
                      </div>
                    </>
                  ) : (
                    <div className="empty-inline">
                      <ShieldCheck size={25} />
                      <div>
                        <h3>No stream alerts received</h3>
                        <p>
                          Connect Kafka and submit the Flink detection job.
                          Staged examples do not create fake alerts.
                        </p>
                      </div>
                    </div>
                  )}
                </section>
              )}
            </>
          )}

          {tab === "cases" && (
            <div className="case-layout">
              <section className="panel case-list">
                <div className="section-heading">
                  <h2>Case queue</h2>
                  <span className="badge">{state.cases.length}</span>
                </div>
                {state.cases.map((item) => (
                  <button
                    className={`case-link ${caseFile?.case_id === item.case_id ? "active-case" : ""}`}
                    key={item.case_id}
                    onClick={() => {
                      setActiveCase(item.case_id);
                      setNote("");
                    }}
                  >
                    <span>{item.evidence.alert.account_id}</span>
                    <span
                      className={`badge ${item.status === "approved" ? "green" : "amber"}`}
                    >
                      {item.status}
                    </span>
                    <small>{new Date(item.created_at).toLocaleString()}</small>
                  </button>
                ))}
                {!state.cases.length && (
                  <div className="empty-state">
                    <FileCheck2 size={30} />
                    <h3>No cases yet</h3>
                    <p>
                      Choose an actual stream alert in Detection overview, then
                      request an Agent Studio draft.
                    </p>
                    <button
                      className="secondary-button"
                      onClick={() => setTab("overview")}
                    >
                      Open detection queue
                    </button>
                  </div>
                )}
              </section>
              <section className="panel case-document">
                {caseFile ? (
                  <>
                    <div className="section-heading">
                      <div>
                        <h2>Investigation brief</h2>
                        <p>{caseFile.case_id}</p>
                      </div>
                      <span
                        className={`badge ${caseFile.status === "approved" ? "green" : "amber"}`}
                      >
                        {caseFile.status === "approved"
                          ? "Approved by investigator"
                          : "Human review required"}
                      </span>
                    </div>
                    <div className="case-provenance">
                      <span>
                        <Database size={15} />
                        {caseFile.evidence.payments.length} governed evidence
                        records
                      </span>
                      <span>
                        <Sparkles size={15} />
                        {caseFile.model}
                      </span>
                    </div>
                    <p className="case-narrative">{caseFile.narrative}</p>
                    <details>
                      <summary>Inspect evidence & provenance</summary>
                      <p>Owner: {caseFile.evidence.governance.owner}</p>
                      <p>
                        Table: {caseFile.evidence.governance.qualified_name}
                      </p>
                      <p>Invocation: {caseFile.invocation_id}</p>
                      <pre>{JSON.stringify(caseFile.evidence, null, 2)}</pre>
                    </details>
                    {caseFile.approval ? (
                      <div className="approval-record">
                        <CheckCircle2 size={21} />
                        <div>
                          <strong>{caseFile.approval.reviewer}</strong>
                          <p>{caseFile.approval.note}</p>
                          <small>
                            {new Date(caseFile.approval.at).toLocaleString()}
                          </small>
                        </div>
                      </div>
                    ) : (
                      <div className="approval-form">
                        <h3>Investigator decision</h3>
                        <p>
                          This records approval of an investigation brief, not a
                          finding of guilt or an automated account restriction.
                        </p>
                        <label htmlFor="approval-note">
                          Review rationale (at least 10 characters)
                        </label>
                        <textarea
                          id="approval-note"
                          value={note}
                          onChange={(event) => setNote(event.target.value)}
                          placeholder="Record the evidence you reviewed and the reason for approval."
                        />
                        <button
                          className="primary-button"
                          disabled={note.trim().length < 10 || !!busy}
                          onClick={() =>
                            action("approve", async () => {
                              await api(`/cases/${caseFile.case_id}/approve`, {
                                note,
                              });
                              setNotice(
                                "Investigator approval saved to the local audit record.",
                              );
                              setNote("");
                              await refresh();
                            })
                          }
                        >
                          <Check size={16} />
                          Approve investigation brief
                        </button>
                      </div>
                    )}
                  </>
                ) : (
                  <div className="empty-state document-empty">
                    <FileCheck2 size={46} />
                    <h2>The evidence comes first.</h2>
                    <p>
                      Agent drafts are generated only after the app retrieves
                      payment evidence and governed metadata. There is no sample
                      AI response.
                    </p>
                  </div>
                )}
              </section>
            </div>
          )}

          {tab === "connections" && (
            <>
              <section className="panel connections-panel">
                <div className="section-heading">
                  <div>
                    <h2>Service readiness</h2>
                    <p>
                      {checked
                        ? `Last checked ${new Date(checked).toLocaleString()}`
                        : "Checking configured services..."}
                    </p>
                  </div>
                  <span className="badge">Server-side credentials</span>
                </div>
                <div className="service-list">
                  {services.map((service, index) => {
                    const Icon = serviceIcons[index] || Server;
                    return (
                      <div className="service-row" key={service.id}>
                        <span className="service-icon">
                          <Icon size={20} />
                        </span>
                        <div>
                          <h3>{service.name}</h3>
                          <p>{service.detail}</p>
                        </div>
                        <span
                          className={`badge ${["verified", "connected"].includes(service.state) ? "green" : service.state === "dummy" ? "amber" : ""}`}
                        >
                          {service.state}
                        </span>
                      </div>
                    );
                  })}
                </div>
              </section>
              <div className="setup-grid">
                <section className="panel setup-panel">
                  <h2>Connect this browser session</h2>
                  <p>
                    For a remote deployment protected by APP_API_TOKEN. This
                    token is kept in memory only, never local storage. AWC
                    credentials stay on the server.
                  </p>
                  <form
                    onSubmit={(event) => {
                      event.preventDefault();
                      setToken(tokenInput);
                      setTokenInput("");
                      setNotice("App session token applied.");
                    }}
                  >
                    <label htmlFor="session-token">App access token</label>
                    <input
                      id="session-token"
                      type="password"
                      autoComplete="off"
                      value={tokenInput}
                      onChange={(event) => setTokenInput(event.target.value)}
                    />
                    <button className="secondary-button" type="submit">
                      <LockKeyhole size={15} />
                      Apply session token
                    </button>
                  </form>
                </section>
                <section className="panel setup-panel">
                  <h2>Integration runbook</h2>
                  <p>
                    The repository includes service provisioning, topic and
                    Flink SQL setup, Lakehouse tables, governance and agent
                    adapter contracts, and startup steps.
                  </p>
                  <code>mule-ring-demo/docs/AWC_SETUP.md</code>
                  <ol>
                    <li>Provision and verify AWC services.</li>
                    <li>Apply Kafka, Flink and Lakehouse artifacts.</li>
                    <li>
                      Set server credentials in <code>.env</code>.
                    </li>
                    <li>Generate, publish, inspect and approve.</li>
                  </ol>
                  <p>
                    <strong>No browser-only live claim.</strong> A deployed
                    experience or a successful SSO redirect does not prove a
                    working integration.
                  </p>
                </section>
              </div>
            </>
          )}
          {tab === "connections" && (
            <section className="runbook">
              <button
                className="secondary-button"
                disabled={!!busy}
                onClick={openGuide}
              >
                <BookOpen size={15} />
                {busy === "guide"
                  ? "Loading guide..."
                  : "Read complete CSA / CSM setup runbook"}
              </button>
              {guide && (
                <details open>
                  <summary>AWC setup, engine integration and run steps</summary>
                  <pre>{guide}</pre>
                </details>
              )}
            </section>
          )}
          <footer className="page-footer">
            <span>Project Axon · Use case 02</span>
            <span>Synthetic banking data · Human-in-the-loop review</span>
          </footer>
        </div>
      </main>
    </div>
  );
}

createRoot(document.getElementById("root")!).render(
  <React.StrictMode>
    <App />
  </React.StrictMode>,
);
