import React, {
  useCallback,
  useEffect,
  useMemo,
  useRef,
  useState,
} from "react";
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
  House,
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
import {
  AwcCatalog,
  AwcUseCases,
  ServiceAction,
  ServiceBadge,
  StatusLegend,
} from "./AwcCatalog";
import { Graph } from "./Graph";
import { Home } from "./Home";
import { AccountInsights } from "./AccountInsights";
import { Runbook } from "./Runbook";
import { downloadText } from "./download";
import { Tooltip } from "./Tooltip";
import { paymentAnalytics } from "./analytics";
import { ChannelShare, ChartOptions, PaymentTrends } from "./PaymentTrends";
import "./styles.css";
import Markdown from "react-markdown";
import remarkGfm from "remark-gfm";

const empty: State = {
  payments: [],
  alerts: [],
  cases: [],
  published: [],
  reviewer: "",
};
type Tab = "home" | "overview" | "payments" | "cases" | "connections";
const pageTitles: Record<Tab, string> = {
  home: "Home",
  overview: "Detection overview",
  payments: "Payment events",
  cases: "Investigator case files",
  connections: "AWC services",
};
const tabKey = "axon-mule-tab";
function storedTab(): Tab {
  try {
    const value = sessionStorage.getItem(tabKey);
    if (value && Object.hasOwn(pageTitles, value)) return value as Tab;
  } catch {
    // Blocked storage falls through to the default.
  }
  return "home";
}
const serviceIcons = [
  Radio,
  Activity,
  Database,
  Server,
  Network,
  Sparkles,
  Sparkles,
];

function App() {
  const [tab, setTab] = useState<Tab>(storedTab);
  useEffect(() => {
    document.title = `${pageTitles[tab]} | Project Axon`;
    try {
      sessionStorage.setItem(tabKey, tab);
    } catch {
      // Storage can be blocked; the app then opens on Home.
    }
  }, [tab]);
  const [mode, setMode] = useState<"live" | "sample" | null>(null);
  const [state, setState] = useState<State>(empty);
  const sample = (mode || state.data_mode || "live") === "sample";
  const [shareView, setShareView] = useState<"donut" | "pie">("donut");
  const [volumeView, setVolumeView] = useState<"line" | "area" | "column">(
    "line",
  );
  const [activityView, setActivityView] = useState<
    "heatmap" | "stacked" | "table"
  >("heatmap");
  const [services, setServices] = useState<Service[]>([]);
  const [links, setLinks] = useState<Record<string, string>>({});
  const [preview, setPreview] = useState<Payment[]>([]);
  const [source, setSource] = useState<"staged" | "stream">("stream");
  const [error, setError] = useState("");
  const [notice, setNotice] = useState("");
  const [busy, setBusy] = useState("");
  const [checked, setChecked] = useState("");
  const [alertId, setAlertId] = useState("");
  const [token, setToken] = useState("");
  const [tokenInput, setTokenInput] = useState("");
  const [tokenRequired, setTokenRequired] = useState(false);
  const [activeCase, setActiveCase] = useState("");
  const [note, setNote] = useState("");
  const [graph, setGraph] = useState<GraphResult>();
  const [graphPayments, setGraphPayments] = useState<Payment[]>([]);
  const [graphSource, setGraphSource] = useState("");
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
          ...(mode ? { "X-Axon-Data-Mode": mode } : {}),
        },
        ...(body === undefined ? {} : { body: JSON.stringify(body) }),
      });
      const result = await response.json();
      if (response.status === 401) setTokenRequired(true);
      if (!response.ok)
        throw new Error(result.error || `Request failed (${response.status}).`);
      return result as T;
    },
    [token, mode],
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
        if (active) {
          setState(result);
        }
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
  // null: no table in this mode. "unavailable": the Lakehouse query failed.
  const [tableCounts, setTableCounts] = useState<
    { rows: number; unique: number } | "unavailable" | null
  >(null);
  useEffect(() => {
    let active = true;
    setTableCounts(null);
    const load = async () => {
      try {
        const result = await api<{
          counts: { rows: number; unique: number } | null;
        }>("/alerts/table-counts");
        if (active) setTableCounts(result.counts);
      } catch {
        if (active) setTableCounts("unavailable");
      }
    };
    void load();
    const timer = setInterval(() => void load(), 30000);
    return () => {
      active = false;
      clearInterval(timer);
    };
  }, [api]);
  const tableSummary =
    tableCounts === null
      ? ""
      : tableCounts === "unavailable"
        ? "Alerts table count unavailable"
        : `Alerts table: ${tableCounts.rows} rows, ${tableCounts.unique} unique, ${tableCounts.rows - tableCounts.unique} repeats`;
  function changeMode(next: "live" | "sample") {
    if (next === (mode || state.data_mode || "live")) return;
    setMode(next);
    setState(empty);
    setServices([]);
    setPreview([]);
    setGraph(undefined);
    setGraphPayments([]);
    setGraphSource("");
    setSource("stream");
    setAlertId("");
    setActiveCase("");
    setNote("");
    setError("");
    setChecked("");
    setNotice(
      next === "sample"
        ? "Sample demo selected. Local fixtures and sample case drafts are isolated from live AWC."
        : "Live AWC selected. Missing integrations remain unavailable; no sample fallback.",
    );
  }
  useEffect(() => {
    const alert = state.alerts[0];
    if (!sample || !alert) return;
    let active = true;
    api<{ graph: GraphResult; payments: Payment[] }>(
      `/alerts/${encodeURIComponent(alert.alert_id)}/graph`,
    )
      .then((result) => {
        if (active) {
          setGraph(result.graph);
          setGraphPayments(result.payments);
          setGraphSource("Local sample evidence");
        }
      })
      .catch((problem) => {
        if (active) setError(problem.message);
      });
    return () => {
      active = false;
    };
  }, [sample, state.alerts[0]?.alert_id, api]);
  useEffect(() => {
    let active = true;
    api<{
      checked_at: string;
      services: Service[];
      links?: Record<string, string>;
    }>("/health")
      .then((result) => {
        if (active) {
          setServices(result.services);
          setLinks(result.links ?? {});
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
  const checkedRef = useRef("");
  checkedRef.current = checked;
  // Status is re-read quietly when a tab is opened or returned to and the result is
  // over 30 minutes old (1 minute on the AWC services tab).
  useEffect(() => {
    let active = true;
    let pending = false;
    const recheck = () => {
      const limit = tab === "connections" ? 60_000 : 30 * 60_000;
      if (
        pending ||
        document.visibilityState !== "visible" ||
        !checkedRef.current ||
        Date.now() - Date.parse(checkedRef.current) < limit
      )
        return;
      pending = true;
      api<{
        checked_at: string;
        services: Service[];
        links?: Record<string, string>;
      }>("/health")
        .then((result) => {
          if (active) {
            setServices(result.services);
            setLinks(result.links ?? {});
            setChecked(result.checked_at);
          }
        })
        .catch((problem) => {
          if (active) setError(problem.message);
        })
        .finally(() => {
          pending = false;
        });
    };
    recheck();
    document.addEventListener("visibilitychange", recheck);
    return () => {
      active = false;
      document.removeEventListener("visibilitychange", recheck);
    };
  }, [tab, api]);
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
      setGraphSource("Unsent synthetic staging");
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
  const downloadArtifact = (name: string) =>
    action("artifact", async () => {
      const result = await api<{ name: string; content: string }>(
        `/artifacts/${encodeURIComponent(name)}`,
      );
      downloadText(result.name, result.content);
    });
  const publish = () =>
    action("publish", async () => {
      const result = await api<{ accepted: number }>("/payments/publish", {
        payments: preview,
      });
      setNotice(
        sample
          ? `${result.accepted} payments added to the isolated sample demo. Local screening updated; no AWC calls were made by this action.`
          : `${result.accepted} payments acknowledged by Kafka. Waiting for the actual consumer and Flink alerts.`,
      );
      setSource("stream");
      await refresh();
    });
  // Re-reads records and status on request; unsent staging and review notes are kept.
  const refreshData = () =>
    action("refresh", async () => {
      const current = await api<State>("/state");
      setState(current);
      const alert =
        current.alerts.find((item) => item.alert_id === alertId) ||
        current.alerts[0];
      if (graph && alert && graphSource !== "Unsent synthetic staging") {
        const result = await api<{ graph: GraphResult; payments: Payment[] }>(
          `/alerts/${encodeURIComponent(alert.alert_id)}/graph`,
        );
        setGraph(result.graph);
        setGraphPayments(result.payments);
      }
      const health = await api<{
        checked_at: string;
        services: Service[];
        links?: Record<string, string>;
      }>("/health");
      setServices(health.services);
      setLinks(health.links ?? {});
      setChecked(health.checked_at);
      setNotice(
        `Data resynced at ${new Date().toLocaleTimeString()}: ${current.payments.length} payments, ${current.alerts.length} alerts, ${current.cases.length} cases. Service status rechecked.`,
      );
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
      setGraphSource(sample ? "Local sample evidence" : "Lakehouse evidence");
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
        sample
          ? "Sample template draft saved. This is not an Agent Studio response. Practice the investigator approval step."
          : "Draft saved with its Lakehouse evidence and Harmony metadata. Human review is required.",
      );
      await refresh();
    });
  const caseFile =
    state.cases.find((item) => item.case_id === activeCase) || state.cases[0];
  const displayed = source === "staged" ? preview : state.payments;
  const connected = services.filter(
    (service) =>
      ["streams", "streaming", "harmony", "lakehouse"].includes(service.id) &&
      (service.id === "streaming"
        ? service.state === "verified"
        : ["verified", "connected"].includes(service.state)),
  ).length;
  const trinoVerified =
    !sample &&
    services.some(
      (service) => service.id === "lakehouse" && service.state === "verified",
    );
  const streamsConnected = services.some(
    (service) => service.id === "streams" && service.state === "connected",
  );
  const analytics = useMemo(() => paymentAnalytics(displayed), [displayed]);
  const maxAmount = Math.max(
    1,
    ...analytics.channels.map((channel) => channel.amount),
  );
  const publishDisabled =
    !preview.length ||
    !!busy ||
    (!sample && !streamsConnected) ||
    preview.some((payment) => state.published.includes(payment.event_id));
  const counts = analytics.intervals.map((interval) => interval.count);

  return (
    <div className={`app-shell${sidebarCollapsed ? " sidebar-collapsed" : ""}`}>
      <aside className="sidebar" id="investigation-sidebar">
        <a
          href="#"
          className="brand"
          aria-label="Project Axon home"
          onClick={(event) => {
            event.preventDefault();
            setTab("home");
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
        <Tooltip
          side="right"
          content={
            sidebarCollapsed
              ? "Expand navigation to show workspace names and setup links."
              : "Collapse navigation to give charts and tables more room."
          }
        >
          <button
            className="sidebar-toggle"
            aria-label={
              sidebarCollapsed ? "Expand left pane" : "Collapse left pane"
            }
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
        </Tooltip>
        <div className="workspace-label">INVESTIGATION WORKSPACE</div>
        <nav aria-label="Main navigation">
          {(
            [
              {
                id: "home",
                icon: House,
                text: "Home",
                help: "What this app is for, how data flows and how to demo it.",
              },
              {
                id: "overview",
                icon: LayoutDashboard,
                text: "Detection overview",
                help: "Inspect screening signals, account links and payment activity.",
              },
              {
                id: "payments",
                icon: Activity,
                text: "Payment events",
                help: "Search, filter and export payment records without changing the source.",
              },
              {
                id: "cases",
                icon: FileCheck2,
                text: "Investigator cases",
                help: "Review evidence, record an investigator decision and download a case file.",
              },
              {
                id: "connections",
                icon: SlidersHorizontal,
                text: "AWC services",
                help: "Check real service readiness and read the setup runbook.",
              },
            ] as const
          ).map((item) => (
            <Tooltip
              key={item.id}
              side="right"
              content={`${item.text}: ${item.help}`}
            >
              <button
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
            </Tooltip>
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
            <strong>{pageTitles[tab]}</strong>
          </div>
          <div className="header-credit" aria-label="Application creators">
            <strong>Created by Partner SE Team</strong>
            <small>Kuldeep Sahu and CoE Team</small>
          </div>
          <Tooltip
            content={
              sample
                ? "Explicit local Sample mode, not a live AWC connection."
                : `Trino evidence-table read ${trinoVerified ? "passed" : "has not passed"}. Last connection check: ${checked ? new Date(checked).toLocaleString() : "not yet checked"}. Other services have separate checks; use Refresh data to recheck.`
            }
          >
            <span
              className={`environment ${trinoVerified ? "connection-verified" : ""}`}
              tabIndex={0}
            >
              <span className="status-dot" />
              {sample
                ? "Sample demo · local fixtures"
                : trinoVerified
                  ? "Live AWC · Trino verified"
                  : checked
                    ? "Live AWC · Trino not verified"
                    : "Live AWC · checking"}
            </span>
          </Tooltip>
        </header>
        <div className="main-content">
          <div className="page-heading">
            <div>
              <h1>{pageTitles[tab]}</h1>
              <p>
                {tab === "home"
                  ? "Start here: what the app does and where to find each answer."
                  : tab === "overview"
                  ? "Review screening signals, trace account links and prepare an investigation brief."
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
              onClick={refreshData}
              title="Reload payments, alerts, cases, the graph and service status"
            >
              <RefreshCw
                size={15}
                className={busy === "refresh" ? "spinning" : ""}
              />
              Refresh data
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
          <div className="mode-selector">
            <div>
              <strong>Data mode</strong>
              <span>
                Live is the default. Demo data is always an explicit choice.
              </span>
            </div>
            <div className="segmented" aria-label="Data mode">
              <button
                disabled={!!busy}
                aria-pressed={!sample}
                onClick={() => changeMode("live")}
              >
                <Radio size={14} />
                Live AWC
              </button>
              <button
                disabled={!!busy || state.sample_available === false}
                aria-pressed={sample}
                onClick={() => changeMode("sample")}
              >
                <Play size={14} />
                Sample demo
              </button>
            </div>
          </div>
          <div className="integration-banner">
            <CircleAlert size={18} />
            <div>
              <strong>
                {sample
                  ? "Sample demo mode — not live AWC"
                  : connected === 4
                    ? "Core data service checks passed"
                    : checked
                      ? "Live integration is not yet verified"
                      : "Checking AWC services…"}
              </strong>
              <span>
                {sample
                  ? "Payments, screening, metadata and case drafting use labeled local examples. Sample approvals and records are stored separately from live data."
                  : `${checked ? `${connected}/4 data services ready. ` : ""}Streaming Analytics counts only while its detection job is running. Agent invocation is verified only by a saved draft. PuppyGraph provider is shown with each graph result.`}
              </span>
            </div>
            <button onClick={() => setTab("connections")}>
              View setup <ArrowRight size={15} />
            </button>
          </div>

          {tab === "home" && (
            <Home
              onOpen={setTab}
              dataLabel={
                sample ? "From the sample demo data." : "From the Live AWC data."
              }
              tableSummary={tableSummary}
              counts={{
                payments: state.payments.length,
                signals: state.alerts.length,
                drafts: state.cases.filter((item) => item.status === "draft").length,
                approved: state.cases.filter((item) => item.status === "approved")
                  .length,
              }}
            />
          )}

          <section
            aria-label="Payment workspace"
            hidden={tab !== "overview" && tab !== "payments"}
          >
            <div className="metrics-strip">
              <div>
                <span>{sample ? "Sample payments" : "Streamed payments"}</span>
                <strong>{state.payments.length.toLocaleString()}</strong>
                <small>
                  <Radio size={12} />
                  {sample ? "Local sample records" : "Kafka-consumed records"}
                </small>
              </div>
              <div>
                <span>Flagged patterns</span>
                <strong>{state.alerts.length}</strong>
                <small>
                  {sample
                    ? "Local reference screening"
                    : "From Streaming Analytics"}
                </small>
                {tableSummary && <small>{tableSummary}</small>}
              </div>
              <div>
                <span>Under investigation</span>
                <strong>
                  {state.cases.filter((item) => item.status === "draft").length}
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
                <h2>
                  {tab === "payments"
                    ? "Payment event explorer"
                    : "Payment activity behind signals"}
                </h2>
                <p>
                  {source === "staged"
                    ? "Unsent synthetic staging · not a live AWC stream"
                    : sample
                      ? "Sample payment fixture · not Kafka or Trino"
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
                    {sample ? "Sample records" : "AWC stream"}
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
                <Tooltip
                  content={
                    sample
                      ? !preview.length
                        ? "Generate a synthetic batch first, then add all 24 events to the isolated sample store."
                        : "Add the entire staged batch to local sample records and run reference screening. No AWC calls."
                      : !streamsConnected
                        ? "Publishing is unavailable until Streams Messaging is connected. Configure and refresh AWC services, or explicitly select Sample demo."
                        : !preview.length
                          ? "Generate a synthetic batch before publishing."
                          : "Publish the entire staged batch to Kafka. Table filters never change the batch."
                  }
                >
                  <button
                    className="primary-button"
                    aria-disabled={publishDisabled}
                    onClick={() => {
                      if (!publishDisabled) void publish();
                    }}
                  >
                    <Send size={14} />
                    {busy === "publish"
                      ? "Processing..."
                      : sample
                        ? "Add to sample"
                        : "Publish to AWC"}
                  </button>
                </Tooltip>
              </div>
            </div>
            <div className="analytics-grid" hidden={tab !== "overview"}>
              <Graph
                key={mode}
                payments={graphPayments}
                result={graph}
                source={graphSource}
              />
              <div className="charts-column">
                <section className="panel distribution">
                  <div className="section-heading">
                    <div>
                      <h2>Volume by channel</h2>
                      <p>
                        {source === "staged"
                          ? "Staged example"
                          : sample
                            ? "Sample records"
                            : "Consumed events"}{" "}
                        · USD
                      </p>
                    </div>
                    <div className="chart-total">
                      {money(analytics.totalAmount)}
                      <ChartOptions
                        label="Channel share presentation"
                        options={["donut", "pie"]}
                        value={shareView}
                        onChange={setShareView}
                      />
                    </div>
                  </div>
                  <div className="channel-distribution">
                    <ChannelShare analytics={analytics} variant={shareView} />
                    <div
                      className="bar-chart"
                      role="group"
                      aria-label={`Payment volume by channel. ${analytics.channels.map((channel) => `${channel.channel}: ${money(channel.amount)}`).join(". ")}`}
                    >
                      {analytics.channels.map(({ channel, amount, count }) => {
                        return (
                          <Tooltip
                            key={channel}
                            content={`${channel}: ${money(amount)} across ${count} source payments. ${source === "staged" ? "Unsent staging" : sample ? "Local sample data" : "Kafka-consumed synthetic data"}.`}
                          >
                            <div
                              className="bar-row"
                              tabIndex={0}
                              role="img"
                              aria-label={`${channel} payment volume: ${money(amount)}`}
                            >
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
                          </Tooltip>
                        );
                      })}
                    </div>
                  </div>
                </section>
                <section className="panel activity-chart">
                  <div className="section-heading">
                    <div>
                      <h2>Payment distribution</h2>
                      <p>8 equal event-time intervals from the source</p>
                    </div>
                    <Activity size={18} />
                  </div>
                  <div
                    className="histogram"
                    role="group"
                    aria-label={`Payment counts in successive intervals: ${counts.join(", ")}`}
                  >
                    {counts.map((count, index) => (
                      <Tooltip
                        key={index}
                        content={
                          displayed.length
                            ? `Interval ${index + 1}: ${count} payments, approximately ${new Date(analytics.intervals[index].from!).toLocaleString()} to ${new Date(analytics.intervals[index].to!).toLocaleString()}. Counts use source events, not simulated live traffic.`
                            : `Interval ${index + 1}: no payment events. Generate staging data, select Sample demo or connect the live stream.`
                        }
                      >
                        <div
                          tabIndex={0}
                          role="img"
                          aria-label={`Interval ${index + 1}: ${count} payments`}
                        >
                          <span className="histogram-value">{count}</span>
                          <div
                            style={{
                              height: `${(count / Math.max(1, ...counts)) * 62}px`,
                            }}
                          />
                          <small>{index + 1}</small>
                        </div>
                      </Tooltip>
                    ))}
                  </div>
                  <div className="chart-note">
                    Observed event window · no simulated live traffic
                  </div>
                </section>
              </div>
            </div>
            {tab === "overview" && (
              <PaymentTrends
                analytics={analytics}
                volumeView={volumeView}
                setVolumeView={setVolumeView}
                activityView={activityView}
                setActivityView={setActivityView}
                source={
                  source === "staged"
                    ? "Unsent staging"
                    : sample
                      ? "Local sample"
                      : "Kafka-consumed synthetic data"
                }
              />
            )}
            {tab === "overview" && (
              <AccountInsights
                payments={displayed}
                alerts={state.alerts}
                source={
                  source === "staged"
                    ? "Unsent staging"
                    : sample
                      ? "Local sample"
                      : "Kafka-consumed synthetic data"
                }
              />
            )}
            <PaymentsTable
              key={`${mode}-${source}`}
              dataMode={`${sample ? "sample" : "live"}-${source}`}
              rows={displayed}
              title={
                source === "staged"
                  ? "Synthetic payment staging"
                  : sample
                    ? "Sample payment events"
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
                            checked={selectedAlert?.alert_id === alert.alert_id}
                            onChange={() => setAlertId(alert.alert_id)}
                          />
                          <span className="badge amber">{alert.severity}</span>
                          <strong>{alert.rule.replace("_", " ")}</strong>
                          <span>{alert.account_id}</span>
                          <span>
                            {alert.counterparty_count} counterparties ·{" "}
                            {money(alert.total_amount)} · window{" "}
                            {alert.window_start.slice(5, 16)}
                          </span>
                        </label>
                      ))}
                    </div>
                    <div className="queue-footer">
                      <span>
                        {sample
                          ? "Sample path: local evidence → dummy graph → labeled sample case template."
                          : "Draft path: Lakehouse + Harmony → core graph enrichment → Agent Studio adapter or AI Inference."}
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
                      <h3>
                        {sample
                          ? "No sample screening signals"
                          : "No stream alerts received"}
                      </h3>
                      <p>
                        {sample
                          ? "Generate a synthetic batch and add it to the sample demo."
                          : "Connect Kafka and submit the Flink detection job. Staged examples do not create fake alerts."}
                      </p>
                    </div>
                  </div>
                )}
              </section>
            )}
          </section>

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
                    <small>
                      {item.case_id.slice(0, 13)} ·{" "}
                      {item.evidence.alert.rule.replace("_", " ")}
                    </small>
                    <small>
                      {new Date(item.created_at).toLocaleString()}
                      {item.drafted_by &&
                        ` · ${item.drafted_by.replace(/ \(.*\)$/, "")}`}
                    </small>
                  </button>
                ))}
                {!state.cases.length && (
                  <div className="empty-state">
                    <FileCheck2 size={30} />
                    <h3>No cases yet</h3>
                    <p>
                      {sample
                        ? "Choose a sample screening signal in Detection overview and create a labeled sample draft."
                        : "Choose an actual stream alert in Detection overview, then request a case draft."}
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
                    <div className="case-export">
                      <span className="badge amber">
                        {caseFile.data_mode === "sample"
                          ? "Sample demo case"
                          : "Live AWC case"}
                      </span>
                      <button
                        className="secondary-button"
                        onClick={() =>
                          downloadText(
                            `${caseFile.data_mode || "live"}-${caseFile.case_id}.json`,
                            JSON.stringify(caseFile, null, 2),
                            "application/json",
                          )
                        }
                      >
                        <FileCheck2 size={14} />
                        Download case & evidence JSON
                      </button>
                    </div>
                    <div className="case-provenance">
                      <span>
                        <Database size={15} />
                        {caseFile.evidence.payments.length}{" "}
                        {sample
                          ? "sample payment records"
                          : "governed evidence records"}
                      </span>
                      <span>
                        <Sparkles size={15} />
                        {caseFile.model}
                      </span>
                      {caseFile.drafted_by && (
                        <span>Drafted by {caseFile.drafted_by}</span>
                      )}
                    </div>
                    <div className="case-narrative">
                      <Markdown
                        remarkPlugins={[remarkGfm]}
                        disallowedElements={["a", "img"]}
                        unwrapDisallowed
                      >
                        {caseFile.narrative}
                      </Markdown>
                    </div>
                    <details>
                      <summary>Inspect evidence & provenance</summary>
                      <p>Owner: {caseFile.evidence.governance.owner}</p>
                      <p>
                        Table: {caseFile.evidence.governance.qualified_name}
                      </p>
                      <p>Invocation: {caseFile.invocation_id}</p>
                      {caseFile.evidence.iceberg && (
                        <p>
                          Iceberg snapshot:{" "}
                          {caseFile.evidence.iceberg.snapshot_id}
                        </p>
                      )}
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
                          {caseFile.lakehouse_record && (
                            <p>{caseFile.lakehouse_record.detail}</p>
                          )}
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
                                "Approval saved. It is also written to the Iceberg case_decisions table in live mode; see the case for the result.",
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
                      {sample
                        ? "Sample mode uses a clearly labeled deterministic case template after local evidence and dummy graph analysis. It is not AI output."
                        : "Live agent drafts require real payment evidence, governed metadata and an actual agent invocation. Select Sample demo for an isolated walkthrough."}
                    </p>
                  </div>
                )}
              </section>
            </div>
          )}

          {tab === "connections" && (
            <>
              {tokenRequired && (
                <section className="panel setup-panel session-panel">
                  <h2>Enter the app access token</h2>
                  <p>
                    <strong>Your action is required.</strong> This app server is
                    password-protected. Until you enter the token, data does not
                    load and actions fail.
                  </p>
                  <p>
                    Ask the person who runs the server for its APP_API_TOKEN
                    value (set in the server's .env file). It is not your AWC
                    password or an AWC token. It is kept in this tab's memory
                    only, so you enter it again after a reload.
                  </p>
                  <form
                    onSubmit={(event) => {
                      event.preventDefault();
                      setToken(tokenInput);
                      setTokenInput("");
                      setError("");
                      setNotice(
                        "Token entered. Data reloads now; an error appears if it is not accepted.",
                      );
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
                      Unlock this tab
                    </button>
                  </form>
                </section>
              )}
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
                <StatusLegend />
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
                          <ServiceAction service={service} />
                        </div>
                        <ServiceBadge service={service} />
                      </div>
                    );
                  })}
                </div>
              </section>
              <AwcUseCases links={links} />
              <AwcCatalog services={services} />
              {!tokenRequired && (
                <section className="panel setup-panel session-panel">
                  <h2>Access token: not needed</h2>
                  <p>
                    No action needed. This app server has not asked for a
                    password. An administrator sets one (APP_API_TOKEN) only to
                    restrict access, and must set it before sharing the app over
                    a network.
                  </p>
                </section>
              )}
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
                <Runbook
                  markdown={guide}
                  busy={!!busy}
                  onArtifact={(name) => {
                    void downloadArtifact(name);
                  }}
                />
              )}
            </section>
          )}
          <footer className="page-footer">
            <span>Project Axon · Use case 02</span>
            <span className="creator-credit">
              Created by Partner SE Team{" · "}
              <small>Kuldeep Sahu and CoE Team</small>
            </span>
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
