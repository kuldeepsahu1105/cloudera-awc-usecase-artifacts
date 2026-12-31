export type Payment = {
  event_id: string;
  event_time: string;
  source_account_id: string;
  destination_account_id: string;
  amount: number;
  currency: "USD";
  channel: "mobile" | "web" | "branch";
  synthetic: true;
};
export type Alert = {
  alert_id: string;
  account_id: string;
  rule: "FAN_IN" | "FAN_OUT";
  window_start: string;
  window_end: string;
  payment_count: number;
  counterparty_count: number;
  total_amount: number;
  severity: "high" | "medium";
  synthetic: true;
};
export type Service = {
  id: string;
  name: string;
  state: string;
  detail: string;
};
export type GraphResult = {
  provider: "dummy" | "puppygraph";
  account_id: string;
  cycles: string[][];
  linked_accounts: string[];
  query_id: string;
  limitations: string[];
};
export type Case = {
  data_mode: "live" | "sample";
  case_id: string;
  status: "draft" | "approved";
  created_at: string;
  narrative: string;
  model: string;
  drafted_by?: string;
  invocation_id: string;
  evidence: {
    alert: Alert;
    payments: Payment[];
    graph: GraphResult;
    iceberg?: { table: string; snapshot_id: string };
    governance: {
      owner: string;
      qualified_name: string;
      classification: string[];
      lineage: string[];
    };
  };
  approval?: { reviewer: string; note: string; at: string };
  lakehouse_record?: { state: "recorded" | "failed"; detail: string };
};
export type State = {
  data_mode?: "live" | "sample";
  sample_available?: boolean;
  payments: Payment[];
  alerts: Alert[];
  cases: Case[];
  reviewer: string;
  published: string[];
};
