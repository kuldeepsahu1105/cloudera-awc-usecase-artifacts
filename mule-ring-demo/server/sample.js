import { syntheticBatch } from "./domain.js";
import { dummyGraph } from "./graph.js";

export function sampleAlerts(payments) {
  const groups = new Map();
  for (const payment of payments) {
    const minute = Math.floor(Date.parse(payment.event_time) / 60000) * 60000;
    for (const rule of ["FAN_OUT", "FAN_IN"]) {
      const account =
        rule === "FAN_OUT"
          ? payment.source_account_id
          : payment.destination_account_id;
      const counterparty =
        rule === "FAN_OUT"
          ? payment.destination_account_id
          : payment.source_account_id;
      const key = `${rule}:${account}:${minute}`;
      if (!groups.has(key))
        groups.set(key, {
          account,
          rule,
          minute,
          counterparties: new Set(),
          count: 0,
          total: 0,
        });
      const group = groups.get(key);
      group.counterparties.add(counterparty);
      group.count++;
      group.total += payment.amount;
    }
  }
  return [...groups.values()]
    .filter((group) => group.counterparties.size >= 3 && group.total >= 10000)
    .map((group) => ({
      alert_id: `SAMPLE-${group.rule}-${group.account}-${group.minute}`,
      account_id: group.account,
      rule: group.rule,
      window_start: new Date(group.minute).toISOString(),
      window_end: new Date(group.minute + 60000).toISOString(),
      payment_count: group.count,
      counterparty_count: group.counterparties.size,
      total_amount: group.total,
      severity: group.total >= 25000 ? "high" : "medium",
      synthetic: true,
    }));
}

const investigator = "Sample investigator (sample demo)";
// Older rings with their own accounts, so the case queue is not empty on first use.
const history = [
  {
    tag: "H1",
    minutesAgo: 30,
    scale: 1,
    tickets: [
      {
        rule: "FAN_OUT",
        note: "Sample review: six onward transfers checked. Escalate for account-holder verification.",
      },
      {
        rule: "FAN_IN",
        note: "Sample review: collection pattern matches the linked ring. Keep both accounts under watch.",
      },
    ],
  },
  { tag: "H2", minutesAgo: 12, scale: 0.6, tickets: [{ rule: "FAN_OUT" }] },
];

async function seedTickets(store) {
  if (
    store
      .snapshot()
      .cases.some((item) => item.case_id.startsWith("CASE-SAMPLE-"))
  )
    return;
  const services = createSampleServices(store);
  const governance = await services.metadata();
  for (const { tag, minutesAgo, scale, tickets } of history) {
    const at = new Date(
      Math.floor(Date.now() / 60000 - minutesAgo) * 60000 + 30000,
    );
    const rename = (id) => id.replace("SYN-", `SYN-${tag}-`);
    const payments = syntheticBatch(at, `SAMPLE-${tag}`).map((payment) => ({
      ...payment,
      source_account_id: rename(payment.source_account_id),
      destination_account_id: rename(payment.destination_account_id),
      amount: Math.round(payment.amount * scale * 100) / 100,
    }));
    const alerts = sampleAlerts(payments);
    const cases = [];
    for (const { rule, note } of tickets) {
      const alert = alerts.find((item) => item.rule === rule);
      const evidence = {
        alert,
        payments,
        governance,
        graph: dummyGraph(payments, alert.account_id),
        limitations: [
          "Pre-filled sample ticket. All payment data is synthetic and no intent is inferred.",
        ],
      };
      cases.push({
        data_mode: "sample",
        case_id: `CASE-SAMPLE-${tag}-${rule}`,
        status: note ? "approved" : "draft",
        created_at: new Date(at.getTime() + 120000).toISOString(),
        ...(await services.draft(evidence)),
        evidence,
        ...(note
          ? {
              approval: {
                reviewer: investigator,
                note,
                at: new Date(at.getTime() + 300000).toISOString(),
              },
            }
          : {}),
      });
    }
    await store.update((state) => {
      state.payments.push(...payments);
      state.alerts.push(...alerts);
      state.cases.unshift(...cases);
    });
  }
}

export async function initializeSample(store) {
  if (!store.snapshot().payments.length) {
    const middleOfMinute = new Date(
      Math.floor(Date.now() / 60000) * 60000 + 30000,
    );
    const payments = syntheticBatch(middleOfMinute, "SAMPLE");
    await store.update((state) => {
      state.payments = payments;
      state.alerts = sampleAlerts(payments);
    });
  }
  await seedTickets(store);
}

export function createSampleServices(store) {
  return {
    async health() {
      return [
        ["streams", "Streams Messaging", "Local payment fixture; not Kafka."],
        [
          "streaming",
          "Streaming Analytics",
          "Local reference screening; not a deployed Flink job.",
        ],
        [
          "harmony",
          "Harmony Catalog",
          "Illustrative metadata only; not a governed catalog response.",
        ],
        [
          "lakehouse",
          "Lakehouse Engine",
          "Isolated sample store; not a Trino query.",
        ],
        [
          "graph",
          "PuppyGraph",
          "Authorized local dummy bounded-cycle enrichment.",
        ],
        [
          "agent",
          "Agent Studio",
          "Deterministic sample case template; not AI or an agent invocation.",
        ],
        ["inference", "AI Inference", "No model is called in Sample mode."],
      ].map(([id, name, detail]) => ({
        id,
        name,
        detail,
        state: id === "graph" ? "dummy" : "sample",
      }));
    },
    async publish(payments) {
      await store.update((state) => {
        const known = new Set(
          state.payments.map((payment) => payment.event_id),
        );
        state.payments.unshift(
          ...payments.filter((payment) => !known.has(payment.event_id)),
        );
        state.payments = state.payments.slice(0, 5000);
        state.alerts = sampleAlerts(state.payments);
      });
      return { accepted: payments.length, destination: "sample" };
    },
    async evidence(accountId) {
      const payments = store.snapshot().payments;
      const accounts = new Set(
        payments
          .filter(
            (payment) =>
              payment.source_account_id === accountId ||
              payment.destination_account_id === accountId,
          )
          .flatMap((payment) => [
            payment.source_account_id,
            payment.destination_account_id,
          ]),
      );
      return payments
        .filter(
          (payment) =>
            accounts.has(payment.source_account_id) ||
            accounts.has(payment.destination_account_id),
        )
        .slice(0, 500);
    },
    async metadata() {
      return {
        source: "Sample fixture — not Harmony Catalog",
        qualified_name: "sample.axon_fraud.payment_events",
        owner: "Sample demo team",
        classification: ["synthetic", "sample-demo"],
        lineage: [
          "Sample generator (not CSM)",
          "Reference screening (not CSA)",
          "Local sample store (not Lakehouse Engine)",
        ],
      };
    },
    async graph(payments, accountId) {
      return dummyGraph(payments, accountId);
    },
    async draft(evidence) {
      return {
        narrative: [
          "SAMPLE DEMO CASE — deterministic illustration, not Agent Studio output.",
          `The sample ${evidence.alert.rule} screening signal ${evidence.alert.alert_id} concerns ${evidence.alert.account_id}.`,
          `The reference detector observed ${evidence.alert.payment_count} payments with ${evidence.alert.counterparty_count} counterparties and USD ${evidence.alert.total_amount.toFixed(2)} in ${evidence.alert.window_start} to ${evidence.alert.window_end}.`,
          `The authorized dummy graph found ${evidence.graph.cycles.length} bounded structural cycles. ${evidence.payments.length} local sample payment records were supplied.`,
          `Illustrative provenance: ${evidence.governance.qualified_name}. No Kafka, Flink, Harmony, Trino, PuppyGraph engine or AI invocation was used for this sample case.`,
          ...evidence.graph.limitations,
          ...evidence.limitations,
          "An investigator must review the underlying evidence, identity and timing before approving an investigation brief. No criminal intent is inferred.",
        ].join("\n\n"),
        drafted_by: "Sample template (no AI invocation)",
        model: "sample-template (not an AI model)",
        invocation_id: `sample-${crypto.randomUUID()}`,
      };
    },
  };
}
