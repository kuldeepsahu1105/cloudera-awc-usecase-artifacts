import express from "express";
import path from "node:path";
import { timingSafeEqual } from "node:crypto";
import { z } from "zod";
import { AppError, paymentSchema, syntheticBatch } from "./domain.js";
import { approveCase } from "./store.js";
import { dummyGraph } from "./graph.js";
import { readFile } from "node:fs/promises";

const safeEqual = (a, b) => {
  const aa = Buffer.from(a);
  const bb = Buffer.from(b);
  return aa.length === bb.length && timingSafeEqual(aa, bb);
};

export function createApp({
  config,
  store,
  services,
  sampleStore,
  sampleServices,
}) {
  const context = (req) => {
    const mode = req.get("X-Axon-Data-Mode") || config.dataMode || "live";
    if (!["live", "sample"].includes(mode))
      throw new AppError(400, "Select live or sample data mode.");
    if (mode === "sample") {
      if (!config.allowSampleMode || !sampleStore || !sampleServices)
        throw new AppError(503, "Sample demo mode is disabled on this server.");
      return { store: sampleStore, services: sampleServices, mode };
    }
    return { store, services, mode };
  };
  const app = express();
  app.disable("x-powered-by");
  app.use((req, res, next) => {
    res.set({
      "X-Content-Type-Options": "nosniff",
      "Referrer-Policy": "no-referrer",
      "Content-Security-Policy":
        "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'; base-uri 'self'; form-action 'self'",
    });
    next();
  });
  app.use("/api", (req, res, next) => {
    res.set("Cache-Control", "no-store");
    const origin = req.get("origin");
    if (origin && new URL(origin).host !== req.get("host"))
      return next(
        new AppError(403, "Cross-origin API requests are not allowed."),
      );
    if (
      config.apiToken &&
      !safeEqual(req.get("authorization") || "", `Bearer ${config.apiToken}`)
    ) {
      return next(
        new AppError(401, "Enter the app access token in AWC services."),
      );
    }
    next();
  });
  app.use(express.json({ limit: "1mb" }));
  app.get("/api/state", (req, res) => {
    const { store, mode } = context(req);
    res.json({
      ...store.snapshot(),
      data_mode: mode,
      sample_available: config.allowSampleMode,
      reviewer: config.reviewer,
    });
  });
  app.get("/api/guide", async (req, res) =>
    res.json({
      markdown: await readFile(path.resolve("docs/AWC_SETUP.md"), "utf8"),
    }),
  );
  app.get("/api/artifacts/:name", async (req, res) => {
    const allowed = new Set([
      "README.md",
      "agent-instructions.txt",
      "flink-alerts-lakehouse.sql",
      "flink-detection.sql",
      "flink-lakehouse.sql",
      "governance.sql",
      "lakehouse.sql",
      "trino-axon.properties.example",
    ]);
    if (!allowed.has(req.params.name))
      throw new AppError(404, "Integration artifact not found.");
    res.json({
      name: req.params.name,
      content: await readFile(
        path.resolve("integrations", req.params.name),
        "utf8",
      ),
    });
  });
  app.get("/api/health", async (req, res) => {
    const { services, mode } = context(req);
    res.json({
      data_mode: mode,
      checked_at: new Date().toISOString(),
      services: await services.health(),
      links: config.links,
    });
  });
  app.get("/api/alerts/table-counts", async (req, res) => {
    const { services } = context(req);
    res.json({ counts: (await services.alertTableCounts?.()) ?? null });
  });
  app.post("/api/payments/preview", (req, res) =>
    res.json({
      payments: syntheticBatch(),
      source: "Unsent synthetic generator",
    }),
  );
  // Staged payments were never sent to AWC, so an installed graph engine cannot
  // hold them: the preview always uses the labelled local stand-in.
  app.post("/api/graph/preview", async (req, res) => {
    const { payments, account_id } = z
      .object({
        payments: z.array(paymentSchema).min(1).max(100),
        account_id: z.string().regex(/^[A-Za-z0-9._:-]{1,100}$/),
      })
      .strict()
      .parse(req.body);
    res.json(dummyGraph(payments, account_id));
  });
  app.get("/api/alerts/:id/graph", async (req, res) => {
    const { store, services } = context(req);
    const alert = store
      .snapshot()
      .alerts.find((item) => item.alert_id === req.params.id);
    if (!alert) throw new AppError(404, "Stream alert not found.");
    const payments = await services.evidence(alert.account_id);
    if (!payments.length)
      throw new AppError(
        409,
        "Wait for Lakehouse evidence ingestion, then retry graph enrichment.",
      );
    res.json({
      graph: await services.graph(payments, alert.account_id),
      payments,
    });
  });
  const publishing = new Set();
  app.post("/api/payments/publish", async (req, res) => {
    const { store, services, mode } = context(req);
    const { payments } = z
      .object({ payments: z.array(paymentSchema).min(1).max(100) })
      .strict()
      .parse(req.body);
    if (new Set(payments.map((p) => p.event_id)).size !== payments.length)
      throw new AppError(400, "Duplicate event IDs in batch.");
    if (publishing.has(mode))
      throw new AppError(
        409,
        "Another batch is publishing. Wait for its result.",
      );
    publishing.add(mode);
    try {
      const known = new Set(store.snapshot().published);
      if (payments.some((p) => known.has(p.event_id)))
        throw new AppError(
          409,
          "This batch was already accepted in the selected mode. Generate a new batch.",
        );
      const result = await services.publish(payments);
      await store.update((state) => {
        state.published.push(...payments.map((p) => p.event_id));
        state.published = state.published.slice(-20000);
      });
      res.json(result);
    } finally {
      publishing.delete(mode);
    }
  });
  app.post("/api/cases/draft", async (req, res) => {
    const { store, services, mode } = context(req);
    const { alert_id } = z
      .object({ alert_id: z.string().min(1).max(100) })
      .strict()
      .parse(req.body);
    const alert = store
      .snapshot()
      .alerts.find((item) => item.alert_id === alert_id);
    if (!alert)
      throw new AppError(
        404,
        "Select an alert received from Streaming Analytics first.",
      );
    // Pin evidence to one Iceberg snapshot so the case can be reproduced later.
    const snapshot_id = await services.snapshot?.();
    const [payments, governance] = await Promise.all([
      services.evidence(alert.account_id, snapshot_id),
      services.metadata(),
    ]);
    if (!payments.length)
      throw new AppError(
        409,
        "Lakehouse evidence is not available yet. Wait for the ingestion checkpoint and retry.",
      );
    const graph = await services.graph(payments, alert.account_id);
    const evidence = {
      alert,
      // Mirrors integrations/flink-detection.sql so the draft can state the rule.
      rule_definition: `${alert.rule}: within one 1-minute window, one account ${
        alert.rule === "FAN_IN" ? "is paid by" : "pays"
      } at least 3 distinct accounts a total of 10,000 USD or more. Severity is high from 25,000, otherwise medium.`,
      payments,
      governance,
      graph,
      ...(snapshot_id
        ? { iceberg: { table: governance.qualified_name, snapshot_id } }
        : {}),
      limitations: [
        "Evidence is a bounded two-hop neighborhood (latest 500 payments), not an exhaustive graph or an alert-window reconstruction.",
        "A screening alert or graph cycle does not establish criminal intent. All payment data is synthetic.",
      ],
    };
    const generated = await services.draft(evidence);
    const item = {
      data_mode: mode,
      case_id: `CASE-${crypto.randomUUID()}`,
      status: "draft",
      created_at: new Date().toISOString(),
      ...generated,
      evidence,
    };
    await store.update((state) => {
      state.cases.unshift(item);
    });
    res.status(201).json(item);
  });
  app.post("/api/cases/:id/approve", async (req, res) => {
    const { store, mode } = context(req);
    const { note } = z
      .object({ note: z.string().trim().min(10).max(2000) })
      .strict()
      .parse(req.body);
    const approved = await approveCase(
      store,
      req.params.id,
      `${config.reviewer}${mode === "sample" ? " (sample demo)" : ""}`,
      note,
    );
    const { services } = context(req);
    if (!services.recordDecision) return res.json(approved);
    let lakehouse_record = {
      state: "recorded",
      detail: "Written to the Iceberg case_decisions table.",
    };
    try {
      await services.recordDecision(approved);
    } catch (error) {
      lakehouse_record = {
        state: "failed",
        detail: `Approval is saved locally but not in Iceberg: ${
          error instanceof AppError ? error.message : "write failed."
        }`,
      };
    }
    res.json(
      await store.update((state) => {
        const item = state.cases.find((c) => c.case_id === approved.case_id);
        item.lakehouse_record = lakehouse_record;
        return item;
      }),
    );
  });
  app.use("/api", (req, res) =>
    res.status(404).json({ error: "API route not found." }),
  );
  app.use(express.static(path.resolve("dist")));
  app.get("/{*path}", (req, res) =>
    res.sendFile(path.resolve("dist/index.html")),
  );
  app.use((error, req, res, next) => {
    if (res.headersSent) return next(error);
    const status =
      error instanceof AppError
        ? error.status
        : error instanceof z.ZodError || error.type === "entity.parse.failed"
          ? 400
          : 500;
    const message =
      error instanceof AppError
        ? error.message
        : status === 400
          ? "Invalid request or service data. Check the documented schema."
          : "Request failed. Check server logs and service configuration; no fallback data was substituted.";
    console.error(`Request failed: ${req.method} ${req.path} (${status})`);
    res.status(status).json({ error: message });
  });
  return app;
}
