import { z } from "zod";

const id = z.string().regex(/^[A-Za-z0-9._:-]{1,100}$/);
export const paymentSchema = z
  .object({
    event_id: id,
    event_time: z.iso.datetime(),
    source_account_id: id,
    destination_account_id: id,
    amount: z.number().positive().max(1e9),
    currency: z.literal("USD"),
    channel: z.enum(["mobile", "web", "branch"]),
    synthetic: z.literal(true),
  })
  .strict()
  .refine((p) => p.source_account_id !== p.destination_account_id, {
    message: "Source and destination must differ.",
  });

export const alertSchema = z
  .object({
    alert_id: id,
    account_id: id,
    rule: z.enum(["FAN_OUT", "FAN_IN"]),
    window_start: z.string().min(1).max(64),
    window_end: z.string().min(1).max(64),
    payment_count: z.number().int().positive(),
    counterparty_count: z.number().int().min(3),
    total_amount: z.number().positive(),
    severity: z.enum(["high", "medium"]),
    synthetic: z.literal(true),
  })
  .strict();

export const metadataSchema = z
  .object({
    source: z.literal("Harmony Catalog"),
    qualified_name: z.string().min(1),
    owner: z.string().min(1),
    classification: z.array(z.string()),
    lineage: z.array(z.string()).min(1),
  })
  .strict();

export const draftSchema = z
  .object({
    narrative: z.string().min(50).max(30000),
    model: z.string().min(1).max(200),
    invocation_id: z.string().min(1).max(200),
  })
  .strict();

export class AppError extends Error {
  constructor(status, message) {
    super(message);
    this.status = status;
  }
}

export function syntheticBatch(
  now = new Date(),
  batchId = crypto.randomUUID().slice(0, 8),
) {
  const payments = [];
  const add = (source, destination, amount, index) =>
    payments.push({
      event_id: `SYN-${batchId}-${String(index).padStart(3, "0")}`,
      event_time: new Date(now.getTime() - (24 - index) * 1000).toISOString(),
      source_account_id: source,
      destination_account_id: destination,
      amount,
      currency: "USD",
      channel: ["mobile", "web", "branch"][index % 3],
      synthetic: true,
    });
  for (let i = 0; i < 6; i++) {
    add("SYN-A100", `SYN-B${200 + i}`, 4200 + i * 120, i);
    add(`SYN-B${200 + i}`, "SYN-C300", 4000 + i * 100, i + 6);
  }
  add("SYN-C300", "SYN-A100", 24500, 12);
  for (let i = 13; i < 24; i++) add(`SYN-P${i}`, `SYN-Q${i}`, 80 + i * 37, i);
  return payments.sort((a, b) => a.event_time.localeCompare(b.event_time));
}
