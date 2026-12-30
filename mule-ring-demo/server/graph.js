import { z } from "zod";
import { AppError } from "./domain.js";
import gremlin from "gremlin";

export const cycleQuery = `g.V().has('account','account_id',seed)
  .repeat(outE('payment').has('event_id',within(events)).inV())
  .emit().times(5).has('account_id',seed)
  .path().by(coalesce(values('account_id'),constant(''))).limit(20)`;
export const neighborsQuery = `g.V().has('account','account_id',seed)
  .bothE('payment').has('event_id',within(events)).otherV()
  .values('account_id').dedup().limit(1000)`;

export const graphSchema = z
  .object({
    provider: z.enum(["dummy", "puppygraph"]),
    account_id: z.string(),
    cycles: z.array(z.array(z.string()).min(3).max(6)).max(20),
    linked_accounts: z.array(z.string()).max(1000),
    query_id: z.string().min(1),
    limitations: z.array(z.string()).min(1),
  })
  .strict();

// Only the explicitly authorized dummy provider runs this bounded local traversal.
export function dummyGraph(payments, accountId) {
  const adjacency = new Map();
  for (const payment of payments) {
    if (!adjacency.has(payment.source_account_id))
      adjacency.set(payment.source_account_id, new Set());
    adjacency
      .get(payment.source_account_id)
      .add(payment.destination_account_id);
  }
  const cycles = [];
  let visits = 0;
  let truncated = false;
  function visit(current, path) {
    if (path.length > 5 || cycles.length >= 20) return;
    for (const next of adjacency.get(current) || []) {
      if (++visits > 10000) {
        truncated = true;
        return;
      }
      if (next === accountId && path.length >= 2)
        cycles.push([...path, accountId]);
      else if (!path.includes(next) && path.length < 5)
        visit(next, [...path, next]);
      if (cycles.length >= 20) return;
    }
  }
  visit(accountId, [accountId]);
  return {
    provider: "dummy",
    account_id: accountId,
    cycles,
    linked_accounts: [
      ...new Set(
        payments
          .filter(
            (p) =>
              p.source_account_id === accountId ||
              p.destination_account_id === accountId,
          )
          .flatMap((p) => [p.source_account_id, p.destination_account_id]),
      ),
    ],
    query_id: `dummy-${crypto.randomUUID()}`,
    limitations: [
      "Authorized local PuppyGraph stand-in; not a query against an installed AWC engine.",
      "Bounded to supplied evidence, 2–5 hops, 20 cycles and 10,000 traversal steps. No temporal ordering or criminal-intent inference.",
      ...(truncated
        ? ["Traversal budget reached; cycle results may be incomplete."]
        : []),
    ],
  };
}

export async function analyzeGraph(config, payments, accountId, request) {
  if (config.provider === "dummy") return dummyGraph(payments, accountId);
  if (!config.gremlinUrl && !config.url)
    throw new AppError(
      503,
      "PuppyGraph endpoint is required. No automatic dummy fallback.",
    );
  const result = graphSchema.parse(
    config.gremlinUrl
      ? await queryPuppyGraph(config, payments, accountId)
      : await request(config.url, {
          token: config.token,
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            account_id: accountId,
            max_hops: 5,
            max_cycles: 20,
            event_ids: payments.map((p) => p.event_id),
          }),
        }),
  );
  if (result.provider !== "puppygraph" || result.account_id !== accountId) {
    throw new AppError(
      502,
      "PuppyGraph response provider or seed account did not match the query.",
    );
  }
  const evidenceEdges = new Set(
    payments.map((p) => `${p.source_account_id}\0${p.destination_account_id}`),
  );
  const evidenceAccounts = new Set(
    payments.flatMap((payment) => [
      payment.source_account_id,
      payment.destination_account_id,
    ]),
  );
  if (
    result.linked_accounts.some((account) => !evidenceAccounts.has(account))
  ) {
    throw new AppError(
      502,
      "Graph linked account is not present in the supplied payment evidence.",
    );
  }
  if (
    result.cycles.some(
      (cycle) =>
        cycle[0] !== accountId ||
        cycle.at(-1) !== accountId ||
        cycle
          .slice(1)
          .some(
            (account, index) =>
              !evidenceEdges.has(`${cycle[index]}\0${account}`),
          ),
    )
  ) {
    throw new AppError(
      502,
      "Graph cycle is not supported by the supplied Lakehouse payment evidence.",
    );
  }
  return result;
}

export async function queryPuppyGraph(config, payments, accountId) {
  if (!config.username || !config.password)
    throw new AppError(
      503,
      "Set PuppyGraph Gremlin username and password server-side.",
    );
  const client = new gremlin.driver.Client(config.gremlinUrl, {
    traversalSource: "g",
    rejectUnauthorized: true,
    mimeType: "application/vnd.gremlin-v3.0+json",
    authenticator: new gremlin.driver.auth.PlainTextSaslAuthenticator(
      config.username,
      config.password,
    ),
  });
  try {
    const bindings = {
      seed: accountId,
      events: payments.map((payment) => payment.event_id),
    };
    const paths = await client.submit(cycleQuery, bindings, {
      evaluationTimeout: 15000,
    });
    const neighbors = await client.submit(neighborsQuery, bindings, {
      evaluationTimeout: 15000,
    });
    const cycles = paths
      .toArray()
      .map((path) =>
        path.objects.filter((value) => typeof value === "string" && value),
      )
      .filter(
        (cycle) =>
          cycle.length >= 3 &&
          cycle.length <= 6 &&
          new Set(cycle.slice(0, -1)).size === cycle.length - 1,
      );
    return graphSchema.parse({
      provider: "puppygraph",
      account_id: accountId,
      cycles,
      linked_accounts: [...new Set([accountId, ...neighbors.toArray()])],
      query_id: `gremlin-${crypto.randomUUID()}`,
      limitations: [
        "Bounded by the latest 500 Lakehouse evidence event IDs, 2–5 hops and 20 cycles.",
        "Structural cycles do not establish temporal laundering or criminal intent. All payment data is synthetic.",
      ],
    });
  } catch {
    throw new AppError(
      502,
      "PuppyGraph Gremlin query failed. Check TLS, credentials and account/payment schema mapping. No dummy fallback was used.",
    );
  } finally {
    await client.close();
  }
}
