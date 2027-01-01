import type { Alert, Payment } from "./types";

// Fan-in and fan-out stay separate: adding them would count money moving
// through an account twice.
export function alertAnalytics(alerts: Alert[], limit = 8) {
  const accounts = new Map<string, { FAN_IN: number; FAN_OUT: number }>();
  const windows = new Map<string, { FAN_IN: number; FAN_OUT: number }>();
  for (const alert of alerts) {
    const value = accounts.get(alert.account_id) ?? { FAN_IN: 0, FAN_OUT: 0 };
    value[alert.rule] += alert.total_amount;
    accounts.set(alert.account_id, value);
    const count = windows.get(alert.window_start) ?? { FAN_IN: 0, FAN_OUT: 0 };
    count[alert.rule]++;
    windows.set(alert.window_start, count);
  }
  const flagged = [...accounts]
    .map(([account, value]) => ({ account, ...value }))
    .sort(
      (a, b) =>
        b.FAN_IN + b.FAN_OUT - a.FAN_IN - a.FAN_OUT ||
        a.account.localeCompare(b.account),
    )
    .slice(0, limit);
  const timeline = [...windows]
    .map(([start, count]) => ({ start, ...count }))
    .sort((a, b) => a.start.localeCompare(b.start))
    .slice(-12);
  return {
    flagged,
    timeline,
    maxFlagged: Math.max(
      1,
      ...flagged.map((row) => row.FAN_IN + row.FAN_OUT),
    ),
    maxWindow: Math.max(
      1,
      ...timeline.map((row) => row.FAN_IN + row.FAN_OUT),
    ),
  };
}

const channelNames = ["mobile", "web", "branch"] as const;
const channelCounts = () => ({ mobile: 0, web: 0, branch: 0 });

export function accountAnalytics(payments: Payment[], limit = 8) {
  const totals = new Map<string, { in: number; out: number }>();
  const total = (account: string) => {
    if (!totals.has(account)) totals.set(account, { in: 0, out: 0 });
    return totals.get(account)!;
  };
  for (const payment of payments) {
    total(payment.source_account_id).out += payment.amount;
    total(payment.destination_account_id).in += payment.amount;
  }
  const flows = [...totals]
    .map(([account, value]) => ({ account, ...value }))
    .sort(
      (a, b) =>
        b.in + b.out - a.in - a.out || a.account.localeCompare(b.account),
    )
    .slice(0, limit);
  const position = new Map(flows.map((flow, index) => [flow.account, index]));
  const matrix = flows.map(() => flows.map(() => 0));
  for (const payment of payments) {
    const row = position.get(payment.source_account_id);
    const column = position.get(payment.destination_account_id);
    if (row !== undefined && column !== undefined) matrix[row][column]++;
  }
  return {
    flows,
    matrix,
    maxFlow: Math.max(1, ...flows.flatMap((flow) => [flow.in, flow.out])),
    maxCell: Math.max(1, ...matrix.flat()),
  };
}

export function paymentAnalytics(payments: Payment[]) {
  const amounts = channelCounts();
  const counts = channelCounts();
  const accounts = new Set<string>();
  const links = new Set<string>();
  let start = Infinity,
    end = -Infinity,
    totalAmount = 0;
  for (const payment of payments) {
    const time = Date.parse(payment.event_time);
    start = Math.min(start, time);
    end = Math.max(end, time);
    amounts[payment.channel] += payment.amount;
    counts[payment.channel]++;
    totalAmount += payment.amount;
    accounts.add(payment.source_account_id);
    accounts.add(payment.destination_account_id);
    links.add(
      JSON.stringify([
        payment.source_account_id,
        payment.destination_account_id,
      ]),
    );
  }
  const intervals = Array.from({ length: 8 }, (_, index) => ({
    from: payments.length ? start + (index * (end - start + 1)) / 8 : null,
    to: payments.length ? start + ((index + 1) * (end - start + 1)) / 8 : null,
    count: 0,
    amount: 0,
    channels: channelCounts(),
  }));
  for (const payment of payments) {
    const index = Math.min(
      7,
      Math.floor(
        ((Date.parse(payment.event_time) - start) /
          Math.max(1, end - start + 1)) *
          8,
      ),
    );
    const interval = intervals[index];
    interval.count++;
    interval.amount += payment.amount;
    interval.channels[payment.channel]++;
  }
  return {
    totalAmount,
    paymentCount: payments.length,
    accountCount: accounts.size,
    linkCount: links.size,
    averageAmount: payments.length ? totalAmount / payments.length : null,
    channels: channelNames.map((channel) => ({
      channel,
      amount: amounts[channel],
      count: counts[channel],
      share: totalAmount ? (amounts[channel] / totalAmount) * 100 : 0,
    })),
    intervals,
  };
}
