import type { Payment } from "./types";

const channelNames = ["mobile", "web", "branch"] as const;
const channelCounts = () => ({ mobile: 0, web: 0, branch: 0 });

export function paymentAnalytics(payments: Payment[]) {
  const amounts = channelCounts();
  const counts = channelCounts();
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
    channels: channelNames.map((channel) => ({
      channel,
      amount: amounts[channel],
      count: counts[channel],
      share: totalAmount ? (amounts[channel] / totalAmount) * 100 : 0,
    })),
    intervals,
  };
}
