import { Tooltip } from "./Tooltip";
import { money } from "./PaymentsTable";
import type { paymentAnalytics } from "./analytics";

type Analytics = ReturnType<typeof paymentAnalytics>;
const colors = ["#3e78b6", "#75a0c9", "#a7bfd9"];
const intervalLabel = (interval: Analytics["intervals"][number]) =>
  interval.from === null || interval.to === null
    ? "No events in this source"
    : `${new Date(interval.from).toLocaleString()} to ${new Date(interval.to).toLocaleString()} (approximate boundaries)`;

export function ChannelShare({ analytics }: { analytics: Analytics }) {
  let offset = 0;
  return (
    <svg
      className="channel-donut"
      viewBox="0 0 160 160"
      role="group"
      aria-label="Share of source payment volume by channel, USD."
    >
      <circle
        cx="80"
        cy="80"
        r="58"
        fill="none"
        stroke="#edf1f6"
        strokeWidth="18"
      />
      {analytics.channels.map((channel, index) => {
        const start = offset;
        offset += channel.share;
        return (
          channel.share > 0 && (
            <Tooltip
              key={channel.channel}
              content={`${channel.channel}: ${channel.share.toFixed(1)}% of source USD volume, ${money(channel.amount)}, ${channel.count} payments. Share is by amount, not account count.`}
            >
              <circle
                cx="80"
                cy="80"
                r="58"
                fill="none"
                stroke={colors[index]}
                strokeWidth="18"
                pathLength="100"
                strokeDasharray={`${channel.share} ${100 - channel.share}`}
                strokeDashoffset={-start}
                transform="rotate(-90 80 80)"
                tabIndex={0}
                role="img"
                aria-label={`${channel.channel}: ${channel.share.toFixed(1)} percent of payment volume`}
              />
            </Tooltip>
          )
        );
      })}
      <text x="80" y="78" textAnchor="middle" className="donut-total">
        {analytics.totalAmount ? money(analytics.totalAmount) : "No events"}
      </text>
      <text x="80" y="96" textAnchor="middle" className="donut-caption">
        Source USD
      </text>
    </svg>
  );
}

export function PaymentTrends({
  analytics,
  source,
}: {
  analytics: Analytics;
  source: string;
}) {
  const maxAmount = Math.max(
    1,
    ...analytics.intervals.map((interval) => interval.amount),
  );
  const maxCount = Math.max(
    1,
    ...analytics.intervals.flatMap((interval) =>
      Object.values(interval.channels),
    ),
  );
  const points = analytics.intervals
    .map(
      (interval, index) =>
        `${72 + index * 62},${134 - (interval.amount / maxAmount) * 104}`,
    )
    .join(" ");
  return (
    <div className="analytics-grid trends-grid">
      <section className="panel trend-panel">
        <div className="section-heading">
          <div>
            <h2>Payment volume over time</h2>
            <p>{source} · USD across 8 event-time intervals</p>
          </div>
        </div>
        <svg
          viewBox="0 0 560 170"
          className="volume-line"
          role="group"
          aria-label="Payment amount in eight equal event-time intervals, USD. Hover or focus points for exact values."
        >
          {[0, 0.5, 1].map((fraction) => (
            <g key={fraction}>
              <line
                x1="72"
                x2="526"
                y1={134 - fraction * 104}
                y2={134 - fraction * 104}
                stroke="#e1e7ef"
              />
              <text x="62" y={138 - fraction * 104} textAnchor="end">
                {money(fraction * (analytics.totalAmount ? maxAmount : 0))}
              </text>
            </g>
          ))}
          {analytics.totalAmount > 0 && (
            <polyline
              points={points}
              fill="none"
              stroke="#2168ad"
              strokeWidth="2.5"
            />
          )}
          {analytics.intervals.map((interval, index) => (
            <g key={index}>
              <text x={72 + index * 62} y="157" textAnchor="middle">
                {index + 1}
              </text>
              {analytics.totalAmount > 0 && (
                <Tooltip
                  content={`Interval ${index + 1}: ${money(interval.amount)} across ${interval.count} payments. ${intervalLabel(interval)}. ${source}.`}
                >
                  <circle
                    cx={72 + index * 62}
                    cy={134 - (interval.amount / maxAmount) * 104}
                    r="5"
                    fill="#2168ad"
                    stroke="#fff"
                    strokeWidth="2"
                    tabIndex={0}
                    role="img"
                    aria-label={`Interval ${index + 1}: ${money(interval.amount)}, ${interval.count} payments`}
                  />
                </Tooltip>
              )}
            </g>
          ))}
          {!analytics.totalAmount && (
            <text x="290" y="85" textAnchor="middle">
              No payment events in this source
            </text>
          )}
        </svg>
        <p className="chart-note">
          Event-time aggregates, not a forecast or simulated live traffic.
        </p>
      </section>
      <section className="panel heatmap-panel">
        <div className="section-heading">
          <div>
            <h2>Channel activity heatmap</h2>
            <p>{source} · payment counts per event-time interval</p>
          </div>
        </div>
        <div className="heatmap-scroll">
          <div
            className="heatmap-grid"
            role="group"
            aria-label="Payment counts by channel and event-time interval. Values are printed in every cell."
          >
            <span className="heatmap-axis">Channel</span>
            {analytics.intervals.map((_, index) => (
              <span className="heatmap-axis" key={index}>
                {index + 1}
              </span>
            ))}
            {analytics.channels.map((channel) => (
              <div className="heatmap-row" key={channel.channel}>
                <span className="heatmap-channel">{channel.channel}</span>
                {analytics.intervals.map((interval, index) => {
                  const count = interval.channels[channel.channel];
                  const level = count
                    ? Math.max(1, Math.ceil((count / maxCount) * 4))
                    : 0;
                  return (
                    <Tooltip
                      key={index}
                      content={`${channel.channel}, interval ${index + 1}: ${count} payments. ${intervalLabel(interval)}. ${source}.`}
                    >
                      <span
                        className={`heatmap-cell heat-${level}`}
                        tabIndex={0}
                        role="img"
                        aria-label={`${channel.channel}, interval ${index + 1}: ${count} payments`}
                      >
                        {count}
                      </span>
                    </Tooltip>
                  );
                })}
              </div>
            ))}
          </div>
        </div>
        <p className="chart-note">
          Light to dark = fewer to more payments. Charts use source records
          before table filters.
        </p>
      </section>
    </div>
  );
}
