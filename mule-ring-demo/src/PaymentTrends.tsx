import { Tooltip } from "./Tooltip";
import { money } from "./PaymentsTable";
import type { paymentAnalytics } from "./analytics";

type Analytics = ReturnType<typeof paymentAnalytics>;
const colors = ["#3e78b6", "#75a0c9", "#a7bfd9"];
const intervalLabel = (interval: Analytics["intervals"][number]) =>
  interval.from === null || interval.to === null
    ? "No events in this source"
    : `${new Date(interval.from).toLocaleString()} to ${new Date(interval.to).toLocaleString()} (approximate boundaries)`;

export function ChartOptions<T extends string>({
  label,
  options,
  value,
  onChange,
}: {
  label: string;
  options: readonly T[];
  value: T;
  onChange: (value: T) => void;
}) {
  return (
    <div className="chart-switch" role="group" aria-label={label}>
      {options.map((option) => (
        <button
          key={option}
          aria-pressed={value === option}
          onClick={() => onChange(option)}
        >
          {option}
        </button>
      ))}
    </div>
  );
}

export function ChannelShare({
  analytics,
  variant,
}: {
  analytics: Analytics;
  variant: "donut" | "pie";
}) {
  let offset = 0;
  const radius = variant === "pie" ? 29 : 58;
  const width = variant === "pie" ? 58 : 18;
  return (
    <svg
      className={`channel-donut ${variant === "pie" ? "channel-pie" : ""}`}
      viewBox="0 0 160 160"
      role="group"
      aria-label="Share of source payment volume by channel, USD."
    >
      <circle
        cx="80"
        cy="80"
        r={radius}
        fill="none"
        stroke="#edf1f6"
        strokeWidth={width}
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
                r={radius}
                fill="none"
                stroke={colors[index]}
                strokeWidth={width}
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
      {variant === "donut" && (
        <>
          <text x="80" y="78" textAnchor="middle" className="donut-total">
            {analytics.totalAmount ? money(analytics.totalAmount) : "No events"}
          </text>
          <text x="80" y="96" textAnchor="middle" className="donut-caption">
            Source USD
          </text>
        </>
      )}
      {variant === "pie" && !analytics.totalAmount && (
        <text x="80" y="85" textAnchor="middle" className="donut-caption">
          No events
        </text>
      )}
    </svg>
  );
}

export function PaymentTrends({
  analytics,
  source,
  volumeView,
  setVolumeView,
  activityView,
  setActivityView,
}: {
  analytics: Analytics;
  source: string;
  volumeView: "line" | "area" | "column";
  setVolumeView: (value: "line" | "area" | "column") => void;
  activityView: "heatmap" | "stacked" | "table";
  setActivityView: (value: "heatmap" | "stacked" | "table") => void;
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
          <ChartOptions
            label="Payment volume presentation"
            options={["line", "area", "column"]}
            value={volumeView}
            onChange={setVolumeView}
          />
        </div>
        <svg
          viewBox="0 0 560 170"
          className="volume-line"
          role="group"
          aria-label={`${volumeView} chart: payment amount in eight equal event-time intervals, USD. Hover or focus for exact values.`}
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
          {analytics.totalAmount > 0 && volumeView === "area" && (
            <polygon points={`72,134 ${points} 506,134`} fill="#dbeaf8" />
          )}
          {analytics.totalAmount > 0 && volumeView !== "column" && (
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
                  {volumeView === "column" ? (
                    <rect
                      x={58 + index * 62}
                      y={134 - (interval.amount / maxAmount) * 104}
                      width="28"
                      height={(interval.amount / maxAmount) * 104}
                      fill="#2168ad"
                      tabIndex={0}
                      role="img"
                      aria-label={`Interval ${index + 1}: ${money(interval.amount)}, ${interval.count} payments`}
                    />
                  ) : (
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
                  )}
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
          {analytics.accountCount} distinct accounts · {analytics.linkCount}{" "}
          directed payment links · Average{" "}
          {analytics.averageAmount === null
            ? "unavailable (no events)"
            : money(analytics.averageAmount)}
          . Not a forecast or risk score.
        </p>
      </section>
      <section className="panel heatmap-panel">
        <div className="section-heading">
          <div>
            <h2>Channel activity</h2>
            <p>{source} · payment counts per event-time interval</p>
          </div>
          <ChartOptions
            label="Channel activity presentation"
            options={["heatmap", "stacked", "table"]}
            value={activityView}
            onChange={setActivityView}
          />
        </div>
        {activityView === "heatmap" ? (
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
        ) : activityView === "table" ? (
          <div className="heatmap-scroll">
            <table
              className="activity-table"
              aria-label={`${source}: payment counts by interval and channel`}
            >
              <thead>
                <tr>
                  <th>Interval</th>
                  {analytics.channels.map((item) => (
                    <th key={item.channel}>{item.channel}</th>
                  ))}
                  <th>Total</th>
                </tr>
              </thead>
              <tbody>
                {analytics.intervals.map((interval, index) => (
                  <tr key={index}>
                    <th>
                      <Tooltip content={intervalLabel(interval)}>
                        <span tabIndex={0}>{index + 1}</span>
                      </Tooltip>
                    </th>
                    {analytics.channels.map((item) => (
                      <td key={item.channel}>
                        {interval.channels[item.channel]}
                      </td>
                    ))}
                    <td>{interval.count}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        ) : (
          <svg
            className="volume-line"
            viewBox="0 0 560 170"
            role="group"
            aria-label="Stacked columns of payment counts by channel and event-time interval"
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
                  {Math.max(
                    0,
                    ...analytics.intervals.map((item) => item.count),
                  ) * fraction}
                </text>
              </g>
            ))}
            {analytics.intervals.map((interval, index) => {
              let top = 134;
              return (
                <g key={index}>
                  <text x={72 + index * 62} y="157" textAnchor="middle">
                    {index + 1}
                  </text>
                  {analytics.channels.map((channel, channelIndex) => {
                    const count = interval.channels[channel.channel];
                    const height =
                      (count /
                        Math.max(
                          1,
                          ...analytics.intervals.map((item) => item.count),
                        )) *
                      104;
                    top -= height;
                    return (
                      count > 0 && (
                        <Tooltip
                          key={channel.channel}
                          content={`${channel.channel}, interval ${index + 1}: ${count} payments. ${intervalLabel(interval)}. ${source}.`}
                        >
                          <rect
                            x={58 + index * 62}
                            y={top}
                            width="28"
                            height={height}
                            fill={colors[channelIndex]}
                            tabIndex={0}
                            role="img"
                            aria-label={`${channel.channel}, interval ${index + 1}: ${count} payments`}
                          />
                        </Tooltip>
                      )
                    );
                  })}
                </g>
              );
            })}
            {!analytics.paymentCount && (
              <text x="290" y="85" textAnchor="middle">
                No payment events in this source
              </text>
            )}
          </svg>
        )}
        <p className="chart-note">
          {activityView === "heatmap"
            ? "Light to dark = fewer to more payments. "
            : activityView === "stacked"
              ? "Stack order: mobile, web, branch (bottom to top). "
              : ""}
          Source records before table filters; presentation switches never query
          AWC.
        </p>
      </section>
    </div>
  );
}
