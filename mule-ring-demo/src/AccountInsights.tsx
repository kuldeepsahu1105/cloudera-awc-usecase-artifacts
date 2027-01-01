import { accountAnalytics, alertAnalytics } from "./analytics";
import { money } from "./PaymentsTable";
import { Tooltip } from "./Tooltip";
import type { Alert, Payment } from "./types";

const channelColors = { mobile: "#2168ad", web: "#be410e", branch: "#4f7d52" };
const short = (id: string) => id.replace(/^SYN-/, "");

export function AccountInsights({
  payments,
  alerts,
  source,
}: {
  payments: Payment[];
  alerts: Alert[];
  source: string;
}) {
  const { flows, matrix, maxFlow, maxCell } = accountAnalytics(payments);
  const times = payments.map((payment) => Date.parse(payment.event_time));
  const first = Math.min(...times);
  const span = Math.max(1, Math.max(...times) - first);
  const maxAmount = Math.max(1, ...payments.map((payment) => payment.amount));
  const empty = <p className="insight-empty">No payments in this source.</p>;
  const { flagged, timeline, maxFlagged, maxWindow } = alertAnalytics(alerts);
  const oneDay =
    new Set(timeline.map((row) => row.start.slice(0, 10))).size === 1;
  const ruleLegend = (
    <p className="insight-legend">
      <span>
        <i className="rule-in" />
        fan in
      </span>
      <span>
        <i className="rule-out" />
        fan out
      </span>
    </p>
  );
  return (
    <div className="insight-grid">
      <section className="panel">
        <div className="section-heading">
          <div>
            <h2>Money in and out by account</h2>
            <p>{source} · 8 busiest accounts, USD</p>
          </div>
        </div>
        {flows.length ? (
          <div className="flow-chart">
            <div className="flow-row flow-axis">
              <span>Account</span>
              <span>Received</span>
              <span>Sent</span>
            </div>
            {flows.map((flow) => (
              <Tooltip
                key={flow.account}
                content={`${flow.account}: received ${money(flow.in)}, sent ${money(flow.out)}. Similar amounts in and out can indicate pass-through, but are not proof.`}
              >
                <div
                  className="flow-row"
                  tabIndex={0}
                  role="img"
                  aria-label={`${flow.account}: received ${money(flow.in)}, sent ${money(flow.out)}`}
                >
                  <span>{short(flow.account)}</span>
                  <span className="flow-in">
                    <i style={{ width: `${(flow.in / maxFlow) * 100}%` }} />
                  </span>
                  <span className="flow-out">
                    <i style={{ width: `${(flow.out / maxFlow) * 100}%` }} />
                  </span>
                </div>
              </Tooltip>
            ))}
          </div>
        ) : (
          empty
        )}
      </section>
      <section className="panel">
        <div className="section-heading">
          <div>
            <h2>Who pays whom</h2>
            <p>{source} · sender rows, receiver columns, same accounts</p>
          </div>
        </div>
        {flows.length ? (
          <div className="heatmap-scroll">
            <table
              className="matrix-table"
              aria-label="Payment counts from each sender to each receiver"
            >
              <thead>
                <tr>
                  <td />
                  {flows.map((flow) => (
                    <th key={flow.account} scope="col">
                      {short(flow.account)}
                    </th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {flows.map((sender, row) => (
                  <tr key={sender.account}>
                    <th scope="row">{short(sender.account)}</th>
                    {matrix[row].map((count, column) => (
                      <td
                        key={flows[column].account}
                        className={`heat-${count ? Math.ceil((count / maxCell) * 4) : 0}`}
                      >
                        {count || ""}
                      </td>
                    ))}
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        ) : (
          empty
        )}
      </section>
      <section className="panel">
        <div className="section-heading">
          <div>
            <h2>Amount against time</h2>
            <p>{source} · one point per payment</p>
          </div>
        </div>
        {payments.length ? (
          <>
            <svg
              className="scatter-chart"
              viewBox="0 0 320 170"
              role="img"
              aria-label={`${payments.length} payments by event time and amount, up to ${money(maxAmount)}`}
            >
              {[0, 0.5, 1].map((fraction) => (
                <g key={fraction}>
                  <line
                    x1="58"
                    x2="312"
                    y1={142 - fraction * 128}
                    y2={142 - fraction * 128}
                    stroke="#e1e7ef"
                  />
                  <text x="52" y={145 - fraction * 128} textAnchor="end">
                    {money(maxAmount * fraction)}
                  </text>
                </g>
              ))}
              {payments.map((payment) => (
                <circle
                  key={payment.event_id}
                  cx={
                    64 + ((Date.parse(payment.event_time) - first) / span) * 242
                  }
                  cy={142 - (payment.amount / maxAmount) * 128}
                  r="3.5"
                  fill={channelColors[payment.channel]}
                  fillOpacity="0.7"
                >
                  <title>{`${payment.source_account_id} to ${payment.destination_account_id}: ${money(payment.amount)}, ${payment.channel}`}</title>
                </circle>
              ))}
              <text x="64" y="162">
                {new Date(first).toLocaleTimeString()}
              </text>
              <text x="312" y="162" textAnchor="end">
                {new Date(first + span).toLocaleTimeString()}
              </text>
            </svg>
            <p className="insight-legend">
              {Object.entries(channelColors).map(([channel, color]) => (
                <span key={channel}>
                  <i style={{ background: color }} />
                  {channel}
                </span>
              ))}
            </p>
          </>
        ) : (
          empty
        )}
      </section>
      <section className="panel">
        <div className="section-heading">
          <div>
            <h2>Alerts by rule and severity</h2>
            <p>{alerts.length} screening signals in this data mode</p>
          </div>
        </div>
        {alerts.length ? (
          <>
            <div className="rule-chart">
              {(["FAN_IN", "FAN_OUT"] as const).map((rule) => {
                const matching = alerts.filter((alert) => alert.rule === rule);
                const high = matching.filter(
                  (alert) => alert.severity === "high",
                ).length;
                const medium = matching.length - high;
                return (
                  <div key={rule}>
                    <span>
                      {rule.replace("_", " ")}
                      <strong>
                        {high} high · {medium} medium
                      </strong>
                    </span>
                    <div className="rule-track" aria-hidden="true">
                      <i
                        className="rule-high"
                        style={{ width: `${(high / alerts.length) * 100}%` }}
                      />
                      <i
                        className="rule-medium"
                        style={{ width: `${(medium / alerts.length) * 100}%` }}
                      />
                    </div>
                  </div>
                );
              })}
            </div>
            <p className="insight-legend">
              <span>
                <i className="rule-high" />
                high
              </span>
              <span>
                <i className="rule-medium" />
                medium
              </span>
            </p>
          </>
        ) : (
          <p className="insight-empty">No alerts yet.</p>
        )}
      </section>
      <section className="panel">
        <div className="section-heading">
          <div>
            <h2>Flagged value by account</h2>
            <p>Alerted synthetic USD · top 8 accounts in this data mode</p>
          </div>
        </div>
        {flagged.length ? (
          <>
            <div className="rule-chart">
              {flagged.map((row) => {
                const detail = `${row.account}: fan in ${money(row.FAN_IN)}, fan out ${money(row.FAN_OUT)}`;
                return (
                  <Tooltip key={row.account} content={detail}>
                    <div tabIndex={0} role="img" aria-label={detail}>
                      <span>
                        {short(row.account)}
                        <strong>{money(row.FAN_IN + row.FAN_OUT)}</strong>
                      </span>
                      <div className="rule-track">
                        <i
                          className="rule-in"
                          style={{
                            width: `${(row.FAN_IN / maxFlagged) * 100}%`,
                          }}
                        />
                        <i
                          className="rule-out"
                          style={{
                            width: `${(row.FAN_OUT / maxFlagged) * 100}%`,
                          }}
                        />
                      </div>
                    </div>
                  </Tooltip>
                );
              })}
            </div>
            {ruleLegend}
          </>
        ) : (
          <p className="insight-empty">No alerts yet.</p>
        )}
      </section>
      <section className="panel">
        <div className="section-heading">
          <div>
            <h2>Alerts by detection window</h2>
            <p>Latest 12 windows with alerts · window start time</p>
          </div>
        </div>
        {timeline.length ? (
          <>
            <div className="window-chart">
              {timeline.map((row) => {
                const detail = `${row.start}: ${row.FAN_IN} fan in, ${row.FAN_OUT} fan out`;
                return (
                  <div
                    key={row.start}
                    tabIndex={0}
                    role="img"
                    aria-label={detail}
                    title={detail}
                  >
                    <strong>{row.FAN_IN + row.FAN_OUT}</strong>
                    <span className="window-bar">
                      <i
                        className="rule-out"
                        style={{
                          height: `${(row.FAN_OUT / maxWindow) * 100}%`,
                        }}
                      />
                      <i
                        className="rule-in"
                        style={{ height: `${(row.FAN_IN / maxWindow) * 100}%` }}
                      />
                    </span>
                    <small>
                      {oneDay
                        ? row.start.slice(11, 16)
                        : row.start.slice(5, 16)}
                    </small>
                  </div>
                );
              })}
            </div>
            {ruleLegend}
          </>
        ) : (
          <p className="insight-empty">No alerts yet.</p>
        )}
      </section>
    </div>
  );
}
