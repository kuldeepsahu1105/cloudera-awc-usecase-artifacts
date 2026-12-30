import { useEffect, useMemo, useRef, useState } from "react";
import {
  ArrowDownUp,
  ChevronLeft,
  ChevronRight,
  Download,
  Search,
  X,
} from "lucide-react";
import type { Payment } from "./types";
import { paymentsCsv, paymentView, type SortKey } from "./table";
import { downloadText } from "./download";

export const money = (value: number) =>
  new Intl.NumberFormat("en-US", {
    style: "currency",
    currency: "USD",
    maximumFractionDigits: 0,
  }).format(value);
export function PaymentsTable({
  rows,
  title,
  source,
  dataMode,
}: {
  rows: Payment[];
  title: string;
  source: string;
  dataMode: string;
}) {
  const [search, setSearch] = useState("");
  const [channel, setChannel] = useState("all");
  const [sort, setSort] = useState<SortKey>("event_time");
  const [ascending, setAscending] = useState(false);
  const [page, setPage] = useState(0);
  const [size, setSize] = useState(8);
  const [selection, setSelection] = useState(new Set<string>());
  const selectAll = useRef<HTMLInputElement>(null);
  const filtered = useMemo(
    () => paymentView(rows, search, channel, sort, ascending),
    [rows, search, channel, sort, ascending],
  );
  const pages = Math.max(1, Math.ceil(filtered.length / size));
  const currentPage = Math.min(page, pages - 1);
  const visible = filtered.slice(currentPage * size, (currentPage + 1) * size);
  const visibleIds = new Set(rows.map((row) => row.event_id));
  const selectedCount = [...selection].filter((id) =>
    visibleIds.has(id),
  ).length;
  const allChecked =
    visible.length > 0 && visible.every((row) => selection.has(row.event_id));
  useEffect(() => {
    if (selectAll.current)
      selectAll.current.indeterminate =
        !allChecked && visible.some((row) => selection.has(row.event_id));
  }, [selection, visible, allChecked]);
  function toggle(id: string) {
    setSelection((previous) => {
      const next = new Set(previous);
      if (next.has(id)) next.delete(id);
      else next.add(id);
      return next;
    });
  }
  function sortBy(key: SortKey) {
    setAscending(key === sort ? !ascending : true);
    setSort(key);
    setPage(0);
  }
  function clear() {
    setSearch("");
    setChannel("all");
    setPage(0);
    setSelection(new Set());
  }
  const header = (key: SortKey, text: string) => (
    <th
      aria-sort={
        sort === key ? (ascending ? "ascending" : "descending") : "none"
      }
    >
      <button className="sort-button" onClick={() => sortBy(key)}>
        {text}
        <ArrowDownUp size={13} />
      </button>
    </th>
  );
  return (
    <section className="panel data-panel">
      <div className="section-heading">
        <div>
          <h2>{title}</h2>
          <p>{source}</p>
        </div>
        <span className="quiet-label">{rows.length} records</span>
      </div>
      <div className="table-tools">
        <label className="search">
          <Search size={16} />
          <span className="sr-only">Search payment events</span>
          <input
            value={search}
            onChange={(event) => {
              setSearch(event.target.value);
              setPage(0);
            }}
            placeholder="Search account or event ID..."
          />
        </label>
        <label className="filter-label">
          Channel
          <select
            value={channel}
            onChange={(event) => {
              setChannel(event.target.value);
              setPage(0);
            }}
          >
            <option value="all">All channels</option>
            <option value="mobile">Mobile</option>
            <option value="web">Web</option>
            <option value="branch">Branch</option>
          </select>
        </label>
        <button className="text-button" onClick={clear}>
          <X size={14} />
          Clear view
        </button>
        <button
          className="text-button"
          disabled={!filtered.length}
          onClick={() =>
            downloadText(
              `axon-${dataMode}-filtered-payments.csv`,
              paymentsCsv(filtered, dataMode),
              "text/csv;charset=utf-8",
            )
          }
        >
          <Download size={14} />
          Export filtered CSV
        </button>
        <span className="selection-count" role="status">
          {selectedCount} selected · view only
        </span>
      </div>
      <div className="table-scroll">
        <table>
          <caption className="sr-only">
            {title}. Search, filters, sorting, pagination and selection only
            affect this view, never source data.
          </caption>
          <thead>
            <tr>
              <th>
                <input
                  ref={selectAll}
                  type="checkbox"
                  aria-label="Select payments on this page"
                  checked={allChecked}
                  disabled={!visible.length}
                  onChange={() =>
                    setSelection((previous) => {
                      const next = new Set(previous);
                      visible.forEach((row) =>
                        allChecked
                          ? next.delete(row.event_id)
                          : next.add(row.event_id),
                      );
                      return next;
                    })
                  }
                />
              </th>
              {header("event_time", "Event time")}
              {header("source_account_id", "Source account")}
              {header("destination_account_id", "Destination account")}
              {header("amount", "Amount")}
              <th>Channel</th>
              <th>Event ID</th>
            </tr>
          </thead>
          <tbody>
            {visible.map((row) => (
              <tr
                key={row.event_id}
                className={selection.has(row.event_id) ? "selected-row" : ""}
              >
                <td>
                  <input
                    aria-label={`Select ${row.event_id}`}
                    type="checkbox"
                    checked={selection.has(row.event_id)}
                    onChange={() => toggle(row.event_id)}
                  />
                </td>
                <td className="numeric" title={row.event_time}>
                  {new Date(row.event_time).toLocaleTimeString()}
                </td>
                <td className="account">{row.source_account_id}</td>
                <td className="account">{row.destination_account_id}</td>
                <td className="numeric amount">{money(row.amount)}</td>
                <td>
                  <span className="channel">{row.channel}</span>
                </td>
                <td className="event-id">{row.event_id}</td>
              </tr>
            ))}
          </tbody>
        </table>
        {!visible.length && (
          <div className="table-empty">
            <Search size={26} />
            <h3>
              {rows.length
                ? "No matching payments"
                : "Waiting for payment events"}
            </h3>
            <p>
              {rows.length
                ? "Change your search or clear the view filters."
                : "Generate an unsent synthetic batch, or connect Streams Messaging."}
            </p>
          </div>
        )}
      </div>
      <div className="table-footer">
        <span>
          {filtered.length
            ? `${currentPage * size + 1}–${Math.min((currentPage + 1) * size, filtered.length)}`
            : "0"}{" "}
          of {filtered.length} payments
        </span>
        <label>
          Rows per page
          <select
            value={size}
            onChange={(event) => {
              setSize(Number(event.target.value));
              setPage(0);
            }}
          >
            <option>8</option>
            <option>16</option>
            <option>32</option>
          </select>
        </label>
        <div className="pagination">
          <button
            aria-label="Previous page"
            disabled={currentPage === 0}
            onClick={() => setPage(currentPage - 1)}
          >
            <ChevronLeft size={17} />
          </button>
          <span>
            {currentPage + 1} / {pages}
          </span>
          <button
            aria-label="Next page"
            disabled={currentPage >= pages - 1}
            onClick={() => setPage(currentPage + 1)}
          >
            <ChevronRight size={17} />
          </button>
        </div>
      </div>
    </section>
  );
}
