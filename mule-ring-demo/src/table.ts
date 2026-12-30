import type { Payment } from "./types";

export type SortKey =
  "event_time" | "source_account_id" | "destination_account_id" | "amount";
export function paymentView(
  rows: Payment[],
  search: string,
  channel: string,
  sort: SortKey,
  ascending: boolean,
) {
  return rows
    .filter(
      (row) =>
        (channel === "all" || row.channel === channel) &&
        `${row.event_id} ${row.source_account_id} ${row.destination_account_id}`
          .toLowerCase()
          .includes(search.toLowerCase()),
    )
    .sort((a, b) => {
      const left = a[sort],
        right = b[sort];
      return (
        (typeof left === "number" && typeof right === "number"
          ? left - right
          : String(left).localeCompare(String(right))) * (ascending ? 1 : -1)
      );
    });
}

export function paymentsCsv(rows: Payment[], dataMode: string) {
  const keys = [
    "event_id",
    "event_time",
    "source_account_id",
    "destination_account_id",
    "amount",
    "currency",
    "channel",
    "synthetic",
  ] as const;
  const cell = (value: string | number | boolean) => {
    const text = String(value);
    const safe = /^[=+\-@\t\r]/.test(text) ? `'${text}` : text;
    return `"${safe.replaceAll('"', '""')}"`;
  };
  return [
    ["data_mode", ...keys].map(cell).join(","),
    ...rows.map((row) =>
      [cell(dataMode), ...keys.map((key) => cell(row[key]))].join(","),
    ),
  ].join("\r\n");
}
