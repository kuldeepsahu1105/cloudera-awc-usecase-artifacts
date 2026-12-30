import { mkdir, readFile, rename, writeFile } from "node:fs/promises";
import path from "node:path";
import { AppError } from "./domain.js";

export async function createStore(directory) {
  await mkdir(directory, { recursive: true, mode: 0o700 });
  const file = path.join(directory, "workbench.json");
  let state = { payments: [], alerts: [], cases: [], published: [] };
  try {
    state = JSON.parse(await readFile(file, "utf8"));
    if (
      !["payments", "alerts", "cases", "published"].every((key) =>
        Array.isArray(state[key]),
      )
    ) {
      throw new Error("Invalid persisted workbench schema");
    }
  } catch (error) {
    if (error.code !== "ENOENT") throw error;
  }
  let pending = Promise.resolve();
  return {
    snapshot: () => structuredClone(state),
    update(mutator) {
      const task = pending.then(async () => {
        const next = structuredClone(state);
        const result = mutator(next);
        await writeFile(`${file}.tmp`, JSON.stringify(next), { mode: 0o600 });
        await rename(`${file}.tmp`, file);
        state = next;
        return result;
      });
      pending = task.catch(() => {});
      return task;
    },
  };
}

export async function ingest(store, type, record) {
  const key = type === "payments" ? "event_id" : "alert_id";
  await store.update((state) => {
    if (!state[type].some((item) => item[key] === record[key])) {
      state[type].unshift(record);
      state[type] = state[type].slice(0, 5000);
    }
  });
}

export async function approveCase(store, caseId, reviewer, note) {
  return store.update((state) => {
    const item = state.cases.find((entry) => entry.case_id === caseId);
    if (!item) throw new AppError(404, "Case not found.");
    if (item.status !== "draft")
      throw new AppError(409, "This case has already been approved.");
    item.status = "approved";
    item.approval = { reviewer, note, at: new Date().toISOString() };
    return item;
  });
}
