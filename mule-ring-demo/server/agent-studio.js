import { AppError, draftSchema } from "./domain.js";

// A deployed Agent Studio agent is reached through its chat API: create a
// session, run one turn (server-sent events), then read the saved reply.
export async function runStudioAgent(
  { chatUrl, token, model, input },
  fetchImpl = fetch,
) {
  const signal = AbortSignal.timeout(150000);
  const call = async (path, method = "GET", body) => {
    let response;
    try {
      response = await fetchImpl(`${chatUrl}/api${path}`, {
        method,
        headers: {
          Authorization: `Bearer ${token}`,
          ...(body ? { "Content-Type": "application/json" } : {}),
        },
        body: body && JSON.stringify(body),
        redirect: "manual",
        signal,
      });
      if (!response.ok)
        throw new AppError(
          502,
          `Agent Studio returned HTTP ${response.status}. Check the agent deployment and your access.`,
        );
      return await response.text();
    } catch (error) {
      if (error instanceof AppError) throw error;
      throw new AppError(502, "Agent Studio request failed or timed out.");
    }
  };
  const json = async (...args) => {
    try {
      return JSON.parse(await call(...args));
    } catch (error) {
      if (error instanceof AppError) throw error;
      throw new AppError(
        502,
        "Agent Studio did not return JSON. An SSO page is not a successful integration.",
      );
    }
  };
  const { id } = await json("/sessions", "POST", { agentName: "bundle" });
  if (!id) throw new AppError(502, "Agent Studio did not create a session.");
  const session = `/sessions/${encodeURIComponent(id)}`;
  try {
    const stream = await call("/agents/bundle/run", "POST", {
      input,
      sessionId: id,
      ...(model ? { model } : {}),
    });
    const events = stream.split("\n").flatMap((line) => {
      if (!line.startsWith("data: ")) return [];
      try {
        return [JSON.parse(line.slice(6))];
      } catch {
        return [];
      }
    });
    const failed = events.find((event) => event.type === "agent:error");
    if (failed)
      throw new AppError(
        502,
        `Agent Studio run failed (${String(failed.code || "unknown").slice(0, 60)}). Check the model and the agent's conversation limit.`,
      );
    const end = events.findLast((event) => event.type === "agent:end");
    if (!end)
      throw new AppError(502, "Agent Studio run ended without a result.");
    const { messages = [] } = await json(`${session}/messages`);
    const usage = await json(`${session}/usage`);
    return draftSchema.parse({
      narrative: messages.findLast((m) => m.type === "assistant")?.content,
      model: usage.model,
      invocation_id: end.runId,
    });
  } finally {
    // Open conversations count against the deployment's concurrency limit.
    await call(session, "DELETE").catch(() => {});
  }
}
