import { z } from "zod";
import { AppError } from "./domain.js";

const exchangeSchema = z.object({
  access_token: z.string().min(1),
  token_type: z.string().refine((value) => value.toLowerCase() === "bearer"),
  expires_in: z.number().int().min(120).max(86400),
});

export function createTokenProvider(config, { request, now = Date.now } = {}) {
  let cached;
  let pending;
  return {
    configured:
      config.mode === "jwt"
        ? !!config.jwt
        : !!(config.url && config.clientId && config.clientSecret),
    async getToken() {
      if (config.mode === "jwt") {
        if (!config.jwt)
          throw new AppError(
            503,
            "JWT fallback selected but AWC_JWT is missing.",
          );
        return config.jwt;
      }
      if (!config.url || !config.clientId || !config.clientSecret) {
        throw new AppError(
          503,
          "Set AWC_TOKEN_URL, AWC_CLIENT_ID and AWC_CLIENT_SECRET for automatic access-key exchange, in .env or the owner-only data/private-awc-runtime.json.",
        );
      }
      if (cached && cached.expiresAt - 60000 > now()) return cached.token;
      if (!pending) {
        pending = (async () => {
          const startedAt = now();
          const data = exchangeSchema.parse(
            await request(config.url, {
              method: "POST",
              headers: {
                "Content-Type": "application/x-www-form-urlencoded",
                Authorization: `Basic ${Buffer.from(`${config.clientId}:${config.clientSecret}`).toString("base64")}`,
              },
              body: new URLSearchParams({
                grant_type: "client_credentials",
              }).toString(),
            }),
          );
          cached = {
            token: data.access_token,
            expiresAt: startedAt + data.expires_in * 1000,
          };
          return cached.token;
        })().finally(() => {
          pending = undefined;
        });
      }
      return pending;
    },
  };
}
