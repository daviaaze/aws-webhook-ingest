import { GetSecretValueCommand, type SecretsManagerClient } from "@aws-sdk/client-secrets-manager";

/**
 * Loads signing secrets from Secrets Manager and caches them in the execution
 * environment. The secret value may hold several secrets, one per line, so a
 * new secret can be added before the old one is removed (rotation).
 */
export function createSecretsProvider(
  client: Pick<SecretsManagerClient, "send">,
  secretId: string,
  opts: { ttlMs?: number; now?: () => number } = {},
): () => Promise<readonly string[]> {
  const ttlMs = opts.ttlMs ?? 5 * 60_000;
  const now = opts.now ?? Date.now;
  let cached: { secrets: readonly string[]; fetchedAt: number } | undefined;

  return async () => {
    if (cached && now() - cached.fetchedAt < ttlMs) return cached.secrets;
    const res = await client.send(new GetSecretValueCommand({ SecretId: secretId }));
    const secrets = (res.SecretString ?? "")
      .split("\n")
      .map((s) => s.trim())
      .filter(Boolean);
    if (secrets.length === 0) throw new Error("signing secret is empty");
    cached = { secrets, fetchedAt: now() };
    return secrets;
  };
}
