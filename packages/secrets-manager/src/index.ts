import { GetSecretValueCommand, SecretsManagerClient } from '@aws-sdk/client-secrets-manager';
import { cachedClient, clientConfig, type ClientOptions } from '@ryvulet/core';

/** Options for {@link getSecrets}. */
export interface GetSecretsOptions extends ClientOptions {
  /** The secret (default: env `${PROJECT}/${STAGE}`). */
  secretId?: string;
  /** Decode the secret's string (default: base64 of JSON). */
  decode?: (secretString: string) => object;
}

const secrets = new Map<string, Promise<object>>();

/**
 * Get a service's secrets and combine them with `options`, e.g. to pass to its pipelines:
 * `const opt = await getSecrets<{ apiKey: string }>(OPTIONS)`. A service keeps all its
 * secrets in one secret, to make one request. Each secret is read once and kept for the life
 * of the Lambda container (a failed read is tried again next time).
 */
export async function getSecrets<T extends object, O extends object = GetSecretsOptions>(options: O & GetSecretsOptions = {} as O): Promise<O & T> {
  const secretId = options.secretId ?? `${process.env['PROJECT']}/${process.env['STAGE']}`;
  let secret = secrets.get(secretId);
  if (!secret) {
    const config = clientConfig('secretsmgr', options);
    const client = cachedClient('secretsmgr', config, () => new SecretsManagerClient(config));
    const decode = options.decode ?? ((s: string): object => JSON.parse(Buffer.from(s, 'base64').toString()) as object);
    secret = client.send(new GetSecretValueCommand({ SecretId: secretId })).then((data) => {
      if (data.SecretString === undefined) throw new Error(`Secret ${secretId} has no SecretString`);
      return decode(data.SecretString);
    });
    secrets.set(secretId, secret);
    secret.catch(() => secrets.delete(secretId));
  }
  return { ...options, ...((await secret) as T) };
}

/** Forget the secrets read so far, so the next {@link getSecrets} reads them again (e.g. after rotating them, or in tests). */
export function clearSecrets(): void {
  secrets.clear();
}
