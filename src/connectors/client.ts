/** Options shared by every AWS connector. */
export interface ClientOptions {
  /** Request and connection timeout in ms (default: env `<SERVICE>_TIMEOUT`, `TIMEOUT`, else 1000). */
  timeout?: number;
  /** Extra AWS SDK client configuration (region, credentials, endpoint, ...). */
  additionalClientOpts?: Record<string, unknown>;
}

/** The AWS SDK client configuration for `options`: timeouts and 11 attempts with backoff. */
export function clientConfig(service: string, options: ClientOptions): Record<string, unknown> {
  const timeout =
    options.timeout ?? (Number(process.env[`${service.toUpperCase()}_TIMEOUT`]) || Number(process.env['TIMEOUT']) || 1000);
  const { requestHandler, ...rest } = options.additionalClientOpts ?? {};
  return {
    requestHandler: { requestTimeout: timeout, connectionTimeout: timeout, ...(requestHandler as object | undefined) },
    maxAttempts: 11,
    ...rest,
  };
}

const clients = new Map<string, Promise<unknown>>();
const identities = new WeakMap<object, number>();
let nextIdentity = 0;

/**
 * One client per service and configuration, created on first use and reused across
 * invocations. Objects in the configuration (credential providers, handlers) are compared
 * by identity.
 */
export function cachedClient<C>(service: string, config: Record<string, unknown>, create: () => Promise<C>): Promise<C> {
  const key = `${service}:${JSON.stringify(config, (_key, value: unknown) =>
    typeof value === 'function' || (typeof value === 'object' && value !== null && !isPlain(value))
      ? `#${identity(value as object)}`
      : value,
  )}`;
  let client = clients.get(key) as Promise<C> | undefined;
  if (!client) {
    client = create();
    clients.set(key, client);
    client.catch(() => clients.delete(key)); // a failed import can be retried
  }
  return client;
}

/** Forget every cached client (tests). */
export function clearClients(): void {
  clients.clear();
}

function isPlain(value: object): boolean {
  const proto: unknown = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null || Array.isArray(value);
}

function identity(value: object): number {
  let id = identities.get(value);
  if (id === undefined) identities.set(value, (id = nextIdentity++));
  return id;
}
