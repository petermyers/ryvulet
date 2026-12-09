/** Wait before retry `attempt` (1, 2, ...): `base` ms plus exponential backoff with jitter. */
export function backoff(base: number, attempt: number): Promise<void> {
  const delay = base + 2 ** attempt + Math.round(Math.random() * base);
  return new Promise((resolve) => setTimeout(resolve, delay));
}
