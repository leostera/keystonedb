// Capped exponential backoff used when a shard returns RETRY during a split.

export interface BackoffConfig {
  readonly baseDelayMs: number;
  readonly maxDelayMs: number;
  readonly factor: number;
  readonly maxExponent: number;
}

export const DEFAULT_BACKOFF_CONFIG: BackoffConfig = {
  baseDelayMs: 10,
  maxDelayMs: 250,
  factor: 2,
  maxExponent: 5,
};

export function backoffDelayMs(attempt: number, config: Partial<BackoffConfig> = {}): number {
  const baseDelayMs = config.baseDelayMs ?? DEFAULT_BACKOFF_CONFIG.baseDelayMs;
  const maxDelayMs = config.maxDelayMs ?? DEFAULT_BACKOFF_CONFIG.maxDelayMs;
  const factor = config.factor ?? DEFAULT_BACKOFF_CONFIG.factor;
  const maxExponent = config.maxExponent ?? DEFAULT_BACKOFF_CONFIG.maxExponent;
  const exponent = Math.min(Math.max(0, attempt), maxExponent);
  return Math.min(maxDelayMs, baseDelayMs * factor ** exponent);
}

export function createBackoffDelay(
  config: Partial<BackoffConfig> = {},
): (attempt: number) => Promise<void> {
  return async (attempt) => {
    const delayMs = backoffDelayMs(attempt, config);
    await new Promise((resolve) => setTimeout(resolve, delayMs));
  };
}

export const sleepBackoffDelay = createBackoffDelay();
