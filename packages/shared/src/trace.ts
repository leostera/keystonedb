// Zero-overhead runtime trace hook for vitest-spock conformance verification.
// When no listener is registered (production), `KEYSTONE_TRACE.emit` is a single null check.

export type KeystoneTraceSpec =
  | "keystone-shard"
  | "keystone-router"
  | "keystone-read-cache"
  | "keystone-index"
  | "keystone-ttl"
  | "keystone-watch";

export interface KeystoneTraceEvent {
  readonly spec: KeystoneTraceSpec;
  readonly action: string;
  readonly detail: Readonly<Record<string, unknown>>;
}

export type KeystoneTraceListener = (event: KeystoneTraceEvent) => void;

export class KeystoneTraceBus {
  private listener: KeystoneTraceListener | null = null;

  setListener(listener: KeystoneTraceListener | null): void {
    this.listener = listener;
  }

  emit(spec: KeystoneTraceSpec, action: string, detail: Readonly<Record<string, unknown>>): void {
    if (this.listener !== null) {
      this.listener({ spec, action, detail });
    }
  }
}

export const KEYSTONE_TRACE = new KeystoneTraceBus();
