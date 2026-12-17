import { Injectable } from '@galaxy-stack/orbit-core';

export type UnhandledExceptionListener = (error: Error) => void;

/**
 * Central place where buses forward errors raised while dispatching events.
 * Errors that have no listener are re-thrown by the publishing call.
 */
@Injectable()
export class UnhandledExceptionBus {
  private readonly listeners = new Set<UnhandledExceptionListener>();

  /** Subscribe to unhandled bus errors; returns an unsubscribe function. */
  subscribe(listener: UnhandledExceptionListener): () => void {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  }

  /** True when at least one listener is attached. */
  hasListeners(): boolean {
    return this.listeners.size > 0;
  }

  publish(error: Error): void {
    if (this.listeners.size === 0) throw error;
    for (const listener of this.listeners) listener(error);
  }
}
