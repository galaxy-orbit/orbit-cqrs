import 'reflect-metadata';
import { Injectable, Optional, Inject } from '@galaxy-stack/orbit-core';
import type { Type } from '@galaxy-stack/orbit-core';
import { ExplorerService, type HandlerBinding } from './explorer.service';
import { UnhandledExceptionBus } from './unhandled-exception-bus';
import { InvalidEventHandlerException } from './errors';
import type { IEvent } from './interfaces';

export type EventDispatcher = object | undefined;

/**
 * In-process event bus. Handlers registered with `@EventsHandler(EventA, ...)`
 * run sequentially in discovery order; failures are forwarded to
 * `UnhandledExceptionBus` when it has listeners, otherwise re-thrown.
 */
@Injectable()
export class EventBus {
  private bindings: HandlerBinding[] | null = null;
  private readonly explorer: ExplorerService;

  constructor(
    @Optional() @Inject(ExplorerService) explorer?: ExplorerService,
    @Optional() @Inject(UnhandledExceptionBus) private readonly unhandledExceptionBus?: UnhandledExceptionBus
  ) {
    this.explorer = explorer ?? new ExplorerService();
  }

  /** Register handler classes or instances manually. */
  register(handlers: any[] = []): void {
    for (const handler of handlers) {
      this.explorer.addHandler(handler);
    }
    this.bindings = null;
  }

  private async ensureBindings(): Promise<HandlerBinding[]> {
    if (!this.bindings) {
      this.bindings = await this.explorer.discover();
    }
    return this.bindings;
  }

  private eventName(event: any): string {
    return (event as any)?.name || event?.constructor?.name || 'UnknownEvent';
  }

  private async dispatch(event: any, dispatcher?: EventDispatcher): Promise<void> {
    const eventClass: Type = event?.constructor;
    const bindings = await this.ensureBindings();
    const handlers = bindings.filter((b) => b.message === eventClass);
    for (const binding of handlers) {
      try {
        const instance = await this.explorer!.resolveInstance(binding);
        let fn: Function | undefined;
        if (binding.method) {
          fn = instance?.[binding.method];
        } else if (typeof instance?.handle === 'function') {
          fn = instance.handle;
        } else if (typeof instance === 'function') {
          fn = instance;
        }
        if (typeof fn !== 'function') throw new InvalidEventHandlerException();
        await fn.call(instance, event, dispatcher);
      } catch (error) {
        if (this.unhandledExceptionBus?.hasListeners()) {
          this.unhandledExceptionBus.publish(error as Error);
        } else {
          throw error;
        }
      }
    }
  }

  /** Publish one event. Awaits every matching handler. */
  async publish<TEvent extends IEvent = IEvent>(event: TEvent, dispatcher?: EventDispatcher): Promise<void> {
    return this.dispatch(event, dispatcher);
  }

  /** Publish events sequentially. */
  async publishAll<TEvent extends IEvent = IEvent>(
    events: TEvent[],
    dispatcher?: EventDispatcher
  ): Promise<void> {
    for (const event of events) {
      await this.dispatch(event, dispatcher);
    }
  }

  /** Number of handlers bound to an event class (after discovery). */
  async handlerCount(eventClass: Type): Promise<number> {
    const bindings = await this.ensureBindings();
    return bindings.filter((b) => b.message === eventClass).length;
  }

  /** Test helper: forget cached handler bindings. */
  reset(): void {
    this.bindings = null;
  }
}