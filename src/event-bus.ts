import 'reflect-metadata';
import { Injectable, Optional, Inject } from '@galaxy-stack/orbit-core';
import type { Type, OnModuleInit, OnModuleDestroy } from '@galaxy-stack/orbit-core';
import { Subject, Subscription, Observable, defer, EMPTY, filter, mergeMap, catchError, isObservable } from 'rxjs';
import { ExplorerService, type HandlerBinding } from './explorer.service';
import { UnhandledExceptionBus } from './unhandled-exception-bus';
import { CommandBus } from './command-bus';
import { ObservableBus } from './observable-bus';
import {
  CommandHandlerNotFoundException,
  InvalidEventHandlerException,
  InvalidSagaException,
} from './errors';
import { assertStaticSagaHost, normalizeSagaHost, type SagaHost } from './saga-host';
import type { IEvent, ISaga } from './interfaces';

export type EventDispatcher = object | undefined;

/**
 * In-process event bus.
 *
 * - **Handlers**: handlers registered with `@EventsHandler(EventA, ...)` run
 *   sequentially in discovery order; failures are forwarded to
 *   `UnhandledExceptionBus` when it has listeners, otherwise re-thrown.
 * - **Observable stream**: the bus extends RxJS `Observable`, so sagas (and
 *   manual subscribers) can pipe published events with `ofType()`, `filter()`
 *   and other operators.
 * - **Sagas**: methods decorated with `@Saga()` are discovered from the DI
 *   container (or registered explicitly with `registerSagas()` /
 *   `registerSaga()`). Each saga receives the event stream and may emit
 *   commands, which are executed through `CommandBus.execute()`.
 */
@Injectable()
export class EventBus extends ObservableBus<IEvent> implements OnModuleInit, OnModuleDestroy {
  private bindings: HandlerBinding[] | null = null;
  private readonly explorer: ExplorerService;
  private readonly subscriptions: Subscription[] = [];
  /** Saga keys (per host class) already subscribed by `registerSagas()`. */
  private readonly registeredSagaKeys = new Map<Function, Set<string | symbol>>();
  /** Host classes already registered without a class (manual function sagas). */
  private sagasRegistered = false;
  private destroyed = false;
  private sagaDiscovery?: Promise<void>;
  private resolvedCommandBus?: CommandBus;

  constructor(
    @Optional() @Inject(ExplorerService) explorer?: ExplorerService,
    @Optional() @Inject(UnhandledExceptionBus)
    private readonly unhandledExceptionBus?: UnhandledExceptionBus,
    @Optional() @Inject(CommandBus) private readonly commandBus?: CommandBus
  ) {
    super();
    this.explorer = explorer ?? new ExplorerService();
  }

  /** Register handler classes or instances manually. */
  register(handlers: any[] = []): void {
    for (const handler of handlers) {
      this.explorer.addHandler(handler);
    }
    this.bindings = null;
    // A newly registered handler may be a saga host; allow lazy discovery to
    // pick it up on the next publish.
    this.sagasRegistered = false;
  }

  /**
   * Register saga hosts manually. Accepts Nest-style instance wrappers
   * (`{ metatype, instance, isDependencyTreeStatic?() }`), saga classes and
   * saga instances. Hosts that already carry an instance are subscribed
   * synchronously; class-only hosts are resolved through the DI container and
   * the returned promise resolves once they are subscribed.
   *
   * Throws `UnsupportedSagaScopeException` for request/transient-scoped hosts
   * (synchronously, like NestJS) and `InvalidSagaException` when a saga does
   * not return an Observable.
   */
  registerSagas(sagas: any[] = []): Promise<void> | void {
    const container = this.explorer.getContainer();
    const hosts: SagaHost[] = [];
    for (const entry of sagas) {
      const host = normalizeSagaHost(entry, container);
      if (!host) continue;
      assertStaticSagaHost(host, container);
      hosts.push(host);
    }

    // Subscribe hosts whose instance is available right away (pre-instantiated
    // wrappers or already-resolved container singletons) synchronously, so
    // synchronous callers observe effects immediately after this call.
    const pending: SagaHost[] = [];
    for (const host of hosts) {
      const instance = host.instance ?? this.tryGetSagaInstance(host);
      if (instance) this.registerSagaHost(host, instance);
      else pending.push(host);
    }
    if (pending.length === 0) return;

    return (async () => {
      for (const host of pending) {
        const instance = await this.explorer.resolveSagaInstance(host);
        if (!instance) {
          throw new InvalidSagaException(
            `Could not resolve saga host "${host.sagaClass?.name ?? 'unknown'}"`
          );
        }
        this.registerSagaHost(host, instance);
      }
    })();
  }

  /**
   * Register a saga function. The function is called with the event bus (an
   * `Observable<IEvent>`) and must return an `Observable` of commands. Truthy
   * values emitted by the returned stream are executed through `CommandBus`.
   *
   * @param saga Saga function (already bound, or pass `context`).
   * @param context Optional `this` to bind the saga function to.
   */
  registerSaga(saga: ISaga | ((events$: Observable<IEvent>) => any), context?: any): void {
    if (typeof saga !== 'function') {
      throw new InvalidSagaException();
    }
    const sagaFn: any = context !== undefined ? saga.bind(context) : saga;
    const sagaName: string = sagaFn.name || 'saga';

    const stream$ = sagaFn(this);
    if (!isObservable(stream$) && !(stream$ instanceof Observable)) {
      throw new InvalidSagaException();
    }

    const subscription = (stream$ as Observable<any>)
      .pipe(
        filter((value: any) => !!value),
        catchError((error: any) => {
          this.handleSagaError(sagaName, error);
          return EMPTY;
        }),
        mergeMap((command: any) =>
          defer(() => this.executeSagaCommand(command)).pipe(
            catchError((error: any) => {
              this.handleSagaCommandError(sagaName, command, error);
              return EMPTY;
            })
          )
        )
      )
      .subscribe({
        error: (error: any) => this.handleSagaError(sagaName, error),
      });

    this.subscriptions.push(subscription);
  }

  /** Register one host's decorated saga methods with an already-resolved instance. */
  private registerSagaHost(host: SagaHost, instance: any): void {
    const cls = host.sagaClass;
    let keys = cls ? this.registeredSagaKeys.get(cls) : undefined;
    for (const key of host.methods) {
      if (cls && keys?.has(key)) continue;
      const raw = instance?.[key as any];
      if (typeof raw !== 'function') {
        throw new InvalidSagaException(
          `Invalid saga. Saga "${String(key)}" must be a function returning an Observable stream.`
        );
      }
      const bound = raw.bind(instance);
      try {
        Object.defineProperty(bound, 'name', { value: String(key), configurable: true });
      } catch {
        // Function name is non-configurable in some engines; harmless.
      }
      this.registerSaga(bound);
      if (cls) {
        if (!keys) {
          keys = new Set<string | symbol>();
          this.registeredSagaKeys.set(cls, keys);
        }
        keys.add(key);
      }
    }
  }

  /** Synchronously obtain a saga instance when possible (no DI side effects). */
  private tryGetSagaInstance(host: SagaHost): any {
    if (host.wrapper?.instance !== undefined) return host.wrapper.instance;
    const container = this.explorer.getContainer();
    const token = host.token ?? host.sagaClass;
    if (container && token !== undefined) {
      try {
        return container.get(token);
      } catch {
        return undefined;
      }
    }
    if (!container && host.sagaClass) {
      try {
        return new host.sagaClass();
      } catch {
        return undefined;
      }
    }
    return undefined;
  }

  private async ensureSagasRegistered(): Promise<void> {
    // After onModuleDestroy(), auto-discovery stays off so closed apps do not
    // silently re-subscribe sagas; explicit registerSaga()/registerSagas() still work.
    if (this.sagasRegistered || this.destroyed) return;
    if (!this.sagaDiscovery) {
      this.sagaDiscovery = (async () => {
        const hosts = await this.explorer.discoverSagas();
        // Register discovered hosts one by one: an unsupported (request-scoped)
        // or misconfigured saga host is logged and skipped so the remaining
        // sagas and normal event handlers keep working.
        for (const host of hosts) {
          try {
            await this.registerSagas([host]);
          } catch (error) {
            console.error(
              `[orbit-cqrs] Skipping saga host "${host.sagaClass?.name ?? 'unknown'}":`,
              error
            );
          }
        }
        this.sagasRegistered = true;
      })()
        .catch((error) => {
          // Discovery/registration failure (e.g. a request-scoped saga) should
          // not poison later publishes; mark as attempted so handlers still run.
          this.sagasRegistered = true;
          throw error;
        })
        .finally(() => {
          this.sagaDiscovery = undefined;
        });
    }
    return this.sagaDiscovery;
  }

  private async ensureBindings(): Promise<HandlerBinding[]> {
    if (!this.bindings) {
      this.bindings = await this.explorer.discover();
    }
    return this.bindings;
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
    try {
      await this.ensureSagasRegistered();
    } catch (error) {
      // Saga registration failures (e.g. unsupported request-scoped saga hosts)
      // must not prevent event dispatch or crash the publisher.
      console.error('[orbit-cqrs] Failed to register sagas:', error);
    }
    // Broadcast to Observable subscribers (sagas, manual observers) before
    // running handlers, mirroring Nest's publish-to-subject semantics.
    this._subject$.next(event);
    return this.dispatch(event, dispatcher);
  }

  /** Publish events sequentially. */
  async publishAll<TEvent extends IEvent = IEvent>(
    events: TEvent[],
    dispatcher?: EventDispatcher
  ): Promise<void> {
    for (const event of events) {
      await this.publish(event, dispatcher);
    }
  }

  /** Number of handlers bound to an event class (after discovery). */
  async handlerCount(eventClass: Type): Promise<number> {
    const bindings = await this.ensureBindings();
    return bindings.filter((b) => b.message === eventClass).length;
  }

  private async resolveCommandBus(): Promise<CommandBus | undefined> {
    if (this.commandBus) return this.commandBus;
    if (this.resolvedCommandBus) return this.resolvedCommandBus;
    const container = this.explorer.getContainer();
    if (
      container &&
      typeof container.resolve === 'function' &&
      typeof container.has === 'function' &&
      container.has(CommandBus)
    ) {
      try {
        this.resolvedCommandBus = await container.resolve(CommandBus);
        return this.resolvedCommandBus;
      } catch {
        // Resolution failed: fall through to an explorer-backed CommandBus.
      }
    }
    if (!container) {
      this.resolvedCommandBus = new CommandBus(this.explorer, this.unhandledExceptionBus);
      return this.resolvedCommandBus;
    }
    return undefined;
  }

  private async executeSagaCommand(command: any): Promise<any> {
    const commandBus = await this.resolveCommandBus();
    if (!commandBus) {
      throw new Error(
        'Saga emitted a command but no CommandBus is available. Register it or inject CommandBus into EventBus.'
      );
    }
    return commandBus.execute(command);
  }

  /**
   * Report a saga stream error. Forwarded to `UnhandledExceptionBus` when it
   * has listeners; otherwise logged, so a misbehaving saga never crashes the
   * process or breaks event publication.
   */
  private handleSagaError(sagaName: string, error: unknown): void {
    this.reportSagaError(error, `Saga "${sagaName}" has thrown an unhandled exception.`);
  }

  /**
   * Report a command-triggered-by-saga error. `CommandBus.execute()` already
   * forwards handler failures to its own `UnhandledExceptionBus` and rethrows;
   * only report when it did not, to avoid duplicate notifications.
   */
  private handleSagaCommandError(sagaName: string, command: any, error: unknown): void {
    if (!(error instanceof CommandHandlerNotFoundException)) {
      const commandBus = this.commandBus ?? this.resolvedCommandBus;
      const commandUnhandled = commandBus?.getUnhandledExceptionBus?.();
      // CommandBus.execute() already forwards handler failures to the same
      // UnhandledExceptionBus instance; don't report them twice.
      if (
        commandUnhandled &&
        commandUnhandled === this.unhandledExceptionBus &&
        commandUnhandled.hasListeners()
      ) {
        return;
      }
    }
    const commandName = (command as any)?.constructor?.name ?? String(command);
    this.reportSagaError(
      error,
      `Command "${commandName}" triggered by saga "${sagaName}" has thrown an unhandled exception.`
    );
  }

  private reportSagaError(error: unknown, message: string): void {
    const err = error instanceof Error ? error : new Error(String(error));
    if (this.unhandledExceptionBus?.hasListeners()) {
      try {
        this.unhandledExceptionBus.publish(err);
      } catch (publishError) {
        console.error(`[orbit-cqrs] ${message}`, publishError);
      }
      return;
    }
    // No listener: surface via console but never throw from the saga stream.
    console.error(`[orbit-cqrs] ${message}`, err);
  }

  private clearSagaSubscriptions(): void {
    for (const subscription of this.subscriptions.splice(0)) {
      try {
        subscription.unsubscribe();
      } catch {
        // Ignore teardown errors.
      }
    }
    this.registeredSagaKeys.clear();
    this.resolvedCommandBus = undefined;
  }

  /** Lifecycle hook: discover and subscribe sagas when the app starts. */
  async onModuleInit(): Promise<void> {
    this.destroyed = false;
    await this.ensureSagasRegistered();
  }

  /** Lifecycle hook: unsubscribe every saga stream. */
  onModuleDestroy(): void {
    this.destroyed = true;
    this.clearSagaSubscriptions();
    this.sagasRegistered = false;
    this.sagaDiscovery = undefined;
  }

  /** Test helper: forget cached handler/saga bindings and unsubscribe sagas. */
  reset(): void {
    this.bindings = null;
    this.clearSagaSubscriptions();
    this.sagasRegistered = false;
    this.destroyed = false;
    this.sagaDiscovery = undefined;
    this.explorer.resetSagas();
  }
}