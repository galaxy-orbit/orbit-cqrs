import 'reflect-metadata';
import { Injectable, Optional, Inject, Container, Scope } from '@galaxy-stack/orbit-core';
import type { Type } from '@galaxy-stack/orbit-core';
import {
  getCommandHandlerMetadata,
  getQueryHandlerMetadata,
  getEventsHandlerMetadata,
  getSagaMetadata,
  type HandlerMetadataEntry,
} from './decorators';
import { CQRS_MODULE_OPTIONS } from './constants';
import {
  isSagaClass,
  normalizeSagaHost,
  type SagaHost,
} from './saga-host';

export interface ExplorerOptions {
  /** Explicitly registered handler classes or instances. */
  handlers?: any[];
  /** Explicitly registered saga classes or instances (also scanned from handlers). */
  sagas?: any[];
}

/** A handler binding discovered from decorators or manual registration. */
export interface HandlerBinding {
  /** Handler class (for DI resolution) or undefined when an instance was given. */
  handlerClass?: Type;
  /** Already-instantiated handler (explicit object handlers or resolved singletons). */
  instance?: any;
  /** Decorated message class (command, query or event). */
  message: Type;
  /** Optional discriminator id. */
  id?: string;
  /** Method to call when the decorator was applied to a method. */
  method?: string;
}

function isHandlerClass(cls: any): boolean {
  if (typeof cls !== 'function') return false;
  return (
    getCommandHandlerMetadata(cls).length > 0 ||
    getQueryHandlerMetadata(cls).length > 0 ||
    getEventsHandlerMetadata(cls).length > 0
  );
}

/**
 * Discovers CQRS handlers and sagas from the Orbit DI container (lazily, on
 * first use) and from explicit registrations. Kept per-module-options so
 * multiple isolated CqrsModule instances can coexist in tests.
 */
@Injectable()
export class ExplorerService {
  private explicitHandlers: any[] = [];
  private explicitSagas: any[] = [];
  private discovered: HandlerBinding[] | null = null;
  private discoveredSagas: SagaHost[] | null = null;
  private readonly container?: Container;

  constructor(
    @Optional() @Inject(Container) container?: Container,
    @Optional() @Inject(CQRS_MODULE_OPTIONS) options?: ExplorerOptions
  ) {
    this.container = container;
    if (options?.handlers) this.explicitHandlers.push(...options.handlers);
    if (options?.sagas) this.explicitSagas.push(...options.sagas);
  }

  /** Register a handler class or instance explicitly. */
  addHandler(handler: any): void {
    this.explicitHandlers.push(handler);
    this.discovered = null;
    this.discoveredSagas = null;
  }

  /** Register a saga class or instance explicitly. */
  addSaga(saga: any): void {
    this.explicitSagas.push(saga);
    this.discoveredSagas = null;
  }

  /** True when `handler` is a registered handler token/instance. */
  hasExplicit(handler: any): boolean {
    return this.explicitHandlers.includes(handler);
  }

  /** The container this explorer reads providers from, when available. */
  getContainer(): Container | undefined {
    return this.container;
  }

  private bindingsForClass(handlerClass: Type, instance?: any): HandlerBinding[] {
    const entries: HandlerMetadataEntry[] = [
      ...getCommandHandlerMetadata(handlerClass),
      ...getQueryHandlerMetadata(handlerClass),
      ...getEventsHandlerMetadata(handlerClass),
    ];
    return entries.map((entry) => ({
      handlerClass,
      instance,
      message: entry.message,
      id: entry.id,
      method: entry.method,
    }));
  }

  /**
   * Discover all handler bindings. Scans the DI container's provider map for
   * classes decorated with handler metadata, plus explicit registrations.
   */
  async discover(): Promise<HandlerBinding[]> {
    if (this.discovered) return this.discovered;

    const bindings: HandlerBinding[] = [];
    const seen = new Set<any>();

    const addClass = (cls: any) => {
      if (!isHandlerClass(cls) || seen.has(cls)) return;
      seen.add(cls);
      bindings.push(...this.bindingsForClass(cls));
    };
    const addInstance = (instance: any) => {
      if (!instance || seen.has(instance)) return;
      seen.add(instance);
      const ctor = typeof instance === 'function' ? instance : instance.constructor;
      if (!isHandlerClass(ctor)) return;
      bindings.push(...this.bindingsForClass(ctor, instance));
    };

    for (const handler of this.explicitHandlers) {
      if (isHandlerClass(handler)) addClass(handler);
      else if (typeof handler === 'object') addInstance(handler);
      else if (typeof handler === 'function') addClass(handler);
    }

    const providers = this.container?.providersMap;
    if (providers instanceof Map) {
      for (const token of [...providers.keys()]) {
        const wrapper: any = providers.get(token);
        const provider = wrapper?.provider;
        if (!provider) continue;

        // Class registered directly, e.g. providers: [AddItemHandler]
        if (typeof provider === 'function') {
          addClass(provider);
          continue;
        }
        // useClass: { provide: X, useClass: Handler }
        if (provider.useClass && isHandlerClass(provider.useClass)) {
          addClass(provider.useClass);
          continue;
        }
        // useValue: instance already present
        if (provider.useValue && typeof provider.useValue === 'object') {
          addInstance(provider.useValue);
          continue;
        }
        // Factory/existing providers: resolve to inspect the produced instance.
        if (typeof token === 'function' && isHandlerClass(token)) {
          addClass(token);
        }
      }
    }

    this.discovered = bindings;
    return bindings;
  }

  /**
   * Discover saga hosts from explicit registrations and the DI container's
   * provider map. Only classes/instances with `@Saga()` methods are returned.
   */
  async discoverSagas(): Promise<SagaHost[]> {
    if (this.discoveredSagas) return this.discoveredSagas;

    const hosts: SagaHost[] = [];
    const byClass = new Map<Function, SagaHost>();
    const seenInstances = new Set<any>();

    const addHost = (host: SagaHost | undefined) => {
      if (!host) return;
      const cls = host.sagaClass;
      const existing = cls ? byClass.get(cls) : undefined;
      if (existing) {
        // Prefer richer information discovered later (container token, wrapper,
        // resolved instance, non-default scope) without duplicating the host.
        if (host.token !== undefined && (existing.token === undefined || existing.token === existing.sagaClass)) {
          existing.token = host.token;
        }
        if (host.instance !== undefined && existing.instance === undefined) {
          existing.instance = host.instance;
        }
        if (host.wrapper !== undefined && existing.wrapper === undefined) {
          existing.wrapper = host.wrapper;
        }
        if (host.scope && host.scope !== Scope.DEFAULT && (!existing.scope || existing.scope === Scope.DEFAULT)) {
          existing.scope = host.scope;
        }
        return;
      }
      if (host.instance !== undefined && seenInstances.has(host.instance)) return;
      if (host.instance !== undefined) seenInstances.add(host.instance);
      if (cls) byClass.set(cls, host);
      hosts.push(host);
    };

    const considerExplicit = (entry: any) => {
      if (entry === null || entry === undefined) return;
      if (typeof entry !== 'function' && typeof entry !== 'object') return;
      addHost(normalizeSagaHost(entry, this.container));
    };

    for (const saga of this.explicitSagas) considerExplicit(saga);
    // Saga classes passed through the generic `handlers` list are also picked up.
    for (const handler of this.explicitHandlers) considerExplicit(handler);

    const providers = this.container?.providersMap;
    if (providers instanceof Map) {
      for (const [token, wrapper] of providers) {
        const wrapperAny: any = wrapper;
        const provider: any = wrapperAny?.provider;
        if (!provider) continue;

        let host: SagaHost | undefined;
        // Class registered directly: providers: [OrderSaga]
        if (typeof provider === 'function') {
          host = normalizeSagaHost(provider, this.container);
        }
        // useClass: { provide: X, useClass: OrderSaga }
        else if (provider.useClass) {
          host = normalizeSagaHost(provider.useClass, this.container);
        }
        // useValue: instance already present
        else if (provider.useValue && typeof provider.useValue === 'object') {
          host = normalizeSagaHost(provider.useValue, this.container);
        }
        // Factory/existing providers whose token carries saga metadata.
        else if (typeof token === 'function') {
          host = normalizeSagaHost(token, this.container);
        }
        if (!host) continue;

        host.token = token;
        if (wrapperAny?.scope && wrapperAny.scope !== Scope.DEFAULT) {
          host.scope = wrapperAny.scope;
        }
        addHost(host);
      }
    }

    this.discoveredSagas = hosts;
    return hosts;
  }

  /** Resolve a binding's handler instance through the container when needed. */
  async resolveInstance(binding: HandlerBinding): Promise<any> {
    if (binding.instance) return binding.instance;
    if (binding.handlerClass && this.container) {
      try {
        binding.instance = await this.container.resolve(binding.handlerClass);
        return binding.instance;
      } catch {
        // Unregistered handler class: construct directly (handlers without deps).
      }
    }
    if (binding.handlerClass) {
      binding.instance = new binding.handlerClass();
      return binding.instance;
    }
    return undefined;
  }

  /** Resolve a saga host instance through the container when needed. */
  async resolveSagaInstance(host: SagaHost): Promise<any> {
    if (host.instance) return host.instance;
    const token = host.token ?? host.sagaClass;
    if (token !== undefined && this.container) {
      try {
        host.instance = await this.container.resolve(token);
        return host.instance;
      } catch {
        // Fall back to direct construction for unregistered explicit hosts.
      }
    }
    if (host.sagaClass) {
      host.instance = new host.sagaClass();
      return host.instance;
    }
    return undefined;
  }

  /** Test helper: forget discovered handlers and sagas (explicit ones are kept). */
  reset(): void {
    this.discovered = null;
    this.discoveredSagas = null;
  }

  /** Test helper: forget discovered sagas only (explicit ones are kept). */
  resetSagas(): void {
    this.discoveredSagas = null;
  }
}