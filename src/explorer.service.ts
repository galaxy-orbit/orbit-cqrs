import 'reflect-metadata';
import { Injectable, Optional, Inject, Container } from '@galaxy-stack/orbit-core';
import type { Type } from '@galaxy-stack/orbit-core';
import {
  getCommandHandlerMetadata,
  getQueryHandlerMetadata,
  getEventsHandlerMetadata,
  type HandlerMetadataEntry,
} from './decorators';
import { CQRS_MODULE_OPTIONS } from './constants';

export interface ExplorerOptions {
  /** Explicitly registered handler classes or instances. */
  handlers?: any[];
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
 * Discovers CQRS handlers from the Orbit DI container (lazily, on first use)
 * and from explicit registrations. Kept per-module-options so multiple
 * isolated CqrsModule instances can coexist in tests.
 */
@Injectable()
export class ExplorerService {
  private explicitHandlers: any[] = [];
  private discovered: HandlerBinding[] | null = null;
  private readonly container?: Container;

  constructor(
    @Optional() @Inject(Container) container?: Container,
    @Optional() @Inject(CQRS_MODULE_OPTIONS) options?: ExplorerOptions
  ) {
    this.container = container;
    if (options?.handlers) this.explicitHandlers.push(...options.handlers);
  }

  /** Register a handler class or instance explicitly. */
  addHandler(handler: any): void {
    this.explicitHandlers.push(handler);
    this.discovered = null;
  }

  /** True when `handler` is a registered handler token/instance. */
  hasExplicit(handler: any): boolean {
    return this.explicitHandlers.includes(handler);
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

  /** Test helper: forget discovered handlers (explicit ones are kept). */
  reset(): void {
    this.discovered = null;
  }
}