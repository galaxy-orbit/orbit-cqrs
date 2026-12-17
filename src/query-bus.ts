import 'reflect-metadata';
import { Injectable, Optional, Inject } from '@galaxy-stack/orbit-core';
import type { Type } from '@galaxy-stack/orbit-core';
import { ExplorerService, type HandlerBinding } from './explorer.service';
import { UnhandledExceptionBus } from './unhandled-exception-bus';
import { QueryHandlerNotFoundException, InvalidQueryHandlerException } from './errors';
import type { IQuery, IQueryHandler } from './interfaces';

type QueryFactory = (query: any, ...args: any[]) => Promise<any> | any;

/**
 * Dispatches queries to the handler registered with `@QueryHandler()`.
 */
@Injectable()
export class QueryBus {
  private readonly factories = new Map<any, QueryFactory>();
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
    for (const handler of handlers) this.registerHandler(handler);
    this.bindings = null;
  }

  /** Register one handler class or instance. */
  registerHandler(handler: any): void {
    this.explorer.addHandler(handler);
    this.bindings = null;
  }

  /** True when at least one handler is bound to the query class. */
  hasHandler(queryClass: Type): boolean {
    return this.factories.has(queryClass);
  }

  private async ensureBindings(): Promise<HandlerBinding[]> {
    if (!this.bindings) {
      this.bindings = await this.explorer.discover();
    }
    return this.bindings;
  }

  private queryName(query: any): string {
    return query?.constructor?.name || 'UnknownQuery';
  }

  private async findHandler(query: any): Promise<QueryFactory | undefined> {
    const queryClass = query?.constructor;
    const queryId: string | undefined = (query as any)?.queryId;
    const cacheKey = queryId === undefined ? queryClass : `${queryClass.name}#${queryId}`;
    const cached = this.factories.get(queryClass) ?? this.factories.get(cacheKey);
    if (cached && (queryId === undefined || this.factories.has(cacheKey))) return cached;

    const bindings = await this.ensureBindings();
    const candidates = bindings.filter(
      (b) =>
        b.message === queryClass &&
        (queryId === undefined || b.id === undefined || b.id === queryId)
    );
    if (candidates.length === 0) return undefined;

    const binding = (queryId !== undefined && candidates.find((b) => b.id === queryId)) || candidates[0];

    const factory: QueryFactory = async (q: any, ...args: any[]) => {
      const instance = await this.explorer!.resolveInstance(binding);
      if (binding.method) {
        const fn = instance?.[binding.method];
        if (typeof fn !== 'function') {
          throw new InvalidQueryHandlerException(
            `Handler ${binding.handlerClass?.name ?? binding.instance?.constructor?.name} has no method "${binding.method}"`
          );
        }
        return fn.call(instance, q, ...args);
      }
      if (typeof instance?.execute !== 'function') throw new InvalidQueryHandlerException();
      return instance.execute(q, ...args);
    };
    this.factories.set(queryId === undefined ? queryClass : cacheKey, factory);
    if (queryId === undefined) this.factories.set(queryClass, factory);
    return factory;
  }

  /** Execute a query and return the handler result. */
  async execute<TResult = any>(query: IQuery, ...args: any[]): Promise<TResult> {
    try {
      const handler = await this.findHandler(query);
      if (!handler) throw new QueryHandlerNotFoundException(this.queryName(query));
      return await handler(query, ...args);
    } catch (error) {
      if (
        this.unhandledExceptionBus?.hasListeners() &&
        !(error instanceof QueryHandlerNotFoundException)
      ) {
        this.unhandledExceptionBus.publish(error as Error);
      }
      throw error;
    }
  }

  /** Test helper: forget cached handler bindings. */
  reset(): void {
    this.factories.clear();
    this.bindings = null;
  }
}