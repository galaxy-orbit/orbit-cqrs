import 'reflect-metadata';
import { Injectable, Optional, Inject } from '@galaxy-stack/orbit-core';
import type { Type } from '@galaxy-stack/orbit-core';
import { ExplorerService, type HandlerBinding } from './explorer.service';
import { UnhandledExceptionBus } from './unhandled-exception-bus';
import { CommandHandlerNotFoundException, InvalidCommandHandlerException } from './errors';
import type { ICommand, ICommandHandler } from './interfaces';

type CommandFactory = (command: any, ...args: any[]) => Promise<any> | any;

/**
 * Dispatches commands to the handler registered with `@CommandHandler()`.
 *
 * Handlers are discovered lazily from the DI container (or registered
 * explicitly with `register()` / `CqrsModule.forRoot({ handlers })`).
 */
@Injectable()
export class CommandBus {
  private readonly factories = new Map<any, CommandFactory>();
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

  /** True when at least one handler is bound to the command class. */
  hasHandler(commandClass: Type): boolean {
    return this.factories.has(commandClass);
  }

  /**
   * @internal The UnhandledExceptionBus errors are forwarded to, when one was
   * injected. Used by EventBus to avoid reporting saga-triggered command
   * failures twice.
   */
  getUnhandledExceptionBus(): UnhandledExceptionBus | undefined {
    return this.unhandledExceptionBus;
  }

  private async ensureBindings(): Promise<HandlerBinding[]> {
    if (!this.bindings) {
      this.bindings = await this.explorer.discover();
    }
    return this.bindings;
  }

  private commandName(command: any): string {
    return command?.constructor?.name || 'UnknownCommand';
  }

  private async findHandler(command: any): Promise<CommandFactory | undefined> {
    const commandClass = command?.constructor;
    const commandId: string | undefined = (command as any)?.commandId;
    // Cache key folds in the discriminator so two ids on one class stay distinct.
    const cacheKey = commandId === undefined ? commandClass : `${commandClass.name}#${commandId}`;
    const cached = this.factories.get(commandClass) ?? this.factories.get(cacheKey);
    if (cached && (commandId === undefined || this.factories.has(cacheKey))) return cached;

    const bindings = await this.ensureBindings();
    const candidates = bindings.filter(
      (b) =>
        b.message === commandClass &&
        (commandId === undefined || b.id === undefined || b.id === commandId)
    );
    if (candidates.length === 0) return undefined;

    // Prefer an exact id match when the command carries an id.
    const binding =
      (commandId !== undefined && candidates.find((b) => b.id === commandId)) || candidates[0];

    const factory: CommandFactory = async (cmd: any, ...args: any[]) => {
      const instance = await this.explorer!.resolveInstance(binding);
      if (binding.method) {
        const fn = instance?.[binding.method];
        if (typeof fn !== 'function') {
          throw new InvalidCommandHandlerException(
            `Handler ${binding.handlerClass?.name ?? binding.instance?.constructor?.name} has no method "${binding.method}"`
          );
        }
        return fn.call(instance, cmd, ...args);
      }
      if (typeof instance?.execute !== 'function') {
        throw new InvalidCommandHandlerException();
      }
      return instance.execute(cmd, ...args);
    };

    // Cache per message (+ id) so repeated dispatches skip discovery.
    this.factories.set(commandId === undefined ? commandClass : cacheKey, factory);
    if (commandId === undefined) this.factories.set(commandClass, factory);
    return factory;
  }

  /**
   * Execute a command and return the handler result.
   * Throws `CommandHandlerNotFoundException` when nothing handles the command.
   */
  async execute<TResult = any>(command: ICommand, ...args: any[]): Promise<TResult> {
    try {
      const handler = await this.findHandler(command);
      if (!handler) throw new CommandHandlerNotFoundException(this.commandName(command));
      return await handler(command, ...args);
    } catch (error) {
      if (
        this.unhandledExceptionBus?.hasListeners() &&
        !(error instanceof CommandHandlerNotFoundException)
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