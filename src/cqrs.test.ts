import 'reflect-metadata';
import { describe, test, expect, beforeEach } from 'bun:test';
import {
  CommandBus,
  QueryBus,
  EventBus,
  EventPublisher,
  ExplorerService,
  UnhandledExceptionBus,
  AggregateRoot,
  CqrsModule,
  CommandHandler,
  QueryHandler,
  EventsHandler,
  CommandHandlerNotFoundException,
  QueryHandlerNotFoundException,
  InvalidCommandHandlerException,
  type ICommand,
  type IQuery,
  type IEvent,
  type ICommandHandler,
  type IQueryHandler,
  type IEventHandler,
} from './index';

// ---------- messages ----------
class CreateUser implements ICommand {
  constructor(public readonly email: string) {}
}
class GetUser implements IQuery {
  constructor(public readonly id: number) {}
}
class UserCreated implements IEvent {
  constructor(public readonly id: number, public readonly email: string) {}
}
class UserDeleted implements IEvent {
  constructor(public readonly id: number) {}
}

// ---------- handlers ----------
@CommandHandler(CreateUser)
class CreateUserHandler implements ICommandHandler<CreateUser, { id: number; email: string }> {
  static calls: CreateUser[] = [];
  async execute(command: CreateUser) {
    CreateUserHandler.calls.push(command);
    return { id: 42, email: command.email };
  }
}

@QueryHandler(GetUser)
class GetUserHandler implements IQueryHandler<GetUser, { id: number } | null> {
  async execute(query: GetUser) {
    return query.id === 42 ? { id: 42 } : null;
  }
}

@EventsHandler(UserCreated, UserDeleted)
class UserEventsHandler implements IEventHandler {
  static events: any[] = [];
  handle(event: IEvent) {
    UserEventsHandler.events.push(event);
  }
}

@EventsHandler(UserCreated)
class AuditHandler implements IEventHandler {
  static seen: number[] = [];
  handle(event: UserCreated) {
    AuditHandler.seen.push(event.id);
  }
}

function makeExplorer(handlers: any[] = []): ExplorerService {
  return new ExplorerService(undefined, { handlers });
}

describe('CommandBus', () => {
  beforeEach(() => {
    CreateUserHandler.calls = [];
  });

  test('executes a registered command handler explicitly', async () => {
    const bus = new CommandBus(makeExplorer([CreateUserHandler]));
    const result = await bus.execute(new CreateUser('a@b.c'));
    expect(result).toEqual({ id: 42, email: 'a@b.c' });
    expect(CreateUserHandler.calls.length).toBe(1);
  });

  test('register() supports handler class and instance', async () => {
    const bus = new CommandBus(makeExplorer());
    bus.register([CreateUserHandler]);
    expect(await bus.execute<{ id: number; email: string }>(new CreateUser('x@y.z'))).toEqual({ id: 42, email: 'x@y.z' });

    const bus2 = new CommandBus(makeExplorer());
    bus2.registerHandler(new CreateUserHandler());
    expect(await bus2.execute<{ id: number; email: string }>(new CreateUser('q@w.e'))).toEqual({ id: 42, email: 'q@w.e' });
  });

  test('throws CommandHandlerNotFoundException with name when unhandled', async () => {
    const bus = new CommandBus(makeExplorer());
    class UnknownCommand implements ICommand {}
    await expect(bus.execute(new UnknownCommand())).rejects.toThrow(CommandHandlerNotFoundException);
    try {
      await bus.execute(new UnknownCommand());
    } catch (e: any) {
      expect(e.name).toBe('CommandHandlerNotFoundException');
      expect(e.commandName).toBe('UnknownCommand');
      expect(e.message).toContain('UnknownCommand');
    }
  });

  test('hasHandler reports bound commands and reset clears caches', async () => {
    const bus = new CommandBus(makeExplorer([CreateUserHandler]));
    expect(bus.hasHandler(CreateUser)).toBe(false);
    await bus.execute(new CreateUser('a@b.c'));
    expect(bus.hasHandler(CreateUser)).toBe(true);
    bus.reset();
    expect(bus.hasHandler(CreateUser)).toBe(false);
  });

  test('method-level @CommandHandler binds the decorated method', async () => {
    class UpdateUser implements ICommand {
      constructor(public readonly id: number) {}
    }
    class UpdateUserHandler {
      results: number[] = [];
      @CommandHandler(UpdateUser)
      async onUpdate(cmd: UpdateUser) {
        this.results.push(cmd.id);
        return cmd.id * 2;
      }
    }
    const bus = new CommandBus(makeExplorer([new UpdateUserHandler()]));
    expect(await bus.execute<number>(new UpdateUser(7))).toBe(14);
  });

  test('throws InvalidCommandHandlerException when execute() is missing', async () => {
    class Broken implements ICommand {}
    @CommandHandler(Broken)
    class BrokenHandler {}
    const bus = new CommandBus(makeExplorer([BrokenHandler]));
    await expect(bus.execute(new Broken())).rejects.toThrow(InvalidCommandHandlerException);
  });

  test('forwards handler errors to UnhandledExceptionBus when listeners exist', async () => {
    class Failing implements ICommand {}
    @CommandHandler(Failing)
    class FailingHandler {
      async execute() { throw new Error('boom'); }
    }
    const unhandled = new UnhandledExceptionBus();
    const seen: Error[] = [];
    unhandled.subscribe((e) => seen.push(e));
    const bus = new CommandBus(makeExplorer([FailingHandler]), unhandled);
    await expect(bus.execute(new Failing())).rejects.toThrow('boom');
    expect(seen.map((e) => e.message)).toEqual(['boom']);
  });

  test('supports handler id discrimination', async () => {
    class Payload implements ICommand {
      readonly commandId: string;
      constructor(id: string) { this.commandId = id; }
    }
    @CommandHandler(Payload, { id: 'a' })
    class HandlerA { async execute() { return 'A'; } }
    @CommandHandler(Payload, { id: 'b' })
    class HandlerB { async execute() { return 'B'; } }
    const bus = new CommandBus(makeExplorer([HandlerA, HandlerB]));
    expect(await bus.execute<string>(new Payload('a'))).toBe('A');
    expect(await bus.execute<string>(new Payload('b'))).toBe('B');
  });
});

describe('QueryBus', () => {
  test('executes query handlers', async () => {
    const bus = new QueryBus(makeExplorer([GetUserHandler]));
    expect(await bus.execute<{ id: number } | null>(new GetUser(42))).toEqual({ id: 42 });
    expect(await bus.execute<{ id: number } | null>(new GetUser(1))).toBeNull();
  });

  test('supports explicit registration and instances', async () => {
    const bus = new QueryBus(makeExplorer());
    bus.register([GetUserHandler]);
    expect(await bus.execute<{ id: number }>(new GetUser(42))).toEqual({ id: 42 });
    expect(bus.hasHandler(GetUser)).toBe(true);
  });

  test('throws QueryHandlerNotFoundException when unhandled', async () => {
    const bus = new QueryBus(makeExplorer());
    class MissingQuery implements IQuery {}
    try {
      await bus.execute(new MissingQuery());
      throw new Error('should not reach');
    } catch (e: any) {
      expect(e).toBeInstanceOf(QueryHandlerNotFoundException);
      expect(e.queryName).toBe('MissingQuery');
    }
  });

  test('rejects handlers without execute()', async () => {
    class Q implements IQuery {}
    @QueryHandler(Q)
    class BadQ {}
    const bus = new QueryBus(makeExplorer([BadQ]));
    await expect(bus.execute(new Q())).rejects.toThrow('Query handler must implement execute()');
  });

  test('method-level @QueryHandler works', async () => {
    class FindAll implements IQuery {}
    class Repo {
      @QueryHandler(FindAll)
      async list() { return ['a', 'b']; }
    }
    const bus = new QueryBus(makeExplorer([new Repo()]));
    expect(await bus.execute<string[]>(new FindAll())).toEqual(['a', 'b']);
  });
});

describe('EventBus', () => {
  beforeEach(() => {
    UserEventsHandler.events = [];
    AuditHandler.seen = [];
  });

  test('runs every matching handler sequentially', async () => {
    const bus = new EventBus(makeExplorer([UserEventsHandler, AuditHandler]));
    await bus.publish(new UserCreated(1, 'a@b.c'));
    expect(UserEventsHandler.events.length).toBe(1);
    expect(AuditHandler.seen).toEqual([1]);
    await bus.publish(new UserDeleted(1));
    expect(UserEventsHandler.events.length).toBe(2);
    expect(AuditHandler.seen).toEqual([1]);
  });

  test('publishAll preserves order and awaits each', async () => {
    const order: string[] = [];
    class First implements IEvent {}
    class Second implements IEvent {}
    @EventsHandler(First, Second)
    class Ordered {
      async handle(e: IEvent) {
        await Bun.sleep(1);
        order.push(e.constructor.name);
      }
    }
    const bus = new EventBus(makeExplorer([Ordered]));
    await bus.publishAll([new First(), new Second()]);
    expect(order).toEqual(['First', 'Second']);
  });

  test('handlerCount returns bound handler count and register adds handlers', async () => {
    const bus = new EventBus(makeExplorer([AuditHandler]));
    expect(await bus.handlerCount(UserCreated)).toBe(1);
    bus.register([UserEventsHandler]);
    expect(await bus.handlerCount(UserCreated)).toBe(2);
    expect(await bus.handlerCount(UserDeleted)).toBe(1);
  });

  test('handlers without handle() raise InvalidEventHandlerException', async () => {
    class E implements IEvent {}
    @EventsHandler(E)
    class BadE {}
    const bus = new EventBus(makeExplorer([BadE]));
    await expect(bus.publish(new E())).rejects.toThrow('Event handler must implement handle()');
  });

  test('forwards errors to UnhandledExceptionBus listeners', async () => {
    class E2 implements IEvent {}
    @EventsHandler(E2)
    class FailingEvent {
      handle() { throw new Error('event failed'); }
    }
    const unhandled = new UnhandledExceptionBus();
    const errors: Error[] = [];
    unhandled.subscribe((e) => errors.push(e));
    const bus = new EventBus(makeExplorer([FailingEvent]), unhandled);
    await bus.publish(new E2());
    expect(errors.map((e) => e.message)).toEqual(['event failed']);
  });
});

describe('EventPublisher + AggregateRoot', () => {
  beforeEach(() => {
    UserEventsHandler.events = [];
    AuditHandler.seen = [];
  });

  test('publish and publishAll delegate to EventBus', async () => {
    const bus = new EventBus(makeExplorer([UserEventsHandler]));
    const publisher = new EventPublisher(bus);
    await publisher.publish(new UserCreated(5, 'e'));
    await publisher.publishAll([new UserDeleted(5), new UserCreated(6, 'f')]);
    expect(UserEventsHandler.events.length).toBe(3);
  });

  test('EventPublisher without EventBus throws', async () => {
    const publisher = new EventPublisher();
    await expect(publisher.publish(new UserCreated(1, 'x'))).rejects.toThrow('EventPublisher requires EventBus');
    await expect(publisher.publishAll([])).rejects.toThrow('EventPublisher requires EventBus');
  });

  test('mergeObjectContext attaches publish/publishAll to an aggregate', async () => {
    class User extends AggregateRoot {
      private name: string;
      constructor(public readonly id: number, name = 'anon') {
        super();
        this.name = name;
      }
      rename(newName: string) {
        this.name = newName;
        this.apply(new UserCreated(this.id, newName));
      }
    }
    const bus = new EventBus(makeExplorer([UserEventsHandler, AuditHandler]));
    const publisher = new EventPublisher(bus);
    const user = publisher.mergeObjectContext(new User(9));
    user.rename('Alice');
    expect(user.hasUncommittedEvents()).toBe(true);
    expect(user.getUncommittedEvents().length).toBe(1);
    await user.publishAll(user.getUncommittedEvents());
    expect(AuditHandler.seen).toEqual([9]);
    user.commit();
    expect(user.hasUncommittedEvents()).toBe(false);
    expect(user.getUncommittedEvents()).toEqual([]);
  });

  test('mergeClassContext returns a subclass with publish methods', async () => {
    class Counter extends AggregateRoot {
      increment() { this.apply(new UserCreated(1, 'inc')); }
    }
    const bus = new EventBus(makeExplorer([AuditHandler]));
    const publisher = new EventPublisher(bus);
    const ContextualCounter = publisher.mergeClassContext(Counter);
    const counter = new ContextualCounter();
    counter.increment();
    await (counter as any).publishAll(counter.getUncommittedEvents());
    expect(AuditHandler.seen).toEqual([1]);
  });

  test('AggregateRoot supports direct apply/commit lifecycle', () => {
    const agg = new AggregateRoot();
    expect(agg.hasUncommittedEvents()).toBe(false);
    agg.apply(new UserCreated(1, 'x'));
    expect(agg.getUncommittedEvents().length).toBe(1);
    expect(agg.getUncommittedEvents()).not.toBe(agg.getUncommittedEvents());
    agg.commit();
    expect(agg.hasUncommittedEvents()).toBe(false);
  });
});

describe('ExplorerService + CqrsModule', () => {
  test('discover returns decorated handler classes/instances from explicit list', async () => {
    const explorer = new ExplorerService(undefined, { handlers: [CreateUserHandler, GetUserHandler, new AuditHandler()] });
    const bindings = await explorer.discover();
    expect(bindings.map((b) => b.message)).toEqual(
      expect.arrayContaining([CreateUser, GetUser, UserCreated])
    );
  });

  test('discover reads decorated providers from a container providersMap', async () => {
    const providers = new Map<any, any>();
    providers.set(CreateUserHandler, { provider: CreateUserHandler });
    providers.set(GetUser, { provider: { provide: 'X', useValue: new AuditHandler() } });
    const fakeContainer: any = { providersMap: providers };
    const explorer = new ExplorerService(fakeContainer, {});
    const bindings = await explorer.discover();
    expect(bindings.some((b) => b.message === CreateUser)).toBe(true);
    expect(bindings.some((b) => b.message === UserCreated)).toBe(true);
  });

  test('resolveInstance constructs handler without container when needed', async () => {
    const explorer = new ExplorerService(undefined, { handlers: [CreateUserHandler] });
    const [binding] = await explorer.discover();
    const instance = await explorer.resolveInstance(binding);
    expect(instance).toBeInstanceOf(CreateUserHandler);
    // cached on the binding
    expect(await explorer.resolveInstance(binding)).toBe(instance);
  });

  test('CqrsModule.forRoot exposes buses and options', () => {
    const mod = CqrsModule.forRoot({ handlers: [CreateUserHandler] });
    expect(mod.global).toBe(true);
    expect(mod.exports).toContain(CommandBus);
    expect(mod.exports).toContain(QueryBus);
    expect(mod.exports).toContain(EventBus);
    expect(mod.exports).toContain(EventPublisher);
    expect(mod.exports).toContain(UnhandledExceptionBus);
    expect(mod.exports).toContain(ExplorerService);
    const tokens = (mod.providers ?? []).map((p: any) => p.provide ?? p);
    expect(tokens).toContain('CQRS_MODULE_OPTIONS');
    expect(tokens).toContain(CommandBus);
  });

  test('CqrsModule.forRootAsync builds async options provider', async () => {
    const mod = CqrsModule.forRootAsync({
      inject: ['CFG'],
      useFactory: async (cfg: any) => ({ handlers: [CreateUserHandler], global: cfg?.global ?? true }),
    });
    expect(mod.global).toBe(true);
    const optsProvider: any = (mod.providers ?? []).find((p: any) => p.provide === 'CQRS_MODULE_OPTIONS');
    const resolved = await optsProvider.useFactory({ global: false });
    expect(resolved.handlers).toEqual([CreateUserHandler]);
  });

  test('UnhandledExceptionBus subscribe/unsubscribe and publish semantics', () => {
    const bus = new UnhandledExceptionBus();
    expect(bus.hasListeners()).toBe(false);
    expect(() => bus.publish(new Error('x'))).toThrow('x');
    const seen: string[] = [];
    const off = bus.subscribe((e) => seen.push(e.message));
    expect(bus.hasListeners()).toBe(true);
    bus.publish(new Error('y'));
    expect(seen).toEqual(['y']);
    off();
    expect(bus.hasListeners()).toBe(false);
  });
});