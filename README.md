# @galaxy-stack/orbit-cqrs

[![npm version](https://img.shields.io/npm/v/@galaxy-stack/orbit-cqrs.svg)](https://www.npmjs.com/package/@galaxy-stack/orbit-cqrs)
[![docs](https://img.shields.io/badge/docs-galaxy--orbit--framework.vercel.app-blue)](https://galaxy-orbit-framework.vercel.app)

Part of the [Orbit framework](https://github.com/galaxy-orbit/packages) — a NestJS-style backend framework for [Bun](https://bun.sh).
CQRS (Command Query Responsibility Segregation) for Orbit, modelled on
`@nestjs/cqrs`: async/await command and query buses, RxJS-backed events and
sagas, and automatic DI discovery.

- `@CommandHandler()`, `@QueryHandler()`, `@EventsHandler()` decorators
- `CommandBus`, `QueryBus`, `EventBus` with automatic DI discovery
- `@Saga()` + `ofType()` — long-lived event streams that emit commands (RxJS)
- `EventPublisher` + `AggregateRoot` with `apply()`, `getUncommittedEvents()`, `commit()`
- `UnhandledExceptionBus` for forwarding bus errors
- `CqrsModule.forRoot()` / `forRootAsync()` global module

## Installation

```bash
bun add @galaxy-stack/orbit-cqrs @galaxy-stack/orbit-core @galaxy-stack/orbit-common rxjs
```

`rxjs ^7.8.2` is a direct dependency of `@galaxy-stack/orbit-cqrs` and is what
`EventBus`, `ofType()` and `@Saga()` streams are built on.

`reflect-metadata` must be loaded once at application start (Orbit core does this
automatically at import time).

## Quick start

```typescript
import { Module, Controller, Post, Body, Get, Param } from '@galaxy-stack/orbit-core';
import {
  CqrsModule, CommandBus, QueryBus, EventBus,
  CommandHandler, QueryHandler, EventsHandler,
  type ICommand, type IQuery, type IEvent,
  type ICommandHandler, type IQueryHandler, type IEventHandler,
} from '@galaxy-stack/orbit-cqrs';

// ---- messages ----
export class CreateUser implements ICommand {
  constructor(public readonly email: string) {}
}
export class GetUser implements IQuery {
  constructor(public readonly id: number) {}
}
export class UserCreated implements IEvent {
  constructor(public readonly id: number, public readonly email: string) {}
}

// ---- handlers (auto-discovered from DI) ----
@CommandHandler(CreateUser)
export class CreateUserHandler implements ICommandHandler<CreateUser, { id: number }> {
  constructor(private readonly users: UsersService, private readonly eventBus: EventBus) {}
  async execute(command: CreateUser) {
    const user = await this.users.create(command.email);
    await this.eventBus.publish(new UserCreated(user.id, user.email));
    return { id: user.id };
  }
}

@QueryHandler(GetUser)
export class GetUserHandler implements IQueryHandler<GetUser, User | null> {
  constructor(private readonly users: UsersService) {}
  execute(query: GetUser) { return this.users.findById(query.id); }
}

@EventsHandler(UserCreated)
export class SendWelcomeEmail implements IEventHandler<UserCreated> {
  constructor(private readonly mail: MailService) {}
  async handle(event: UserCreated) { await this.mail.sendWelcome(event.email); }
}

// ---- controller ----
@Controller('users')
export class UsersController {
  constructor(private readonly commandBus: CommandBus, private readonly queryBus: QueryBus) {}

  @Post()
  create(@Body() body: { email: string }) {
    return this.commandBus.execute(new CreateUser(body.email));
  }

  @Get(':id')
  get(@Param('id') id: string) {
    return this.queryBus.execute(new GetUser(Number(id)));
  }
}

@Module({
  imports: [CqrsModule.forRoot()],
  controllers: [UsersController],
  providers: [UsersService, CreateUserHandler, GetUserHandler, SendWelcomeEmail, MailService],
})
export class AppModule {}
```

Handlers are ordinary Orbit providers: register them in the module that owns
the feature. On first dispatch the explorer scans the DI container for classes
decorated with the handler decorators and resolves them through the container,
so constructor injection (services, `EventBus`, `CommandBus`, …) just works.

## Decorators

| Decorator | Applied to | Effect |
|---|---|---|
| `@CommandHandler(CommandClass, { id? })` | class or method | Route commands of that class to `execute()` or the decorated method. |
| `@QueryHandler(QueryClass, { id? })` | class or method | Route queries to `execute()` or the decorated method. |
| `@EventsHandler(...EventClasses)` | class or method | Call `handle(event)` (or the decorated method) for every listed event class. |
| `@Saga()` | method or property | Mark a saga: a function receiving the event stream (`Observable<IEvent>`) and returning an `Observable` of commands. See [Sagas](#sagas). |

### Method-level handlers

Decorators can be placed on a method of a provider; that method is invoked
instead of `execute()`/`handle()`:

```typescript
@Injectable()
export class UsersProjection {
  @EventsHandler(UserCreated, UserUpdated)
  async onUserChanged(event: UserCreated | UserUpdated) { /* ... */ }
}
```

### Discriminators

Add `id` to the decorator and `commandId` / `queryId` to the message instance
to pick between multiple handlers for the same class:

```typescript
@CommandHandler(SyncUsers, { id: 'full' }) class FullSync { ... }
@CommandHandler(SyncUsers, { id: 'delta' }) class DeltaSync { ... }

await commandBus.execute(Object.assign(new SyncUsers(), { commandId: 'delta' }));
```

## Buses

### CommandBus / QueryBus

```typescript
await commandBus.execute<TResult>(new CreateUser('a@b.c'));
await queryBus.execute<TResult>(new GetUser(1));
```

- Unhandled message -> `CommandHandlerNotFoundException` / `QueryHandlerNotFoundException` (with `commandName` / `queryName`).
- Handler missing `execute()` -> `InvalidCommandHandlerException` / `InvalidQueryHandlerException`.
- Manual registration (tests or non-DI wiring): `bus.register([HandlerClass, handlerInstance])` or `CqrsModule.forRoot({ handlers: [...] })`.
- `bus.hasHandler(MessageClass)` reports whether a dispatcher is bound (after first discovery/registration).

### EventBus

```typescript
await eventBus.publish(new UserCreated(1, 'a@b.c'));
await eventBus.publishAll([new UserCreated(1, 'a'), new UserDeleted(1)]);
await eventBus.handlerCount(UserCreated);
```

Event handlers run sequentially and are awaited in discovery order. Errors are
forwarded to `UnhandledExceptionBus` when it has listeners; otherwise the
publish call rejects.

`EventBus` is also an RxJS `Observable<IEvent>` (`EventBus extends ObservableBus<IEvent>`):
every `publish()` pushes the event into its internal `Subject`, so you can
subscribe manually or pipe events through operators such as `ofType()`:

```typescript
import { ofType, EventBus } from '@galaxy-stack/orbit-cqrs';

eventBus.pipe(ofType(UserCreated)).subscribe((event) => {
  console.log('user created', event.id);
});
```

`ofType(...eventClasses)` filters by native `instanceof` and narrows the event
type, so it can be combined with any RxJS operator (`map`, `filter`,
`mergeMap`, `bufferTime`, …).

## Sagas

A saga listens to the event stream and turns interesting events into commands.
Decorate a provider method or arrow-function property with `@Saga()`; the host
must be a singleton (default-scoped) provider so the stream subscription lives
for the whole application lifetime:

```typescript
import { Injectable } from '@galaxy-stack/orbit-core';
import { Saga, ofType, type IEvent } from '@galaxy-stack/orbit-cqrs';
import { Observable, map, filter } from 'rxjs';

@Injectable()
export class OrderSaga {
  @Saga()
  orderCreated = (events$: Observable<IEvent>) =>
    events$.pipe(
      ofType(OrderCreated),
      filter((event) => event.total > 100),
      map((event) => new RequestApproval(event.orderId))
    );

  @Saga()
  orderCancelled(events$: Observable<IEvent>) {
    return events$.pipe(
      ofType(OrderCancelled),
      map((event) => new NotifyCustomer(event.orderId))
    );
  }
}

@Module({
  imports: [CqrsModule.forRoot()],
  providers: [OrderStore, RequestApprovalHandler, NotifyCustomerHandler, OrderSaga],
})
export class AppModule {}
```

How sagas run:

- **Discovery** — sagas are discovered automatically from DI providers (and
  from `CqrsModule.forRoot({ sagas: [...] })`, `handlers` entries carrying
  `@Saga()` metadata, or explicit `eventBus.registerSagas([...])`). Discovery
  happens during `onModuleInit` when the app starts and lazily on the first
  `publish()` when buses are resolved manually without `listen()`.
- **Event stream** — each registered saga is called with the `EventBus` (an
  `Observable<IEvent>`) and must return an `Observable`. Returning anything
  else throws `InvalidSagaException`.
- **Command execution** — truthy values emitted by the returned stream are
  treated as commands (falsy values such as `null`/`undefined` are ignored) and
  executed through `CommandBus.execute()` in order. The command result is not
  re-emitted; use a separate `@EventsHandler` / `@Saga()` for follow-up work.
- **Registration** — `eventBus.registerSagas([...])` accepts Nest-style wrappers
  (`{ metatype, instance, isDependencyTreeStatic?() }`), saga classes and saga
  instances. Hosts that already carry an instance are subscribed synchronously;
  class-only hosts are resolved through DI (the returned promise resolves once
  they are subscribed).
- **Errors** — a saga stream error, or a command emitted by a saga that fails
  (including an unhandled command), is forwarded to `UnhandledExceptionBus` when
  it has listeners. Without a listener the error is logged and the saga stream
  stays subscribed, so a misbehaving saga never crashes event publication.
  `@EventsHandler` error semantics are unchanged: without a listener,
  `publish()` rejects.
- **Scope** — saga hosts must be static singletons. Request- or
  transient-scoped hosts (including providers that transitively depend on a
  REQUEST-scoped provider) throw `UnsupportedSagaScopeException`. During lazy
  auto-discovery such hosts are logged and skipped so the rest of the app keeps
  working.
- **Lifecycle** — `EventBus.onModuleDestroy()` unsubscribes every saga stream;
  `app.close()` tears sagas down. Auto-discovery stays off after shutdown;
  `registerSaga()` / `registerSagas()` can still be used explicitly, and
  `eventBus.reset()` clears cached handlers/sagas and resubscribes on the next
  publish.

For unit tests without DI, call `eventBus.registerSaga(fn)` or
`eventBus.registerSagas([new MySaga()])` directly after constructing the bus:

```typescript
const eventBus = new EventBus(new ExplorerService(undefined, { handlers: [...] }));
eventBus.registerSagas([new OrderSaga()]);
await eventBus.publish(new OrderCreated(1, 200));
```

Note: commands emitted by a saga run asynchronously relative to the
`publish()` call that triggered them (`publish()` resolves after event handlers
finish, not after every saga command). In HTTP handlers, wait for the expected
state when asserting saga side effects.

### UnhandledExceptionBus

```typescript
const unhandled = await app.getContainer().resolve(UnhandledExceptionBus);
const off = unhandled.subscribe((error) => logger.error(error));
```

## EventPublisher + AggregateRoot

```typescript
class Order extends AggregateRoot {
  private status = 'new';
  constructor(public readonly id: string) { super(); }
  confirm() {
    this.status = 'confirmed';
    this.apply(new OrderConfirmed(this.id));
  }
}

const order = eventPublisher.mergeObjectContext(new Order('o-1'));
order.confirm();
await order.publishAll(order.getUncommittedEvents());
order.commit();

// Or merge publish/publishAll into a class:
const ContextualOrder = eventPublisher.mergeClassContext(Order);
const o2 = new ContextualOrder('o-2');
```

`AggregateRoot` API: `apply(event)`, `getUncommittedEvents()` (returns a copy),
`hasUncommittedEvents()`, `commit()`.

## Module

```typescript
CqrsModule.forRoot({ handlers?: any[], sagas?: any[], global?: boolean })  // global: true by default
CqrsModule.forRootAsync({ imports?, inject?, useFactory, global? })
```

Providers exported: `CQRS_MODULE_OPTIONS`, `ExplorerService`,
`UnhandledExceptionBus`, `CommandBus`, `QueryBus`, `EventBus`,
`EventPublisher`.

Public exports also include `ObservableBus`, `ofType`, `Saga`,
`getSagaMetadata`, `SAGA_METADATA`, `ISaga`, `InvalidSagaException` and
`UnsupportedSagaScopeException`.

## NestJS migration notes

| NestJS | Orbit |
|---|---|
| `@nestjs/cqrs` | `@galaxy-stack/orbit-cqrs` |
| `CommandBus.execute` returns `Observable` | returns `Promise` (use `await`) |
| `ModuleRef` DI resolution | Orbit `Container` (auto-injected) |
| `@Saga()` + `ofType()` | Included — same decorator and RxJS operator; host instance resolved from Orbit DI |
| `EventBus` as RxJS `Observable` | Included — `EventBus extends ObservableBus<IEvent>` |
| `EventPublisher` with RxJS `Subject` | In-process async dispatch only |
| `UnhandledExceptionBus` payload `{ cause, exception }` | Listener receives the `Error` itself (`subscribe()` / `publish()`) |
| `CommandBus` / `QueryBus` legacy synchronous `execute()` (Nest ≤ 8) | always `Promise`-returning — `await` it |
| Request-scoped saga host exception | `UnsupportedSagaScopeException` (supports transitive REQUEST scope detection through Orbit DI) |

Aggregate roots do not extend a Nest-specific mixin; use
`EventPublisher.mergeObjectContext()` / `mergeClassContext()` as shown above.

Differences from NestJS sagas worth knowing:

- `EventBus.publish()` dispatches `@EventsHandler` handlers and awaits them
  before resolving, while saga command execution is asynchronous. NestJS's
  default publisher emits to its subject synchronously; Orbit does both.
- Saga command failures are reported once (the `CommandBus` and `EventBus`
  share the same `UnhandledExceptionBus` and the event bus deduplicates).
- There is no `rethrowUnhandled` option: unhandled errors are always forwarded
  when listeners exist and logged otherwise.
- Saga hosts are resolved eagerly during discovery (`onModuleInit`), and each
  decorated method is subscribed once per host instance.

## License

MIT
