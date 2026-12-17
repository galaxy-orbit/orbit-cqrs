# @galaxy-stack/orbit-cqrs

[![npm version](https://img.shields.io/npm/v/@galaxy-stack/orbit-cqrs.svg)](https://www.npmjs.com/package/@galaxy-stack/orbit-cqrs)
[![docs](https://img.shields.io/badge/docs-galaxy--orbit--framework.vercel.app-blue)](https://galaxy-orbit-framework.vercel.app)

Part of the [Orbit framework](https://github.com/galaxy-orbit/packages) — a NestJS-style backend framework for [Bun](https://bun.sh).
CQRS (Command Query Responsibility Segregation) for Orbit, modelled on
`@nestjs/cqrs` but built with async/await instead of RxJS.

- `@CommandHandler()`, `@QueryHandler()`, `@EventsHandler()` decorators
- `CommandBus`, `QueryBus`, `EventBus` with automatic DI discovery
- `EventPublisher` + `AggregateRoot` with `apply()`, `getUncommittedEvents()`, `commit()`
- `UnhandledExceptionBus` for forwarding bus errors
- `CqrsModule.forRoot()` / `forRootAsync()` global module

## Installation

```bash
bun add @galaxy-stack/orbit-cqrs @galaxy-stack/orbit-core @galaxy-stack/orbit-common
```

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
CqrsModule.forRoot({ handlers?: any[], global?: boolean })  // global: true by default
CqrsModule.forRootAsync({ imports?, inject?, useFactory, global? })
```

Providers exported: `CQRS_MODULE_OPTIONS`, `ExplorerService`,
`UnhandledExceptionBus`, `CommandBus`, `QueryBus`, `EventBus`,
`EventPublisher`.

## NestJS migration notes

| NestJS | Orbit |
|---|---|
| `@nestjs/cqrs` | `@galaxy-stack/orbit-cqrs` |
| `CommandBus.execute` returns `Observable` | returns `Promise` (use `await`) |
| `ModuleRef` DI resolution | Orbit `Container` (auto-injected) |
| Saga (`@Saga()`) | Not included — compose events with `EventBus` / `EventPublisher` |
| `EventPublisher` with RxJS `Subject` | In-process async dispatch only |
| `UnhandledExceptionBus` | Listener-based `subscribe()` / `publish()` |

Aggregate roots do not extend a Nest-specific mixin; use
`EventPublisher.mergeObjectContext()` / `mergeClassContext()` as shown above.

## License

MIT
