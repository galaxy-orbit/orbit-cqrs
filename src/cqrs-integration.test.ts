import 'reflect-metadata';
import { describe, test, expect } from 'bun:test';
import { OrbitFactory, Module, Controller, Get, Post, HttpCode, Injectable, Body, Param } from '@galaxy-stack/orbit-core';
import {
  CqrsModule,
  CommandBus,
  QueryBus,
  EventBus,
  CommandHandler,
  QueryHandler,
  EventsHandler,
  type ICommand,
  type IQuery,
  type IEvent,
  type ICommandHandler,
  type IQueryHandler,
  type IEventHandler,
} from './index';

class CreateTodo implements ICommand {
  constructor(public readonly title: string) {}
}
class GetTodo implements IQuery {
  constructor(public readonly id: number) {}
}
class TodoCreated implements IEvent {
  constructor(public readonly id: number, public readonly title: string) {}
}

@Injectable()
class TodoStore {
  items: Array<{ id: number; title: string }> = [];
  nextId = 1;
}

@CommandHandler(CreateTodo)
class CreateTodoHandler implements ICommandHandler<CreateTodo, { id: number; title: string }> {
  constructor(private readonly store: TodoStore, private readonly eventBus: EventBus) {}
  async execute(command: CreateTodo) {
    const item = { id: this.store.nextId++, title: command.title };
    this.store.items.push(item);
    await this.eventBus.publish(new TodoCreated(item.id, item.title));
    return item;
  }
}

@QueryHandler(GetTodo)
class GetTodoHandler implements IQueryHandler<GetTodo, { id: number; title: string } | null> {
  constructor(private readonly store: TodoStore) {}
  execute(query: GetTodo) {
    return this.store.items.find((i) => i.id === query.id) ?? null;
  }
}

@EventsHandler(TodoCreated)
class TodoCreatedAudit implements IEventHandler {
  static audit: Array<{ id: number; title: string }> = [];
  handle(event: TodoCreated) {
    TodoCreatedAudit.audit.push({ id: event.id, title: event.title });
  }
}

@Controller('todos')
class TodoController {
  constructor(private readonly commandBus: CommandBus, private readonly queryBus: QueryBus) {}

  @Post()
  @HttpCode(201)
  async create(@Body() body: { title: string }) {
    const todo = await this.commandBus.execute<{ id: number; title: string }>(new CreateTodo(body.title));
    return todo;
  }

  @Get(':id')
  async get(@Param('id') id: string) {
    const todo = await this.queryBus.execute<{ id: number; title: string } | null>(new GetTodo(Number(id)));
    if (!todo) return { found: false };
    return todo;
  }
}

@Module({
  imports: [CqrsModule.forRoot()],
  controllers: [TodoController],
  providers: [TodoStore, CreateTodoHandler, GetTodoHandler, TodoCreatedAudit],
})
class AppModule {}

describe('CQRS integrated with Orbit DI + HTTP', () => {
  test('POST creates via CommandBus, publishes event, GET reads via QueryBus', async () => {
    TodoCreatedAudit.audit = [];
    const app = await OrbitFactory.create(AppModule);
    await app.listen(0);
    try {
      const createRes = await fetch(`http://localhost:${app.port}/todos`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ title: 'Write docs' }),
      });
      expect(createRes.status).toBe(201);
      const created = await createRes.json();
      expect(created).toEqual({ id: 1, title: 'Write docs' });
      expect(TodoCreatedAudit.audit).toEqual([{ id: 1, title: 'Write docs' }]);

      const getRes = await fetch(`http://localhost:${app.port}/todos/1`);
      expect(getRes.status).toBe(200);
      expect(await getRes.json()).toEqual({ id: 1, title: 'Write docs' });

      const missingRes = await fetch(`http://localhost:${app.port}/todos/99`);
      expect(await missingRes.json()).toEqual({ found: false });
    } finally {
      await app.close();
    }
  });

  test('buses resolve through app container and share store', async () => {
    const app = await OrbitFactory.create(AppModule);
    try {
      const commandBus = await app.getContainer().resolve(CommandBus);
      const queryBus = await app.getContainer().resolve(QueryBus);
      const todo = await commandBus.execute<{ id: number; title: string }>(new CreateTodo('Via DI'));
      expect(todo.title).toBe('Via DI');
      const found = await queryBus.execute<{ id: number; title: string } | null>(new GetTodo(todo.id));
      expect(found).toEqual(todo);
    } finally {
      await app.close();
    }
  });
});