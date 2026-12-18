import 'reflect-metadata';
import { describe, test, expect } from 'bun:test';
import { Observable, map } from 'rxjs';
import {
  OrbitFactory,
  Module,
  Controller,
  Get,
  Post,
  HttpCode,
  Injectable,
  Body,
  Param,
} from '@galaxy-stack/orbit-core';
import {
  CqrsModule,
  CommandBus,
  QueryBus,
  EventBus,
  CommandHandler,
  QueryHandler,
  Saga,
  ofType,
  type ICommand,
  type IQuery,
  type IEvent,
} from './index';

// ---------- messages ----------
class CreateOrder implements ICommand {
  constructor(public readonly title: string) {}
}
class ConfirmOrder implements ICommand {
  constructor(public readonly id: number) {}
}
class GetOrder implements IQuery {
  constructor(public readonly id: number) {}
}
class OrderCreated implements IEvent {
  constructor(public readonly id: number, public readonly title: string) {}
}

interface Order {
  id: number;
  title: string;
  status: 'pending' | 'confirmed';
}

// ---------- store ----------
@Injectable()
class OrderStore {
  items: Order[] = [];
  nextId = 1;
}

// ---------- command handlers ----------
@CommandHandler(CreateOrder)
class CreateOrderHandler {
  constructor(
    private readonly store: OrderStore,
    private readonly eventBus: EventBus
  ) {}

  async execute(command: CreateOrder): Promise<Order> {
    const order: Order = {
      id: this.store.nextId++,
      title: command.title,
      status: 'pending',
    };
    this.store.items.push(order);
    await this.eventBus.publish(new OrderCreated(order.id, order.title));
    return order;
  }
}

@CommandHandler(ConfirmOrder)
class ConfirmOrderHandler {
  constructor(private readonly store: OrderStore) {}

  execute(command: ConfirmOrder): Order | null {
    const order = this.store.items.find((item) => item.id === command.id);
    if (order) order.status = 'confirmed';
    return order ?? null;
  }
}

// ---------- query handler ----------
@QueryHandler(GetOrder)
class GetOrderHandler {
  constructor(private readonly store: OrderStore) {}

  execute(query: GetOrder): Order | null {
    return this.store.items.find((item) => item.id === query.id) ?? null;
  }
}

// ---------- saga ----------
@Injectable()
class OrderSaga {
  static confirmations = 0;

  @Saga()
  orderCreated = (events$: Observable<IEvent>) =>
    events$.pipe(
      ofType(OrderCreated),
      map((event) => {
        OrderSaga.confirmations++;
        return new ConfirmOrder(event.id);
      })
    );
}

// ---------- HTTP ----------
@Controller('orders')
class OrderController {
  constructor(
    private readonly commandBus: CommandBus,
    private readonly queryBus: QueryBus
  ) {}

  @Post()
  @HttpCode(201)
  create(@Body() body: { title: string }) {
    return this.commandBus.execute<Order>(new CreateOrder(body.title));
  }

  @Get(':id')
  get(@Param('id') id: string) {
    return this.queryBus.execute<Order | null>(new GetOrder(Number(id)));
  }
}

@Module({
  imports: [CqrsModule.forRoot()],
  controllers: [OrderController],
  providers: [
    OrderStore,
    CreateOrderHandler,
    ConfirmOrderHandler,
    GetOrderHandler,
    OrderSaga,
  ],
})
class OrdersAppModule {}

async function waitForOrder(
  app: { port: number },
  id: number,
  predicate: (order: Order | null) => boolean,
  timeoutMs = 2000
): Promise<Order | null> {
  const deadline = Date.now() + timeoutMs;
  let last: Order | null = null;
  while (Date.now() < deadline) {
    const res = await fetch(`http://localhost:${app.port}/orders/${id}`);
    last = (await res.json()) as Order | null;
    if (predicate(last)) return last;
    await Bun.sleep(15);
  }
  return last;
}

describe('CQRS sagas integrated with Orbit DI + HTTP', () => {
  test('HTTP POST publishes an event, a discovered saga runs a command, and state updates', async () => {
    OrderSaga.confirmations = 0;
    const app = await OrbitFactory.create(OrdersAppModule);
    await app.listen(0);
    try {
      const createRes = await fetch(`http://localhost:${app.port}/orders`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ title: 'First order' }),
      });
      expect(createRes.status).toBe(201);

      // The saga runs asynchronously after the command handler publishes the
      // event; poll until the ConfirmOrder command has been applied.
      const confirmed = await waitForOrder(app, 1, (order) => order?.status === 'confirmed');
      expect(confirmed).toEqual({ id: 1, title: 'First order', status: 'confirmed' });
      expect(OrderSaga.confirmations).toBe(1);

      // Further events keep flowing to the same subscription.
      const secondRes = await fetch(`http://localhost:${app.port}/orders`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ title: 'Second order' }),
      });
      expect(secondRes.status).toBe(201);
      const second = await waitForOrder(app, 2, (order) => order?.status === 'confirmed');
      expect(second?.status).toBe('confirmed');
      expect(OrderSaga.confirmations).toBe(2);
    } finally {
      await app.close();
    }
  });

  test('sagas are lazily discovered when buses are resolved without listen()', async () => {
    OrderSaga.confirmations = 0;
    const app = await OrbitFactory.create(OrdersAppModule);
    try {
      const commandBus = await app.getContainer().resolve(CommandBus);
      const queryBus = await app.getContainer().resolve(QueryBus);

      const created = await commandBus.execute<Order>(new CreateOrder('Lazy order'));
      expect(created).toEqual({ id: 1, title: 'Lazy order', status: 'pending' });

      // Wait for the saga-triggered ConfirmOrder command to land.
      const deadline = Date.now() + 2000;
      let order: Order | null = null;
      while (Date.now() < deadline) {
        order = await queryBus.execute<Order | null>(new GetOrder(created.id));
        if (order?.status === 'confirmed') break;
        await Bun.sleep(15);
      }
      expect(order).toEqual({ id: 1, title: 'Lazy order', status: 'confirmed' });
      expect(OrderSaga.confirmations).toBe(1);
    } finally {
      await app.close();
    }
  });

  test('closing the application unsubscribes sagas', async () => {
    OrderSaga.confirmations = 0;
    const app = await OrbitFactory.create(OrdersAppModule);
    await app.listen(0);
    const eventBus = await app.getContainer().resolve(EventBus);
    await app.close();

    // Publishing after shutdown must not trigger saga commands/subscriptions.
    await eventBus.publish(new OrderCreated(99, 'After close'));
    await Bun.sleep(20);
    expect(OrderSaga.confirmations).toBe(0);
  });
});
