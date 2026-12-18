import 'reflect-metadata';
import { describe, test, expect, beforeEach } from 'bun:test';
import { Observable, map, mergeMap, throwError } from 'rxjs';
import { Injectable, Scope, Container } from '@galaxy-stack/orbit-core';
import {
  EventBus,
  CommandBus,
  ExplorerService,
  UnhandledExceptionBus,
  Saga,
  getSagaMetadata,
  ofType,
  CommandHandler,
  EventsHandler,
  CqrsModule,
  InvalidSagaException,
  UnsupportedSagaScopeException,
  SAGA_METADATA,
  type ICommand,
  type IEvent,
} from './index';

// ---------- messages ----------
class OrderCreated implements IEvent {
  constructor(public readonly orderId: number, public readonly total: number) {}
}
class OrderCancelled implements IEvent {
  constructor(public readonly orderId: number) {}
}
class InvoiceRequested implements ICommand {
  constructor(public readonly orderId: number) {}
}
class NotifyCustomer implements ICommand {
  constructor(public readonly orderId: number) {}
}
class RecordAuditEntry implements ICommand {
  constructor(public readonly orderId: number) {}
}

// ---------- command handlers ----------
@CommandHandler(InvoiceRequested)
class InvoiceRequestedHandler {
  static seen: InvoiceRequested[] = [];
  execute(command: InvoiceRequested) {
    InvoiceRequestedHandler.seen.push(command);
    return { invoiceId: command.orderId * 100 };
  }
}

@CommandHandler(NotifyCustomer)
class NotifyCustomerHandler {
  static seen: NotifyCustomer[] = [];
  execute(command: NotifyCustomer) {
    NotifyCustomerHandler.seen.push(command);
    return 'notified';
  }
}

@CommandHandler(RecordAuditEntry)
class RecordAuditEntryHandler {
  static seen: RecordAuditEntry[] = [];
  execute(command: RecordAuditEntry) {
    RecordAuditEntryHandler.seen.push(command);
    return 'audited';
  }
}

// ---------- sagas ----------
@Injectable()
class OrderSaga {
  @Saga()
  orderCreated = (events$: Observable<IEvent>) =>
    events$.pipe(
      ofType(OrderCreated),
      map((event) => new InvoiceRequested(event.orderId))
    );

  @Saga()
  orderCancelled = (events$: Observable<IEvent>) =>
    events$.pipe(
      ofType(OrderCancelled),
      map((event) => new NotifyCustomer(event.orderId))
    );
}

@Injectable()
class MethodSaga {
  invocations = 0;

  @Saga()
  onOrderCreated(events$: Observable<IEvent>) {
    this.invocations++;
    return events$.pipe(
      ofType(OrderCreated),
      map((event) => new RecordAuditEntry(event.orderId))
    );
  }
}

class NonObservableSaga {
  @Saga()
  broken = (_events$: Observable<IEvent>) => 'not-an-observable' as any;
}

class ThrowingSaga {
  @Saga()
  failing = (events$: Observable<IEvent>) =>
    events$.pipe(mergeMap(() => throwError(() => new Error('saga stream failed'))));
}

class UnknownCommandSaga {
  @Saga()
  emitsUnknownCommand = (events$: Observable<IEvent>) =>
    events$.pipe(
      ofType(OrderCreated),
      map(() => ({ notACommand: true }))
    );
}

function makeExplorer(handlers: any[] = []): ExplorerService {
  return new ExplorerService(undefined, { handlers });
}

describe('@Saga() decorator metadata', () => {
  test('records property and method keys on the constructor under SAGA_METADATA', () => {
    expect(SAGA_METADATA).toBe('__saga__');
    expect(getSagaMetadata(OrderSaga)).toEqual(['orderCreated', 'orderCancelled']);
    expect(getSagaMetadata(MethodSaga)).toEqual(['onOrderCreated']);
    expect(Reflect.getMetadata(SAGA_METADATA, OrderSaga)).toEqual(['orderCreated', 'orderCancelled']);
  });

  test('returns an empty list for classes without saga metadata', () => {
    class Plain {}
    expect(getSagaMetadata(Plain)).toEqual([]);
  });

  test('inherits saga keys from base classes', () => {
    class BaseSaga {
      @Saga()
      baseSaga = (events$: Observable<IEvent>) => events$;
    }
    class DerivedSaga extends BaseSaga {
      @Saga()
      derivedSaga = (events$: Observable<IEvent>) => events$;
    }
    expect(getSagaMetadata(DerivedSaga)).toEqual(['baseSaga', 'derivedSaga']);
  });
});

describe('ofType() operator', () => {
  test('filters events by instanceof and preserves the narrowed payload', async () => {
    class BaseEvent implements IEvent {}
    class ChildEvent extends BaseEvent {
      constructor(public readonly value: string) {
        super();
      }
    }
    class OtherEvent implements IEvent {}
    const stream = new Observable<IEvent>((subscriber) => {
      subscriber.next(new ChildEvent('a'));
      subscriber.next(new OtherEvent());
      subscriber.next(new BaseEvent());
      subscriber.complete();
    });
    const seen: ChildEvent[] = [];
    stream.pipe(ofType(ChildEvent)).subscribe((event) => seen.push(event));
    expect(seen).toEqual([new ChildEvent('a')]);
  });

  test('accepts multiple event classes', async () => {
    const stream = new Observable<IEvent>((subscriber) => {
      subscriber.next(new OrderCreated(1, 10));
      subscriber.next(new OrderCancelled(1));
      subscriber.complete();
    });
    const seen: string[] = [];
    stream.pipe(ofType(OrderCreated, OrderCancelled)).subscribe((event) => seen.push(event.constructor.name));
    expect(seen).toEqual(['OrderCreated', 'OrderCancelled']);
  });
});

describe('EventBus as an RxJS Observable', () => {
  beforeEach(() => {
    InvoiceRequestedHandler.seen = [];
    NotifyCustomerHandler.seen = [];
    RecordAuditEntryHandler.seen = [];
  });

  test('is an Observable whose stream multicasts published events', async () => {
    const bus = new EventBus(makeExplorer());
    expect(bus instanceof Observable).toBe(true);
    expect(typeof bus.pipe).toBe('function');
    expect(typeof bus.subscribe).toBe('function');

    const seen: string[] = [];
    const subscription = bus.pipe(ofType(OrderCreated)).subscribe((event) => seen.push(event.constructor.name));
    await bus.publish(new OrderCreated(7, 42));
    await bus.publish(new OrderCancelled(7));
    subscription.unsubscribe();
    await bus.publish(new OrderCreated(8, 1));
    expect(seen).toEqual(['OrderCreated']);
  });

  test('still dispatches @EventsHandler handlers alongside observers', async () => {
    @EventsHandler(OrderCreated)
    class OrderCreatedAudit {
      static seen: number[] = [];
      handle(event: OrderCreated) {
        OrderCreatedAudit.seen.push(event.orderId);
      }
    }
    OrderCreatedAudit.seen = [];
    const bus = new EventBus(makeExplorer([OrderCreatedAudit]));
    const observed: number[] = [];
    bus.pipe(ofType(OrderCreated)).subscribe((event) => observed.push(event.orderId));
    await bus.publish(new OrderCreated(11, 5));
    expect(OrderCreatedAudit.seen).toEqual([11]);
    expect(observed).toEqual([11]);
  });
});

describe('saga registration', () => {
  beforeEach(() => {
    InvoiceRequestedHandler.seen = [];
    NotifyCustomerHandler.seen = [];
    RecordAuditEntryHandler.seen = [];
  });

  test('registerSaga executes commands emitted by the saga upon events', async () => {
    const bus = new EventBus(makeExplorer([InvoiceRequestedHandler]));
    bus.registerSaga((events$: Observable<IEvent>) =>
      events$.pipe(
        ofType(OrderCreated),
        map((event) => new InvoiceRequested(event.orderId))
      )
    );
    await bus.publish(new OrderCreated(3, 99));
    await Bun.sleep(10);
    expect(InvoiceRequestedHandler.seen.map((c) => c.orderId)).toEqual([3]);
  });

  test('registerSaga ignores falsy values and runs every truthy command in order', async () => {
    const bus = new EventBus(makeExplorer([InvoiceRequestedHandler, NotifyCustomerHandler]));
    bus.registerSaga((events$: Observable<IEvent>) =>
      events$.pipe(
        ofType(OrderCreated),
        mergeMap(() => [null, undefined, new InvoiceRequested(1), new NotifyCustomer(2)] as any)
      )
    );
    await bus.publish(new OrderCreated(1, 0));
    await Bun.sleep(20);
    expect(InvoiceRequestedHandler.seen.map((c) => c.orderId)).toEqual([1]);
    expect(NotifyCustomerHandler.seen.map((c) => c.orderId)).toEqual([2]);
  });

  test('registerSagas accepts instances, classes and Nest-style wrappers', async () => {
    const bus = new EventBus(makeExplorer([InvoiceRequestedHandler, NotifyCustomerHandler, RecordAuditEntryHandler]));
    const methodSaga = new MethodSaga();
    bus.registerSagas([
      new OrderSaga(),
      { metatype: MethodSaga, instance: methodSaga, isDependencyTreeStatic: () => true },
    ]);
    await bus.publish(new OrderCreated(5, 1));
    await Bun.sleep(10);
    expect(InvoiceRequestedHandler.seen.map((c) => c.orderId)).toEqual([5]);
    expect(RecordAuditEntryHandler.seen.map((c) => c.orderId)).toEqual([5]);
    expect(methodSaga.invocations).toBe(1);

    await bus.publish(new OrderCancelled(5));
    await Bun.sleep(10);
    expect(NotifyCustomerHandler.seen.map((c) => c.orderId)).toEqual([5]);
  });

  test('registerSagas resolves class-only hosts synchronously when constructible', async () => {
    const bus = new EventBus(makeExplorer([InvoiceRequestedHandler]));
    bus.registerSagas([OrderSaga]);
    await bus.publish(new OrderCreated(8, 2));
    await Bun.sleep(10);
    expect(InvoiceRequestedHandler.seen.map((c) => c.orderId)).toEqual([8]);
  });

  test('registering the same host twice does not duplicate subscriptions', async () => {
    const bus = new EventBus(makeExplorer([InvoiceRequestedHandler]));
    const saga = new OrderSaga();
    bus.registerSagas([saga]);
    bus.registerSagas([saga]);
    await bus.publish(new OrderCreated(9, 1));
    await Bun.sleep(10);
    expect(InvoiceRequestedHandler.seen.filter((c) => c.orderId === 9).length).toBe(1);
  });

  test('throws InvalidSagaException when saga is not a function or does not return an Observable', () => {
    const bus = new EventBus(makeExplorer());
    expect(() => bus.registerSaga(undefined as any)).toThrow(InvalidSagaException);
    expect(() => bus.registerSaga(42 as any)).toThrow(InvalidSagaException);
    expect(() => bus.registerSaga((() => undefined) as any)).toThrow(InvalidSagaException);
    expect(() => bus.registerSaga((() => ({ subscribe() {} })) as any)).toThrow(InvalidSagaException);
    expect(() => bus.registerSagas([new NonObservableSaga()])).toThrow(InvalidSagaException);
  });

  test('rejects request-scoped and transient saga hosts with UnsupportedSagaScopeException', () => {
    @Injectable({ scope: Scope.REQUEST })
    class RequestScopedSaga {
      @Saga()
      onOrderCreated = (events$: Observable<IEvent>) => events$;
    }
    @Injectable({ scope: Scope.TRANSIENT })
    class TransientSaga {
      @Saga()
      onOrderCreated = (events$: Observable<IEvent>) => events$;
    }

    const bus = new EventBus(makeExplorer());
    expect(() =>
      bus.registerSagas([
        { metatype: RequestScopedSaga, instance: new RequestScopedSaga(), isDependencyTreeStatic: () => false },
      ])
    ).toThrow(UnsupportedSagaScopeException);
    expect(() => bus.registerSagas([new RequestScopedSaga()])).toThrow(UnsupportedSagaScopeException);
    expect(() => bus.registerSagas([new TransientSaga()])).toThrow(UnsupportedSagaScopeException);

    // The exception message matches NestJS guidance.
    try {
      bus.registerSagas([new RequestScopedSaga()]);
      throw new Error('should not reach');
    } catch (error: any) {
      expect(error.name).toBe('UnsupportedSagaScopeException');
      expect(error.message).toContain('Request-scoped saga hosts are not supported');
    }
  });

  test('detects transitive request scope through a request-scoped dependency', () => {
    @Injectable({ scope: Scope.REQUEST })
    class RequestContext {}

    @Injectable()
    class DependentSaga {
      constructor(public readonly context: RequestContext) {}
      @Saga()
      onOrderCreated = (events$: Observable<IEvent>) => events$;
    }

    const container = new Container();
    container.register(RequestContext);
    container.register(DependentSaga);
    const explorer = new ExplorerService(container, { handlers: [InvoiceRequestedHandler] });
    const bus = new EventBus(explorer);

    // The effective scope bubbles from RequestContext to DependentSaga, so the
    // host is rejected synchronously even though it is not decorated REQUEST.
    expect(container.getEffectiveScope(DependentSaga)).toBe(Scope.REQUEST);
    expect(() => bus.registerSagas([DependentSaga])).toThrow(UnsupportedSagaScopeException);
  });

  test('unsubscribes every saga stream on onModuleDestroy', async () => {
    const bus = new EventBus(makeExplorer([InvoiceRequestedHandler, NotifyCustomerHandler]));
    const saga = new OrderSaga();
    bus.registerSagas([saga]);
    await bus.publish(new OrderCreated(1, 1));
    await Bun.sleep(10);
    expect(InvoiceRequestedHandler.seen.length).toBe(1);

    bus.onModuleDestroy();
    await bus.publish(new OrderCreated(2, 1));
    await bus.publish(new OrderCancelled(2));
    await Bun.sleep(10);
    expect(InvoiceRequestedHandler.seen.length).toBe(1);
    expect(NotifyCustomerHandler.seen.length).toBe(0);

    // After destroy, lazy discovery stays off; explicit re-registration works.
    bus.reset();
    bus.registerSagas([saga]);
    await bus.publish(new OrderCreated(3, 1));
    await Bun.sleep(10);
    expect(InvoiceRequestedHandler.seen.map((c) => c.orderId)).toEqual([1, 3]);
  });
});

describe('saga error forwarding', () => {
  test('forwards saga stream errors to UnhandledExceptionBus listeners', async () => {
    const unhandled = new UnhandledExceptionBus();
    const errors: Error[] = [];
    unhandled.subscribe((error) => errors.push(error));
    const bus = new EventBus(makeExplorer([InvoiceRequestedHandler]), unhandled);
    bus.registerSagas([new ThrowingSaga()]);
    await bus.publish(new OrderCreated(1, 1));
    await Bun.sleep(10);
    expect(errors.map((e) => e.message)).toEqual(['saga stream failed']);
  });

  test('forwards command errors triggered by a saga once', async () => {
    class ExplodingCommand implements ICommand {}
    @CommandHandler(ExplodingCommand)
    class ExplodingHandler {
      execute() {
        throw new Error('command exploded');
      }
    }
    class ExplodingSaga {
      @Saga()
      onOrderCreated = (events$: Observable<IEvent>) =>
        events$.pipe(
          ofType(OrderCreated),
          map(() => new ExplodingCommand())
        );
    }
    const unhandled = new UnhandledExceptionBus();
    const errors: Error[] = [];
    unhandled.subscribe((error) => errors.push(error));
    const explorer = new ExplorerService(undefined, { handlers: [ExplodingHandler, ExplodingSaga] });
    const bus = new EventBus(explorer, unhandled);
    bus.registerSagas([new ExplodingSaga()]);
    await bus.publish(new OrderCreated(1, 1));
    await Bun.sleep(10);
    expect(errors.map((e) => e.message)).toEqual(['command exploded']);
  });

  test('forwards unhandled commands emitted by a saga when there is no handler', async () => {
    const unhandled = new UnhandledExceptionBus();
    const errors: Error[] = [];
    unhandled.subscribe((error) => errors.push(error));
    const explorer = new ExplorerService(undefined, { handlers: [UnknownCommandSaga] });
    const bus = new EventBus(explorer, unhandled);
    bus.registerSagas([new UnknownCommandSaga()]);
    await bus.publish(new OrderCreated(1, 1));
    await Bun.sleep(10);
    expect(errors.length).toBe(1);
    expect(errors[0].name).toBe('CommandHandlerNotFoundException');
  });

  test('logs and swallows saga/command errors when no listener is attached', async () => {
    const originalError = console.error;
    const logs: any[][] = [];
    console.error = (...args: any[]) => logs.push(args);
    try {
      const bus = new EventBus(makeExplorer([UnknownCommandSaga]));
      bus.registerSagas([new UnknownCommandSaga()]);
      await bus.publish(new OrderCreated(1, 1));
      await Bun.sleep(10);
      // Publishing still completes and returns.
    } finally {
      console.error = originalError;
    }
    expect(logs.length).toBeGreaterThan(0);
  });
});

describe('saga discovery from DI', () => {
  beforeEach(() => {
    InvoiceRequestedHandler.seen = [];
  });

  test('discoverSagas finds decorated providers in a container providersMap', async () => {
    const container = new Container();
    container.register(OrderSaga);
    container.register(InvoiceRequestedHandler);
    container.register(OrderCreated); // non-saga provider is ignored
    const explorer = new ExplorerService(container, {});
    const hosts = await explorer.discoverSagas();
    expect(hosts.length).toBe(1);
    expect(hosts[0].sagaClass).toBe(OrderSaga);
    expect(hosts[0].methods).toEqual(['orderCreated', 'orderCancelled']);
  });

  test('explorer accepts explicit sagas option and handlers list', async () => {
    const explorer = new ExplorerService(undefined, { handlers: [InvoiceRequestedHandler], sagas: [OrderSaga] });
    const hosts = await explorer.discoverSagas();
    expect(hosts.map((h) => h.sagaClass)).toEqual([OrderSaga]);
  });

  test('CqrsModule.forRoot forwards the sagas option', () => {
    const mod = CqrsModule.forRoot({ sagas: [OrderSaga] });
    const options = (mod.providers ?? []).find((p: any) => p.provide === 'CQRS_MODULE_OPTIONS') as any;
    expect(options.useValue.sagas).toEqual([OrderSaga]);
  });
});
