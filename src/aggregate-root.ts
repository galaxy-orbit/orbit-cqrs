import type { IEvent } from './interfaces';

/**
 * Base class for domain aggregates. Collects uncommitted events via
 * `apply()`; call `commit()` (or publish them with EventPublisher) after the
 * aggregate state has been persisted.
 *
 * @example
 * ```ts
 * class Order extends AggregateRoot {
 *   private status = 'new';
 *   confirm() {
 *     this.status = 'confirmed';
 *     this.apply(new OrderConfirmed(this.id));
 *   }
 * }
 * const order = eventPublisher.mergeObjectContext(new Order());
 * order.confirm();
 * await order.publishAll(order.getUncommittedEvents());
 * order.commit();
 * ```
 */
export class AggregateRoot<TEvent extends IEvent = IEvent> {
  private readonly uncommittedEvents: TEvent[] = [];

  /** Apply a new domain event and record it for later publishing. */
  apply(event: TEvent): void {
    this.uncommittedEvents.push(event);
  }

  /** Return uncommitted events without clearing them. */
  getUncommittedEvents(): TEvent[] {
    return [...this.uncommittedEvents];
  }

  /** Mark all recorded events as committed. */
  commit(): void {
    this.uncommittedEvents.length = 0;
  }

  /** True when at least one event has been applied and not committed. */
  hasUncommittedEvents(): boolean {
    return this.uncommittedEvents.length > 0;
  }
}
