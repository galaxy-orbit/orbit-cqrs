import 'reflect-metadata';
import { Injectable, Optional, Inject } from '@galaxy-stack/orbit-core';
import type { Type } from '@galaxy-stack/orbit-core';
import { EventBus, type EventDispatcher } from './event-bus';
import type { IEvent } from './interfaces';

type Publishable = {
  publish(event: IEvent, dispatcher?: EventDispatcher): Promise<void>;
  publishAll(events: IEvent[], dispatcher?: EventDispatcher): Promise<void>;
};

/**
 * Convenience wrapper around `EventBus` that can merge `publish`/`publishAll`
 * into aggregate roots or plain objects.
 */
@Injectable()
export class EventPublisher {
  constructor(@Optional() @Inject(EventBus) private readonly eventBus?: EventBus) {}

  /** Publish a single event. */
  async publish<TEvent extends IEvent = IEvent>(
    event: TEvent,
    dispatcher?: EventDispatcher
  ): Promise<void> {
    if (!this.eventBus) throw new Error('EventPublisher requires EventBus');
    return this.eventBus.publish(event, dispatcher);
  }

  /** Publish several events sequentially. */
  async publishAll<TEvent extends IEvent = IEvent>(
    events: TEvent[],
    dispatcher?: EventDispatcher
  ): Promise<void> {
    if (!this.eventBus) throw new Error('EventPublisher requires EventBus');
    return this.eventBus.publishAll(events, dispatcher);
  }

  /**
   * Return a subclass of `metatype` with `publish`/`publishAll` methods bound
   * to the EventBus. The aggregate instance itself is the default dispatcher.
   */
  mergeClassContext<T extends Type>(metatype: T): T {
    const eventBus = this.eventBus!;
    return class extends metatype implements Publishable {
      publish(event: IEvent, dispatcher?: EventDispatcher): Promise<void> {
        return eventBus.publish(event, dispatcher === undefined ? this : dispatcher);
      }
      publishAll(events: IEvent[], dispatcher?: EventDispatcher): Promise<void> {
        return eventBus.publishAll(events, dispatcher === undefined ? this : dispatcher);
      }
    } as unknown as T;
  }

  /**
   * Attach `publish`/`publishAll` to an existing object (typically an
   * `AggregateRoot` instance) and return it.
   */
  mergeObjectContext<T extends object>(object: T): T & Publishable {
    const eventBus = this.eventBus!;
    const target = object as T & Publishable;
    target.publish = (event: IEvent, dispatcher?: EventDispatcher) =>
      eventBus.publish(event, dispatcher === undefined ? object : dispatcher);
    target.publishAll = (events: IEvent[], dispatcher?: EventDispatcher) =>
      eventBus.publishAll(events, dispatcher === undefined ? object : dispatcher);
    return target;
  }
}