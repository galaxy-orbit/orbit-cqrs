import { filter } from 'rxjs';
import type { Observable } from 'rxjs';
import type { Type } from '@galaxy-stack/orbit-common';

type EventInstance<T extends readonly Type[]> = T[number] extends Type<infer R> ? R : never;

/**
 * RxJS operator that filters events by instance type (native `instanceof`).
 *
 * @example
 * ```ts
 * @Saga()
 * orderCreated = (events$: Observable<IEvent>) =>
 *   events$.pipe(
 *     ofType(OrderCreated),
 *     map((event) => new SendInvoice(event.orderId)),
 *   );
 * ```
 */
export function ofType<T extends readonly Type[]>(...types: T) {
  return <TInput>(source: Observable<TInput>): Observable<EventInstance<T>> =>
    source.pipe(
      filter((event: unknown) => types.some((classType) => event instanceof classType))
    ) as Observable<EventInstance<T>>;
}
