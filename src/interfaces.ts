import type { Observable } from 'rxjs';
import type { Type } from '@galaxy-stack/orbit-common';

/**
 * Marker for commands. Orbit commands are plain classes; the interface is
 * intentionally empty so any class can implement it (unlike NestJS, the
 * optional discriminator is `commandId`, not `id`, which avoids clashing with
 * domain identifiers).
 */
export interface ICommand {}

/** Marker for queries. */
export interface IQuery {}

/** Marker for domain events. An optional `name` field overrides the class name. */
export interface IEvent {}

export interface ICommandHandler<TCommand = any, TResult = any> {
  execute(command: TCommand, ...args: any[]): Promise<TResult> | TResult;
}

export interface IQueryHandler<TQuery = any, TResult = any> {
  execute(query: TQuery, ...args: any[]): Promise<TResult> | TResult;
}

export interface IEventHandler<TEvent = any> {
  handle(event: TEvent): Promise<void> | void;
}

export interface Constructor<T = any> extends Type<T> {}

/** A command/query handler that may be a class, a function or an instance. */
export type HandlerRef<T = any> =
  | Type<T>
  | ((command: any, ...args: any[]) => any)
  | { execute(command: any, ...args: any[]): any };

/** Metadata describing a registered handler. */
export interface HandlerMetadata {
  /** The command/query/event class this handler is bound to. */
  message: Type;
  /** Metadata id (optional discriminator). */
  id?: string;
}
/**
 * A saga maps the event stream to a stream of commands. Truthy values emitted
 * by the returned observable are executed through `CommandBus.execute()`.
 */
export type ISaga<TEvent extends IEvent = IEvent> = (
  events$: Observable<TEvent>
) => Observable<any>;
