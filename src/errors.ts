export class CqrsError extends Error {
  constructor(message: string) {
    super(message);
    this.name = new.target.name;
  }
}

export class CommandHandlerNotFoundException extends CqrsError {
  constructor(public readonly commandName: string) {
    super(`No handler found for command "${commandName}"`);
  }
}

export class QueryHandlerNotFoundException extends CqrsError {
  constructor(public readonly queryName: string) {
    super(`No handler found for query "${queryName}"`);
  }
}

export class UnhandledEventException extends CqrsError {
  constructor(public readonly eventName: string) {
    super(`No handler registered for event "${eventName}"`);
  }
}

export class InvalidCommandHandlerException extends CqrsError {
  constructor(message = 'Command handler must implement execute()') {
    super(message);
  }
}

export class InvalidQueryHandlerException extends CqrsError {
  constructor(message = 'Query handler must implement execute()') {
    super(message);
  }
}

export class InvalidEventHandlerException extends CqrsError {
  constructor(message = 'Event handler must implement handle()') {
    super(message);
  }
}

/**
 * Thrown when a registered saga is not a function or does not return an
 * RxJS `Observable` stream.
 */
export class InvalidSagaException extends CqrsError {
  constructor(message = 'Invalid saga. Each saga should return Observable stream.') {
    super(message);
  }
}

/**
 * Thrown when a saga host is request- or transient-scoped. Sagas are long-lived
 * stream subscribers and must be hosted by a static (singleton) provider.
 */
export class UnsupportedSagaScopeException extends CqrsError {
  constructor(
    message = 'Request-scoped saga hosts are not supported. Instead, you should retrieve async-context-specific instances within the saga itself, using the "ModuleRef" provider.'
  ) {
    super(message);
  }
}
