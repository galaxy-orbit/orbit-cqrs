import 'reflect-metadata';
import type { Type } from '@galaxy-stack/orbit-common';
import {
  COMMAND_HANDLER_METADATA,
  QUERY_HANDLER_METADATA,
  EVENTS_HANDLER_METADATA,
  HANDLER_METHOD_METADATA,
} from './constants';

export interface HandlerMetadataEntry {
  message: Type;
  id?: string;
  method?: string;
}

function recordHandlerMetadata(key: string, messages: Type[], id?: string): ClassDecorator & MethodDecorator {
  return ((target: any, propertyKey?: string | symbol, descriptor?: PropertyDescriptor) => {
    const entries: HandlerMetadataEntry[] = Reflect.getMetadata(key, target) || [];
    for (const message of messages) {
      entries.push({ message, id, ...(propertyKey ? { method: String(propertyKey) } : {}) });
    }
    if (propertyKey && descriptor?.value) {
      // Method-level decorator: metadata lives on the class constructor so the
      // explorer can find it, and on the method for reflection.
      Reflect.defineMetadata(key, entries, target.constructor);
      Reflect.defineMetadata(HANDLER_METHOD_METADATA, entries, descriptor.value);
      return descriptor;
    }
    Reflect.defineMetadata(key, entries, target);
    return descriptor;
  }) as ClassDecorator & MethodDecorator;
}

/** Marks a provider class as the handler of `message`. */
export function CommandHandler(message: Type, options?: { id?: string }): ClassDecorator & MethodDecorator {
  return recordHandlerMetadata(COMMAND_HANDLER_METADATA, [message], options?.id);
}

export function QueryHandler(message: Type, options?: { id?: string }): ClassDecorator & MethodDecorator {
  return recordHandlerMetadata(QUERY_HANDLER_METADATA, [message], options?.id);
}

export function EventsHandler(...messages: Type[]): ClassDecorator & MethodDecorator {
  return recordHandlerMetadata(EVENTS_HANDLER_METADATA, messages);
}

export function getCommandHandlerMetadata(target: Function): HandlerMetadataEntry[] {
  return Reflect.getMetadata(COMMAND_HANDLER_METADATA, target) || [];
}

export function getQueryHandlerMetadata(target: Function): HandlerMetadataEntry[] {
  return Reflect.getMetadata(QUERY_HANDLER_METADATA, target) || [];
}

export function getEventsHandlerMetadata(target: Function): HandlerMetadataEntry[] {
  return Reflect.getMetadata(EVENTS_HANDLER_METADATA, target) || [];
}
