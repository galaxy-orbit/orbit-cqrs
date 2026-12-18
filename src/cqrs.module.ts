import 'reflect-metadata';
import { Module } from '@galaxy-stack/orbit-core';
import type { DynamicModule } from '@galaxy-stack/orbit-core';
import { CQRS_MODULE_OPTIONS } from './constants';
import { ExplorerService } from './explorer.service';
import { CommandBus } from './command-bus';
import { QueryBus } from './query-bus';
import { EventBus } from './event-bus';
import { EventPublisher } from './event-publisher';
import { UnhandledExceptionBus } from './unhandled-exception-bus';

export interface CqrsModuleOptions {
  /** Handler classes/instances registered explicitly in addition to DI discovery. */
  handlers?: any[];
  /**
   * Saga classes or instances registered explicitly in addition to DI discovery.
   * Saga hosts can also be listed in `handlers`.
   */
  sagas?: any[];
  /** Register the module globally (default: true). */
  global?: boolean;
}

export interface CqrsModuleAsyncOptions {
  imports?: any[];
  inject?: any[];
  useFactory: (...args: any[]) => Promise<CqrsModuleOptions> | CqrsModuleOptions;
  global?: boolean;
}

@Module({})
export class CqrsModule {
  static forRoot(options: CqrsModuleOptions = {}): DynamicModule {
    return {
      module: CqrsModule,
      global: options.global ?? true,
      providers: [
        { provide: CQRS_MODULE_OPTIONS, useValue: options },
        ExplorerService,
        UnhandledExceptionBus,
        CommandBus,
        QueryBus,
        EventBus,
        EventPublisher,
      ],
      exports: [
        CQRS_MODULE_OPTIONS,
        ExplorerService,
        UnhandledExceptionBus,
        CommandBus,
        QueryBus,
        EventBus,
        EventPublisher,
      ],
    };
  }

  static forRootAsync(options: CqrsModuleAsyncOptions): DynamicModule {
    return {
      module: CqrsModule,
      global: options.global ?? true,
      imports: options.imports ?? [],
      providers: [
        {
          provide: CQRS_MODULE_OPTIONS,
          useFactory: async (...args: any[]) => options.useFactory(...args),
          inject: options.inject ?? [],
        },
        ExplorerService,
        UnhandledExceptionBus,
        CommandBus,
        QueryBus,
        EventBus,
        EventPublisher,
      ],
      exports: [
        CQRS_MODULE_OPTIONS,
        ExplorerService,
        UnhandledExceptionBus,
        CommandBus,
        QueryBus,
        EventBus,
        EventPublisher,
      ],
    };
  }
}
