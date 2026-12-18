import 'reflect-metadata';
import { Scope, METADATA_KEYS } from '@galaxy-stack/orbit-core';
import type { Type } from '@galaxy-stack/orbit-core';
import { getSagaMetadata } from './decorators';
import { UnsupportedSagaScopeException } from './errors';

/**
 * A discovered or explicitly supplied saga host: a class/instance carrying one
 * or more `@Saga()` decorated methods.
 */
export interface SagaHost {
  /** Saga class (also known for plain instance hosts). */
  sagaClass?: Type;
  /** Already-resolved saga instance, when available. */
  instance?: any;
  /** DI token used to resolve the host instance (container providers only). */
  token?: any;
  /** Method/property keys decorated with `@Saga()`. */
  methods: (string | symbol)[];
  /** Effective scope computed during discovery, when known. */
  scope?: Scope;
  /**
   * Original wrapper passed to `registerSagas()` (Nest-style InstanceWrapper
   * with `metatype`/`instance`/`isDependencyTreeStatic()`).
   */
  wrapper?: any;
}

/** True when the target class has at least one `@Saga()` method. */
export function isSagaClass(target: any): boolean {
  return typeof target === 'function' && getSagaMetadata(target).length > 0;
}

function isNestStyleWrapper(entry: any): boolean {
  return (
    entry !== null &&
    typeof entry === 'object' &&
    ('metatype' in entry || typeof entry.isDependencyTreeStatic === 'function')
  );
}

/**
 * Normalize any accepted saga registration input into a `SagaHost`:
 * - a Nest-style wrapper `{ metatype, instance, isDependencyTreeStatic?() }`
 * - a class decorated with `@Saga()` methods
 * - an instance of such a class
 *
 * Returns `undefined` when the input carries no `@Saga()` metadata.
 */
export function normalizeSagaHost(entry: any, container?: any): SagaHost | undefined {
  if (entry === null || entry === undefined) return undefined;

  // Already normalized (e.g. hosts returned by ExplorerService.discoverSagas).
  if (
    typeof entry === 'object' &&
    Array.isArray(entry.methods) &&
    'sagaClass' in entry &&
    !('metatype' in entry)
  ) {
    return entry as SagaHost;
  }

  if (isNestStyleWrapper(entry)) {
    const instance = entry.instance;
    const metatype: any = entry.metatype ?? instance?.constructor;
    if (typeof metatype !== 'function') return undefined;
    const methods = getSagaMetadata(metatype);
    if (methods.length === 0) return undefined;
    const host: SagaHost = {
      sagaClass: metatype,
      instance,
      token: entry.token ?? metatype,
      methods,
      wrapper: entry,
    };
    if (typeof entry.isDependencyTreeStatic === 'function') {
      if (!entry.isDependencyTreeStatic()) host.scope = Scope.REQUEST;
      else if (entry.scope && entry.scope !== Scope.DEFAULT) host.scope = entry.scope;
    } else if (entry.scope && entry.scope !== Scope.DEFAULT) {
      host.scope = entry.scope;
    }
    if (host.scope === undefined && typeof entry.getEffectiveScope === 'function') {
      try {
        const effective = entry.getEffectiveScope();
        if (effective && effective !== Scope.DEFAULT) host.scope = effective;
      } catch {
        // Ignore wrappers whose scope cannot be introspected.
      }
    }
    return host;
  }

  if (typeof entry === 'function') {
    const methods = getSagaMetadata(entry);
    if (methods.length === 0) return undefined;
    return { sagaClass: entry, token: entry, methods };
  }

  if (typeof entry === 'object') {
    const ctor = entry.constructor;
    if (typeof ctor !== 'function') return undefined;
    const methods = getSagaMetadata(ctor);
    if (methods.length === 0) return undefined;
    const host: SagaHost = { sagaClass: ctor, instance: entry, token: ctor, methods };
    if (container && typeof container.getEffectiveScope === 'function') {
      try {
        const effective = container.getEffectiveScope(ctor);
        if (effective && effective !== Scope.DEFAULT) host.scope = effective;
      } catch {
        // Ignore: container may be a partial stub without scope support.
      }
    }
    if (host.scope === undefined) {
      const metadataScope = Reflect.getMetadata(METADATA_KEYS.SCOPE, ctor);
      if (metadataScope && metadataScope !== Scope.DEFAULT) host.scope = metadataScope;
    }
    return host;
  }

  return undefined;
}

/**
 * Compute the effective lifetime of a saga host. Nest-style wrappers exposing
 * `isDependencyTreeStatic()` take precedence; otherwise the container's
 * effective scope (including transitive REQUEST dependencies), the wrapper
 * scope and the class `@Injectable({ scope })` metadata are consulted.
 */
export function computeSagaScope(host: SagaHost, container?: any): Scope {
  const wrapper = host.wrapper;
  if (wrapper && typeof wrapper.isDependencyTreeStatic === 'function') {
    return wrapper.isDependencyTreeStatic() ? Scope.DEFAULT : Scope.REQUEST;
  }
  if (host.scope && host.scope !== Scope.DEFAULT) return host.scope;
  if (
    container &&
    typeof container.getEffectiveScope === 'function' &&
    host.token !== undefined
  ) {
    try {
      const effective = container.getEffectiveScope(host.token);
      if (effective && effective !== Scope.DEFAULT) return effective;
    } catch {
      // Fall through to metadata-based detection when the container cannot answer.
    }
  }
  if (wrapper?.scope && wrapper.scope !== Scope.DEFAULT) return wrapper.scope;
  if (host.sagaClass) {
    const scope = Reflect.getMetadata(METADATA_KEYS.SCOPE, host.sagaClass);
    if (scope && scope !== Scope.DEFAULT) return scope;
  }
  return Scope.DEFAULT;
}

/**
 * Throws `UnsupportedSagaScopeException` when the saga host is request- or
 * transient-scoped (non-static).
 */
export function assertStaticSagaHost(host: SagaHost, container?: any): void {
  if (computeSagaScope(host, container) !== Scope.DEFAULT) {
    throw new UnsupportedSagaScopeException();
  }
}
