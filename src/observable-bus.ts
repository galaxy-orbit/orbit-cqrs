import { Observable, Subject } from 'rxjs';

/**
 * Base class for RxJS-backed buses. Mirrors NestJS' `ObservableBus`: the bus
 * itself is an `Observable` that multicasts every emitted value through an
 * internal `Subject`.
 */
export class ObservableBus<T> extends Observable<T> {
  protected _subject$: Subject<T>;

  constructor() {
    super();
    this._subject$ = new Subject<T>();
    this.source = this._subject$;
  }

  /** The underlying subject (used by the default publisher and tests). */
  get subject$(): Subject<T> {
    return this._subject$;
  }
}
