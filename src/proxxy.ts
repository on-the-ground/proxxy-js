import {Daemon, PartitionedDaemon, SignalSource} from "@on-the-ground/daemonizer";

export type KeyExtractor = (method: string | symbol, args: unknown[]) => number;

type QueuedCall = {
    method: string | symbol;
    args: unknown[];
    resolve: (value: unknown) => void;
    reject: (error: unknown) => void;
};

export type Proxied<T> = {
    [K in keyof T]: T[K] extends (...args: infer A) => infer R
        ? (...args: A) => Promise<Awaited<R>>
        : never;
};

export type ProxyHandle<T> = {
    proxy: T;
    close: () => Promise<void>;
};

export type ProxyOptions = {
    /** Number of independent shards, each backed by its own instance of `constructor`. Defaults to 1 (no sharding). */
    partitionCount?: number;
    /**
     * Routes a call to a shard by hashing a key derived from it (e.g. an entity id in `args`).
     * Calls that must observe each other's effects (same underlying entity) need to map to the
     * same shard — otherwise they land on independently constructed, mutually invisible instances.
     * Defaults to always routing to shard 0, which is only correct when `partitionCount` is 1.
     */
    keyExtractor?: KeyExtractor;
    /** Queue capacity per shard. Defaults to the underlying daemon's default (10). */
    bufferSizePerPartition?: number;
};

/**
 * Wraps `partitionCount` independent instances (one per shard, built via `constructor`) behind a
 * single proxy. Method calls are routed to a shard by `keyExtractor`; calls on the same shard
 * are strictly ordered, calls on different shards run concurrently. Every call returns a
 * Promise that resolves with the method's result or rejects with whatever it threw.
 *
 * `constructor`'s methods must be defined with regular method syntax (`method() {}`), not as
 * arrow-function class fields (`method = () => {}`) — only the former is visible on
 * `constructor.prototype`, which is how proxied methods are told apart from plain properties
 * without needing a throwaway instance. This isn't a functional loss here: every call is
 * dispatched via `fn.apply(instance, args)` regardless of method style, so arrow fields'
 * usual benefit (auto-bound `this`) is moot inside proxxy.
 */
export function startProxy<T extends object>(
    constructor: new () => T,
    signal: AbortSignal,
    options: ProxyOptions = {}
): ProxyHandle<Proxied<T>> {
    const partitionCount = options.partitionCount ?? 1;
    const keyExtractor = options.keyExtractor ?? (() => 0);

    const router = new PartitionedDaemon<QueuedCall, SignalSource>(
        () => {
            // Built once per partition, not per call — calls routed to this shard must observe
            // each other's effects on the same instance, not start over from scratch every time.
            const instance = new constructor();
            return new Daemon<QueuedCall, SignalSource>(
                signal,
                async (_ctx, call) => {
                    const fn = (instance as Record<string | symbol, unknown>)[call.method];
                    if (typeof fn !== "function") {
                        call.reject(new TypeError(`'${String(call.method)}' is not a method`));
                        return;
                    }
                    try {
                        call.resolve(await (fn as (...a: unknown[]) => unknown).apply(instance, call.args));
                    } catch (e) {
                        call.reject(e);
                    }
                },
                options.bufferSizePerPartition
            );
        },
        partitionCount,
        (call) => keyExtractor(call.method, call.args)
    );

    const dispatch = (method: string | symbol, args: unknown[]) =>
        new Promise<unknown>((resolve, reject) => {
            router.pushEvent({method, args, resolve, reject}).then((accepted) => {
                if (!accepted) reject(new Error(`proxxy: cannot dispatch '${String(method)}', proxy is closed`));
            }, reject);
        });

    const proxy = new Proxy({} as object, {
        get(_target, method: string | symbol) {
            // State lives per-shard now, so there's no single coherent value to hand back for a
            // plain field read — only methods (routed and queued per shard) are supported. The
            // shape comes straight from the class prototype, so no throwaway instance is needed
            // just to answer "is this a method". This only sees conventional prototype methods —
            // arrow-function class fields live on the instance, not the prototype, and won't be
            // recognized here.
            const shape = (constructor.prototype as Record<string | symbol, unknown>)[method];
            if (typeof shape !== "function") {
                throw new TypeError(
                    `proxxy: '${String(method)}' is not a method — direct property access isn't supported on a sharded proxy`
                );
            }
            return (...args: unknown[]) => dispatch(method, args);
        },
        set(_target, prop: string | symbol) {
            // Without a `set` trap, an unhandled writing would silently succeed against the
            // internal dummy target instead of touching any real shard — worse than a no-op,
            // since it looks like it worked. Fail loudly instead, same as get().
            throw new TypeError(
                `proxxy: '${String(prop)}' cannot be set — direct property access isn't supported on a sharded proxy`
            );
        },
    }) as Proxied<T>;

    return {
        proxy,
        close: () => router.close(),
    };
}
