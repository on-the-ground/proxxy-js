import {Daemon, PartitionedDaemon, SignalSource} from "@on-the-ground/daemonizer";

export type KeyExtractor = (method: string | symbol, args: unknown[]) => number;

type Shape = Record<string | symbol, unknown>;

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

/** Like `Proxied`, but a call the queue has no room for returns `undefined` instead of waiting. */
export type TryProxied<T> = {
    [K in keyof T]: T[K] extends (...args: infer A) => infer R
        ? (...args: A) => Promise<Awaited<R>> | undefined
        : never;
};

export type ProxyHandle<P, R = unknown> = {
    /** Waits for room when the shard's queue is full. */
    proxy: P;
    /**
     * Never waits for room: a call to a shard whose queue is full returns `undefined`, and the method
     * does not run. Shares its queues with `proxy`.
     */
    tryProxy: R;
    /** Stops accepting calls and resolves once every shard has drained. */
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
    /**
     * Rejects a call with `CallTimeoutError` this long after it was made, time in the queue included.
     * A call still queued by then never runs. One already running keeps its shard until it actually
     * finishes, because the next call would otherwise overlap it. Defaults to no limit.
     */
    callTimeoutMs?: number;
};

/** A call took longer than `callTimeoutMs`. */
export class CallTimeoutError extends Error {
    readonly method: string | symbol;
    /** False if the method never ran. True if it was running, so it may still take effect. */
    readonly started: boolean;

    constructor(method: string | symbol, started: boolean, timeoutMs: number) {
        super(`proxxy: '${String(method)}' timed out after ${timeoutMs} ms, ${started ? "while running" : "before it started"}`);
        this.name = "CallTimeoutError";
        this.method = method;
        this.started = started;
    }
}

/**
 * Wraps `partitionCount` independent instances (one per shard, built via `constructor`) behind a
 * single proxy. Method calls are routed to a shard by `keyExtractor`; calls on the same shard
 * are strictly ordered, calls on different shards run concurrently. Every call returns a
 * Promise that resolves with the method's result or rejects with whatever it threw. When `signal`
 * aborts, calls that have not started are rejected with its reason, and so are later ones.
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
): ProxyHandle<Proxied<T>, TryProxied<T>> {
    // The shape comes straight from the class prototype. This only sees conventional prototype
    // methods — arrow-function class fields live on the instance and won't be recognized here.
    const shape = constructor.prototype as Shape;
    return start(() => new constructor(), (method) => typeof shape[method] === "function", signal, options);
}

/**
 * `startProxy` for objects that are built by a function rather than a no-argument class, such as
 * an adapter that closes over its connection. `factory` is called once per shard, up front, and
 * any function found on the first object it returns is a method, however it was defined.
 *
 * Shards are independent only if the factory returns a new object each time. Returning the same
 * one is fine when it holds no state of its own; sharding then only orders and limits the calls.
 */
export function startProxyFrom<T extends object>(
    factory: (partitionIndex: number) => T,
    signal: AbortSignal,
    options: ProxyOptions = {}
): ProxyHandle<Proxied<T>, TryProxied<T>> {
    let first: Shape | undefined;
    const build = (partitionIndex: number) => {
        const instance = factory(partitionIndex);
        first ??= instance as Shape;
        return instance;
    };
    return start(build, (method) => typeof first?.[method] === "function", signal, options);
}

function start<T extends object>(
    factory: (partitionIndex: number) => T,
    isMethod: (name: string | symbol) => boolean,
    signal: AbortSignal,
    options: ProxyOptions
): ProxyHandle<Proxied<T>, TryProxied<T>> {
    const partitionCount = options.partitionCount ?? 1;
    const keyExtractor = options.keyExtractor ?? (() => 0);
    const {callTimeoutMs} = options;
    if (callTimeoutMs !== undefined && !(callTimeoutMs > 0)) {
        throw new RangeError("proxxy: callTimeoutMs must be positive");
    }

    // Calls that have not started, whether in a shard's queue or waiting for room in it. A call that
    // left this set early was already rejected, and its shard skips it.
    const unstarted = new Set<QueuedCall>();
    let closed = false;
    // The daemons get a signal of their own because their loops end quietly only on the default
    // reason; any other, as in abort(new Error("...")), would escape as an unhandled rejection.
    const daemons = new AbortController();

    const router = new PartitionedDaemon<QueuedCall, SignalSource>(
        (partitionIndex) => {
            // Built once per partition, not per call — calls routed to this shard must observe
            // each other's effects on the same instance, not start over from scratch every time.
            const instance = factory(partitionIndex);
            return new Daemon<QueuedCall, SignalSource>(
                daemons.signal,
                async (_ctx, call) => {
                    if (!unstarted.delete(call)) return;
                    const fn = (instance as Shape)[call.method];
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

    // The daemons stop taking calls from their queues on abort, so nobody else would settle these.
    const onAbort = () => {
        for (const call of unstarted) call.reject(signal.reason);
        unstarted.clear();
        daemons.abort();
    };
    if (signal.aborted) onAbort();
    else signal.addEventListener("abort", onAbort, {once: true});

    /** Hands a new call to `push`. Its promise settles no later than the timeout or the abort. */
    const dispatch = (method: string | symbol, args: unknown[], push: (call: QueuedCall) => void) =>
        new Promise<unknown>((resolve, reject) => {
            if (signal.aborted) return reject(signal.reason);
            if (closed) return reject(new Error(`proxxy: cannot dispatch '${String(method)}', proxy is closed`));
            let timer: ReturnType<typeof setTimeout> | undefined;
            const call: QueuedCall = {
                method,
                args,
                resolve: (value) => {
                    clearTimeout(timer);
                    resolve(value);
                },
                reject: (error) => {
                    clearTimeout(timer);
                    unstarted.delete(call);
                    reject(error);
                },
            };
            if (callTimeoutMs !== undefined) {
                timer = setTimeout(
                    () => call.reject(new CallTimeoutError(method, !unstarted.has(call), callTimeoutMs)),
                    callTimeoutMs
                );
            }
            unstarted.add(call);
            try {
                push(call);
            } catch (e) {
                call.reject(e); // keyExtractor threw.
            }
        });

    const waitForRoom = (method: string | symbol, args: unknown[]) =>
        dispatch(method, args, (call) => {
            router.pushEvent(call).then((accepted) => {
                if (!accepted) call.reject(new Error(`proxxy: cannot dispatch '${String(method)}', proxy is closed`));
            }, call.reject);
        });

    const refuseWhenFull = (method: string | symbol, args: unknown[]) => {
        let refused = false;
        const result = dispatch(method, args, (call) => {
            refused = !router.tryPushEvent(call);
            if (refused) {
                // Settles the promise nobody will see, which also clears its timer.
                unstarted.delete(call);
                call.resolve(undefined);
            }
        });
        return refused ? undefined : result;
    };

    const proxied = (call: (method: string | symbol, args: unknown[]) => unknown) =>
        new Proxy({} as object, {
            get(_target, method: string | symbol) {
                // State lives per-shard now, so there's no single coherent value to hand back for a
                // plain field read — only methods (routed and queued per shard) are supported.
                if (!isMethod(method)) {
                    throw new TypeError(
                        `proxxy: '${String(method)}' is not a method — direct property access isn't supported on a sharded proxy`
                    );
                }
                return (...args: unknown[]) => call(method, args);
            },
            set(_target, prop: string | symbol) {
                // Without a `set` trap, an unhandled writing would silently succeed against the
                // internal dummy target instead of touching any real shard — worse than a no-op,
                // since it looks like it worked. Fail loudly instead, same as get().
                throw new TypeError(
                    `proxxy: '${String(prop)}' cannot be set — direct property access isn't supported on a sharded proxy`
                );
            },
        });

    return {
        proxy: proxied(waitForRoom) as Proxied<T>,
        tryProxy: proxied(refuseWhenFull) as TryProxied<T>,
        close: async () => {
            closed = true;
            await router.close();
            signal.removeEventListener("abort", onAbort);
        },
    };
}
