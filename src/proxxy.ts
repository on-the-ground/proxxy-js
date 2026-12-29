import {Daemon, PartitionedDaemon, SignalSource} from "@on-the-ground/daemonizer";

export type KeyExtractor = (method: string | symbol, args: unknown[]) => number;

type Shape = Record<string | symbol, unknown>;

type QueuedCall = {
    method: string | symbol;
    args: unknown[];
    /** On the `performance.now()` clock. */
    deadline: number;
    /** Aborts when the call is rejected, which takes it out of the line for room. */
    rejected: AbortSignal;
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
    /**
     * Stops accepting calls and resolves once no method is running or will run. Calls already in a
     * queue still run, unless the signal aborts; calls still waiting for room are rejected.
     */
    close: () => Promise<void>;
};

export type ProxyOptions = {
    /** Number of independent shards, each backed by its own instance of `constructor`. Positive safe integer; defaults to 1. */
    partitionCount?: number;
    /**
     * Routes a call to a shard by hashing a key derived from it (e.g. an entity id in `args`).
     * Calls that must observe each other's effects (same underlying entity) need to map to the
     * same shard — otherwise they land on independently constructed, mutually invisible instances.
     * Defaults to always routing to shard 0, which is only correct when `partitionCount` is 1.
     */
    keyExtractor?: KeyExtractor;
    /** Queue capacity per shard. Positive safe integer; defaults to the underlying daemon's default (10). */
    bufferSizePerPartition?: number;
    /**
     * Rejects a call with `CallTimeoutError` this long after it was made, time in the queue included.
     * A call still queued by then never runs. One already running keeps its shard until it actually
     * finishes, because the next call would otherwise overlap it. At most 2147483647, the longest
     * delay a timer can hold. Defaults to no limit.
     *
     * If something holds the event loop past the limit, a call that finishes meanwhile still delivers
     * its result: a known outcome is worth more than an error that leaves it open.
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
    return start(() => new constructor(), () => constructor.prototype as Shape, signal, options);
}

/**
 * `startProxy` for objects that are built by a function rather than a no-argument class, such as
 * an adapter that closes over its connection. `factory` is called once per shard, up front, and
 * any function found on the first object it returns is a method, however it was defined. A getter
 * is a property, even if it returns a function.
 *
 * Shards are independent only if the factory returns a new object each time. Returning the same
 * one is fine when it holds no state of its own; sharding then only orders and limits the calls.
 */
export function startProxyFrom<T extends object>(
    factory: (partitionIndex: number) => T,
    signal: AbortSignal,
    options: ProxyOptions = {}
): ProxyHandle<Proxied<T>, TryProxied<T>> {
    return start(factory, (first) => first as Shape, signal, options);
}

/** Looks a method up without running getters, which would run outside the shard's queue. */
function isMethod(shape: Shape, name: string | symbol): boolean {
    for (let owner: unknown = shape; owner; owner = Object.getPrototypeOf(owner)) {
        const property = Object.getOwnPropertyDescriptor(owner, name);
        if (property) return typeof property.value === "function";
    }
    // Nothing declared, but the object may itself be a Proxy that makes up its methods.
    return typeof shape[name] === "function";
}

const MAX_TIMER_MS = 2 ** 31 - 1;

function start<T extends object>(
    factory: (partitionIndex: number) => T,
    shapeOf: (first: T) => Shape,
    signal: AbortSignal,
    options: ProxyOptions
): ProxyHandle<Proxied<T>, TryProxied<T>> {
    const partitionCount = options.partitionCount ?? 1;
    const keyExtractor = options.keyExtractor ?? (() => 0);
    const {callTimeoutMs, bufferSizePerPartition} = options;
    if (!Number.isSafeInteger(partitionCount) || partitionCount <= 0) {
        throw new RangeError("proxxy: partitionCount must be a positive safe integer");
    }
    if (bufferSizePerPartition !== undefined && (!Number.isSafeInteger(bufferSizePerPartition) || bufferSizePerPartition <= 0)) {
        throw new RangeError("proxxy: bufferSizePerPartition must be a positive safe integer");
    }
    if (callTimeoutMs !== undefined && !(callTimeoutMs > 0 && callTimeoutMs <= MAX_TIMER_MS)) {
        throw new RangeError(`proxxy: callTimeoutMs must be positive and at most ${MAX_TIMER_MS}`);
    }

    // Built once per partition, not per call — calls routed to a shard must observe each other's
    // effects on the same instance, not start over from scratch every time. Built before any daemon,
    // so a constructor or factory that throws leaves nothing running.
    const instances = Array.from({length: partitionCount}, (_, i) => factory(i));

    // Calls that have not started, whether in a shard's queue or waiting for room in it. A call that
    // left this set early was already rejected, and its shard skips it.
    const unstarted = new Set<QueuedCall>();
    let closed = false;

    const router = new PartitionedDaemon<QueuedCall, SignalSource>(
        (partitionIndex) => {
            const instance = instances[partitionIndex];
            return new Daemon<QueuedCall, SignalSource>(
                // Never aborts: an aborted daemon stops waiting for the method it is running, and
                // then close() would resolve too early. See onAbort.
                new AbortController().signal,
                async (_ctx, call) => {
                    if (!unstarted.delete(call)) return;
                    // The timer may be late when something held the event loop.
                    if (performance.now() >= call.deadline) {
                        call.reject(new CallTimeoutError(call.method, false, callTimeoutMs!));
                        return;
                    }
                    try {
                        // Inside the try, because a getter or a Proxy may throw here.
                        const fn = (instance as Shape)[call.method];
                        if (typeof fn !== "function") {
                            throw new TypeError(`'${String(call.method)}' is not a method`);
                        }
                        call.resolve(await (fn as (...a: unknown[]) => unknown).apply(instance, call.args));
                    } catch (e) {
                        call.reject(e);
                    }
                },
                bufferSizePerPartition
            );
        },
        partitionCount,
        ({method, args}) => {
            const key = keyExtractor(method, args);
            if (!Number.isInteger(key)) throw new TypeError(`proxxy: keyExtractor must return an integer, got ${key}`);
            return key;
        }
    );

    const closedError = (method: string | symbol) =>
        new Error(`proxxy: cannot dispatch '${String(method)}', proxy is closed`);

    // Closes the queues rather than stopping the daemons: they skip the rejected calls, and end once
    // the method they are running has finished.
    const onAbort = () => {
        for (const call of unstarted) call.reject(signal.reason);
        void router.close();
    };
    if (signal.aborted) onAbort();
    else signal.addEventListener("abort", onAbort, {once: true});

    /**
     * Hands a new call to `push`, which queues it, has it wait for room, or drops it. That runs
     * keyExtractor, which may take its time, throw, or even abort or close. The call is registered
     * and its time runs by then, so each of these settles it like any other call.
     */
    const dispatch = (method: string | symbol, args: unknown[], push: (call: QueuedCall) => void) =>
        new Promise<unknown>((resolve, reject) => {
            if (signal.aborted) return reject(signal.reason);
            if (closed) return reject(closedError(method));
            let timer: ReturnType<typeof setTimeout> | undefined;
            const rejected = new AbortController();
            const call: QueuedCall = {
                method,
                args,
                deadline: callTimeoutMs === undefined ? Infinity : performance.now() + callTimeoutMs,
                rejected: rejected.signal,
                resolve: (value) => {
                    clearTimeout(timer);
                    resolve(value);
                },
                reject: (error) => {
                    clearTimeout(timer);
                    unstarted.delete(call);
                    reject(error);
                    rejected.abort();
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
                call.reject(e);
            }
        });

    const waitForRoom = (method: string | symbol, args: unknown[]) =>
        dispatch(method, args, (call) => {
            router.pushEvent(call, {signal: call.rejected}).then((accepted) => {
                if (!accepted) call.reject(closedError(method)); // Or rejected before, and then this does nothing.
            }, call.reject);
        });

    const refuseWhenFull = (method: string | symbol, args: unknown[]) => {
        let refused = false;
        const result = dispatch(method, args, (call) => {
            if (router.tryPushEvent(call)) return;
            if (closed) return call.reject(closedError(method));
            refused = unstarted.has(call); // Unless keyExtractor aborted, which rejected it.
            if (refused) {
                // Settles the promise nobody will see, which also clears its timer.
                unstarted.delete(call);
                call.resolve(undefined);
            }
        });
        return refused ? undefined : result;
    };

    const shape = shapeOf(instances[0]);
    const proxied = (call: (method: string | symbol, args: unknown[]) => unknown) =>
        new Proxy({} as object, {
            get(_target, method: string | symbol) {
                // State lives per-shard now, so there's no single coherent value to hand back for a
                // plain field read — only methods (routed and queued per shard) are supported.
                if (!isMethod(shape, method)) {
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
