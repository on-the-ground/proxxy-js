import {PartitionedDaemon, SignalSource} from "@on-the-ground/daemonizer";

type MethodCall = {
    kind: "call" | "set";
    method: string | symbol;
    args: unknown[];
    resolve?: (value: unknown) => void;
    reject?: (error: unknown) => void;
};

export type FireAndForgetProxy<T> = {
    [K in keyof T]: T[K] extends (...args: infer A) => unknown ? (...args: A) => Promise<void> : never;
};

export type ResumableProxy<T> = {
    [K in keyof T]: T[K] extends (...args: infer A) => infer R
        ? (...args: A) => Promise<Awaited<R>>
        : never;
};

export type ProxyHandle<T> = {
    proxy: T;
    close: () => Promise<void>;
};

// reportError() is a browser/worker global with no Node.js equivalent; fall back to console.error there.
const surfaceUncaught: (e: unknown) => void =
    typeof reportError === "function" ? reportError : (e) => console.error(e);

function hashMethodKey(method: string | symbol): number {
    const str = typeof method === "symbol" ? (method.description ?? method.toString()) : method;
    let hash = 0;
    for (let i = 0; i < str.length; i++) {
        hash = (hash * 31 + str.charCodeAt(i)) | 0;
    }
    return hash;
}

function intercept<T extends object>(
    instance: T,
    onCall: (method: string | symbol, args: unknown[]) => unknown,
    onSet: (prop: string | symbol, value: unknown) => unknown
): T {
    return new Proxy(instance, {
        get(target, prop: string | symbol) {
            const value = (target as Record<string | symbol, unknown>)[prop];
            if (typeof value !== "function") return value;
            return (...args: unknown[]) => onCall(prop, args);
        },
        set(_target, prop: string | symbol, value: unknown) {
            onSet(prop, value);
            return true;
        },
    });
}

export function startFireAndForgetProxy<T extends object>(
    instance: T,
    signal: AbortSignal
): ProxyHandle<FireAndForgetProxy<T>> {
    const daemon = new PartitionedDaemon<MethodCall, SignalSource>(
        signal,
        async (_ctx, call) => {
            if (call.kind === "set") {
                (instance as Record<string | symbol, unknown>)[call.method] = call.args[0];
                call.resolve?.(undefined);
                return;
            }
            const fn = (instance as Record<string | symbol, unknown>)[call.method];
            if (typeof fn === "function") {
                try {
                    await (fn as (...a: unknown[]) => unknown).apply(instance, call.args);
                } catch (e) {
                    // fire-and-forget: errors don't propagate to the caller,
                    // but must still surface as uncaught rather than vanish silently.
                    surfaceUncaught(e);
                }
            }
            call.resolve?.(undefined);
        },
        (call) => hashMethodKey(call.method)
    );

    const dispatch = (kind: MethodCall["kind"], method: string | symbol, args: unknown[]) =>
        new Promise<void>((resolve) => {
            daemon.pushEvent({ kind, method, args, resolve: () => resolve() }).then(
                (accepted) => {
                    if (!accepted) resolve();
                },
                () => resolve()
            );
        });

    return {
        proxy: intercept(
            instance,
            (method, args) => dispatch("call", method, args),
            (prop, value) => dispatch("set", prop, [value])
        ) as unknown as FireAndForgetProxy<T>,
        close: () => daemon.close(),
    };
}

export function startResumableProxy<T extends object>(
    instance: T,
    signal: AbortSignal
): ProxyHandle<ResumableProxy<T>> {
    const daemon = new PartitionedDaemon<MethodCall, SignalSource>(
        signal,
        async (_ctx, call) => {
            if (call.kind === "set") {
                (instance as Record<string | symbol, unknown>)[call.method] = call.args[0];
                call.resolve?.(undefined);
                return;
            }
            const fn = (instance as Record<string | symbol, unknown>)[call.method];
            if (typeof fn !== "function") return;
            try {
                const result = await (fn as (...a: unknown[]) => unknown).apply(instance, call.args);
                call.resolve?.(result);
            } catch (e) {
                call.reject?.(e);
            }
        },
        (call) => hashMethodKey(call.method)
    );

    const dispatch = (kind: MethodCall["kind"], method: string | symbol, args: unknown[]) =>
        new Promise<unknown>((resolve, reject) => {
            daemon.pushEvent({ kind, method, args, resolve, reject }).then(
                (accepted) => {
                    if (!accepted) reject(new Error(`proxxy: cannot dispatch '${String(method)}', proxy is closed`));
                },
                reject
            );
        });

    return {
        proxy: intercept(
            instance,
            (method, args) => dispatch("call", method, args),
            // set() must return synchronously, so a rejected write has nowhere to surface but reportError.
            (prop, value) => dispatch("set", prop, [value]).catch(surfaceUncaught)
        ) as ResumableProxy<T>,
        close: () => daemon.close(),
    };
}
