import { describe, it, expect, beforeEach, afterEach, vi } from "vitest";
import { CallTimeoutError, startProxy, startProxyFrom } from "../src";

class Account {
    balance = 0;

    async deposit(_id: string, amount: number): Promise<number> {
        const before = this.balance;
        await new Promise((r) => setTimeout(r, 5));
        this.balance = before + amount;
        return this.balance;
    }

    async withdraw(_id: string, amount: number): Promise<number> {
        const before = this.balance;
        await new Promise((r) => setTimeout(r, 5));
        this.balance = before - amount;
        return this.balance;
    }

    async explode(): Promise<void> {
        throw new Error("boom");
    }
}

function hashStr(s: string): number {
    let h = 0;
    for (let i = 0; i < s.length; i++) h = (h * 31 + s.charCodeAt(i)) | 0;
    return h;
}

/** Each call runs until the test finishes it. */
class Manual {
    readonly started: string[] = [];
    private readonly finishers = new Map<string, () => void>();
    private readonly watchers: Array<() => void> = [];

    async run(id: string): Promise<string> {
        this.started.push(id);
        const finished = new Promise<void>((resolve) => this.finishers.set(id, resolve));
        for (const check of this.watchers) check();
        await finished;
        return id;
    }

    /** Resolves once the call has started. */
    start(id: string): Promise<void> {
        return new Promise((resolve) => {
            const check = () => {
                if (this.started.includes(id)) resolve();
            };
            this.watchers.push(check);
            check();
        });
    }

    finish(id: string) {
        this.finishers.get(id)!();
    }
}

/** How a call ended, as a value, so that no rejection is ever unhandled. */
const outcome = (call: Promise<unknown>) =>
    call.then((value) => ["resolved", value] as const, (error) => ["rejected", error] as const);

const byFirstArg = (_method: string | symbol, args: unknown[]) => Number(args[0]);

describe("startProxy", () => {
    let controller: AbortController;

    beforeEach(() => {
        controller = new AbortController();
    });

    afterEach(() => {
        // safety net for tests that don't explicitly close their proxy
        controller.abort();
    });

    // Item #1: pushEvent resolving `false` (queue closed) used to be silently dropped by
    // `.catch(...)`, so a call made after close() would never resolve or reject — it just
    // hung forever. Verify that's actually fixed, not just "probably fine".
    describe("bug #1 — a call never hangs forever, even across close()", () => {
        it("rejects instead of hanging when called after close()", async () => {
            const { proxy, close } = startProxy(Account, controller.signal);
            await close();

            const hang = new Promise((_, reject) => setTimeout(() => reject(new Error("HUNG")), 500));
            await expect(Promise.race([proxy.deposit("a", 1), hang])).rejects.toThrow(/closed/);
        });

        it("still resolves a call that was already queued before close() was requested", async () => {
            const { proxy, close } = startProxy(Account, controller.signal);
            const pending = proxy.deposit("a", 10);
            await close();
            await expect(pending).resolves.toBe(10);
        });
    });

    // Item #2: the original `set` trap fix (route writes through the queue) was superseded
    // by a stricter decision — sharded state has no single coherent value, so property
    // access (both directions) is disallowed outright. Verify get AND set actually fail
    // loudly instead of silently doing the wrong thing.
    describe("issue #2 — plain property access is rejected outright, not silently wrong", () => {
        it("throws on reading a non-method property instead of returning a stale/wrong value", () => {
            const { proxy } = startProxy(Account, controller.signal);
            expect(() => (proxy as unknown as Account).balance).toThrow(/not a method/);
        });

        it("throws on reading a name that isn't a method on the instance at all", () => {
            const { proxy } = startProxy(Account, controller.signal);
            expect(() => (proxy as unknown as Record<string, unknown>).nope).toThrow(/not a method/);
        });

        it("throws on writing a property instead of silently succeeding against nothing", () => {
            const { proxy } = startProxy(Account, controller.signal);
            expect(() => {
                (proxy as unknown as Account).balance = 999;
            }).toThrow(/cannot be set/);
        });
    });

    // Item #3 (+ architecture decision A): partitioning used to be hardcoded to method name,
    // which meant unrelated methods on the same shared instance could run concurrently and
    // race. Now the caller supplies a keyExtractor, and each shard is its own independent
    // instance built from `constructor`. Verify: same key -> serialized + shared state; different
    // key -> independent state, genuinely concurrent; no keyExtractor -> safe default.
    describe("issue #3 — caller-supplied keyExtractor controls sharding", () => {
        it("routes same-key calls to the same shard: they serialize and observe each other's effects", async () => {
            const { proxy, close } = startProxy(Account, controller.signal, {
                partitionCount: 4,
                keyExtractor: (_m, args) => hashStr(args[0] as string),
            });

            await proxy.deposit("acct-1", 100);
            const result = await proxy.withdraw("acct-1", 30);
            expect(result).toBe(70);

            await close();
        });

        it("routes different-key calls to independent shards: state never leaks across them", async () => {
            const { proxy, close } = startProxy(Account, controller.signal, {
                partitionCount: 4,
                keyExtractor: (_m, args) => hashStr(args[0] as string),
            });

            await proxy.deposit("acct-a", 100);
            const bBalance = await proxy.deposit("acct-b", 5);
            expect(bBalance).toBe(5); // not 105 — acct-b's shard never saw acct-a's deposit

            await close();
        });

        it("actually runs different shards concurrently rather than serializing behind one queue", async () => {
            const shards = [new Manual(), new Manual()];
            const { proxy, close } = startProxyFrom((i) => shards[i], controller.signal, {
                partitionCount: 2,
                keyExtractor: byFirstArg,
            });

            const calls = [proxy.run("0"), proxy.run("1")];
            // Neither has finished, so both starting means that they overlap.
            await Promise.all([shards[0].start("0"), shards[1].start("1")]);
            shards[0].finish("0");
            shards[1].finish("1");
            await expect(Promise.all(calls)).resolves.toEqual(["0", "1"]);

            await close();
        });

        it("gives different keys the same instance when they share a shard", async () => {
            const { proxy, close } = startProxy(Account, controller.signal, {
                partitionCount: 2,
                keyExtractor: byFirstArg,
            });

            await proxy.deposit("1", 100);
            await expect(proxy.deposit("3", 5)).resolves.toBe(105); // 3 % 2 === 1 % 2
            await expect(proxy.deposit("2", 5)).resolves.toBe(5);

            await close();
        });

        it("rejects a key that is not an integer", async () => {
            const { proxy, close } = startProxy(Account, controller.signal, { keyExtractor: byFirstArg });
            await expect(proxy.deposit("not a number", 1)).rejects.toThrow(/keyExtractor/);
            await close();
        });

        it("defaults to a single shard when no options are given, matching the simple 'protect one object' use case", async () => {
            const { proxy, close } = startProxy(Account, controller.signal);

            await proxy.deposit("x", 10);
            const result = await proxy.deposit("y", 5); // different logical key, no sharding configured
            expect(result).toBe(15);

            await close();
        });

        it("with partitionCount > 1 but no keyExtractor, everything still lands on shard 0 — safe fallback, not silent corruption", async () => {
            const { proxy, close } = startProxy(Account, controller.signal, {
                partitionCount: 4,
            });

            await proxy.deposit("a", 10);
            const result = await proxy.deposit("b", 5);
            expect(result).toBe(15);

            await close();
        });

        it("rejects a non-positive partitionCount instead of silently misbehaving", () => {
            expect(() =>
                startProxy(Account, controller.signal, { partitionCount: 0 })
            ).toThrow(/partitionCount/);
        });
    });

    // Item #4: partitioning used to hash the method name via a hand-rolled hashMethodKey,
    // where anonymous symbols all collapsed to the same hash ("Symbol()".toString()). That
    // function is gone entirely now, but verify symbol-keyed methods still dispatch correctly
    // through the new keyExtractor-based routing.
    describe("issue #4 — symbol-keyed methods dispatch correctly", () => {
        it("calls a method keyed by an anonymous symbol", async () => {
            const sym = Symbol();
            class WithSymbolMethod {
                async [sym](x: number): Promise<number> {
                    return x * 2;
                }
            }
            const { proxy, close } = startProxy(WithSymbolMethod, controller.signal);
            const result = await (proxy as unknown as Record<symbol, (x: number) => Promise<number>>)[sym](21);
            expect(result).toBe(42);
            await close();
        });
    });

    // Architecture decision B: proxxy no longer has a fire-and-forget mode that swallows
    // errors via reportError. Every call is "resumable" — it always rejects with whatever
    // the underlying method threw, full stop.
    describe("decision B — every call rejects with the underlying error, nothing is swallowed", () => {
        it("propagates a thrown error from the wrapped method as a rejection", async () => {
            const { proxy, close } = startProxy(Account, controller.signal);
            await expect(proxy.explode()).rejects.toThrow("boom");
            await close();
        });
    });

    // Architecture decision A: each shard gets its own `new constructor()` call, so shards
    // never accidentally share mutable state the way partitioning-by-method-name used to.
    describe("decision A — each shard owns an independently constructed instance", () => {
        it("constructs one instance per partition, up front", async () => {
            let constructedCount = 0;
            class Counter {
                constructor() {
                    constructedCount++;
                }
            }
            const { close } = startProxy(Counter, controller.signal, { partitionCount: 3 });
            expect(constructedCount).toBe(3);
            await close();
        });
    });

    describe("order on one shard", () => {
        it("runs calls in the order they were made, also when some wait for room", async () => {
            // A call that ends lets the next one leave the queue a few microtasks later. Newcomers at
            // any of those moments must not get ahead of the ones already waiting.
            for (let delay = 0; delay < 16; delay++) {
                const ran: string[] = [];
                const accepted: string[] = [];
                const { proxy, tryProxy, close } = startProxyFrom(
                    () => ({ run: async (id: string) => void ran.push(id) }),
                    controller.signal,
                    { bufferSizePerPartition: 1 }
                );
                const calls: Array<Promise<unknown>> = [];
                const call = (id: string, via: { run: (id: string) => Promise<void> | undefined }) => {
                    const result = via.run(id);
                    if (!result) return;
                    accepted.push(id);
                    calls.push(result);
                };
                for (const id of ["a", "b", "c", "d", "e"]) call(id, proxy);
                await calls[0];
                for (let i = 0; i < delay; i++) await null;
                call("late, may be refused", tryProxy);
                call("late", proxy);
                await Promise.all(calls);
                expect(ran).toEqual(accepted);
                await close();
            }
        });

        it("refuses through tryProxy while others wait for room", async () => {
            const manual = new Manual();
            const { proxy, tryProxy, close } = startProxyFrom(() => manual, controller.signal, { bufferSizePerPartition: 1 });
            const calls = ["running", "queued", "waiting"].map((id) => proxy.run(id));
            await manual.start("running");
            expect(tryProxy.run("refused")).toBeUndefined();
            for (const id of ["running", "queued", "waiting"]) {
                await manual.start(id);
                manual.finish(id);
            }
            await Promise.all(calls);
            expect(manual.started).toEqual(["running", "queued", "waiting"]);
            await close();
        });
    });

    describe("abort", () => {
        it("rejects queued, waiting and later calls with the signal's reason, and lets the running one finish", async () => {
            const manual = new Manual();
            const { proxy, tryProxy } = startProxyFrom(() => manual, controller.signal, { bufferSizePerPartition: 1 });
            const running = proxy.run("running");
            const pending = [outcome(proxy.run("queued")), outcome(proxy.run("waiting for room"))];
            await manual.start("running");
            const reason = new Error("shutting down");
            controller.abort(reason);

            pending.push(outcome(proxy.run("later")), outcome(tryProxy.run("later")!));
            for (const result of await Promise.all(pending)) expect(result).toEqual(["rejected", reason]);
            manual.finish("running");
            await expect(running).resolves.toBe("running");
            expect(manual.started).toEqual(["running"]);
        });

        it("rejects calls on a signal that was aborted from the start", async () => {
            controller.abort();
            const { proxy, close } = startProxy(Account, controller.signal);
            await expect(proxy.deposit("a", 1)).rejects.toBe(controller.signal.reason);
            await close();
        });

        it("still makes close() wait for the running method", async () => {
            const manual = new Manual();
            const { proxy, close } = startProxyFrom(() => manual, controller.signal);
            const events: string[] = [];
            const running = proxy.run("running").then(() => events.push("method finished"));
            const queued = outcome(proxy.run("queued"));
            await manual.start("running");

            controller.abort();
            const closing = close().then(() => events.push("closed"));
            await queued;
            await new Promise((r) => setTimeout(r, 20)); // A close() that does not wait ends in here.
            expect(events).toEqual([]);

            manual.finish("running");
            await Promise.all([running, closing]);
            expect(events).toEqual(["method finished", "closed"]);
            expect(manual.started).toEqual(["running"]);
        });
    });

    describe("close()", () => {
        it("runs the calls in the queue and rejects those waiting for room", async () => {
            const { proxy, close } = startProxy(Account, controller.signal, { bufferSizePerPartition: 1 });
            const calls = [1, 2, 3, 4].map((n) => outcome(proxy.deposit("a", n)));
            await close();
            const results = await Promise.all(calls);
            expect(results.slice(0, 2)).toEqual([["resolved", 1], ["resolved", 3]]);
            for (const [how, error] of results.slice(2)) {
                expect(how).toBe("rejected");
                expect(String(error)).toMatch(/closed/);
            }
        });

        it("can be called more than once, and every call waits", async () => {
            const manual = new Manual();
            const { proxy, close } = startProxyFrom(() => manual, controller.signal);
            const running = proxy.run("running");
            await manual.start("running");
            let closed = 0;
            const closing = [close(), close()].map((closing) => closing.then(() => closed++));
            await new Promise((r) => setTimeout(r, 20)); // A close() that does not wait ends in here.
            expect(closed).toBe(0);
            manual.finish("running");
            await Promise.all([running, ...closing, close()]);
        });
    });

    describe("a keyExtractor that ends the proxy", () => {
        for (const how of ["abort", "close"] as const) {
            for (const via of ["proxy", "tryProxy"] as const) {
                it(`rejects the ${via} call it was asked about on ${how}, and does not run it`, async () => {
                    const work = vi.fn();
                    const handle = startProxyFrom(() => ({ work: () => work() }), controller.signal, {
                        keyExtractor: () => {
                            if (how === "abort") controller.abort();
                            else void handle.close();
                            return 0;
                        },
                    });
                    const hang = new Promise((_, reject) => setTimeout(() => reject(new Error("HUNG")), 500));
                    await expect(Promise.race([handle[via].work(), hang])).rejects.toThrow(/aborted|closed/);
                    expect(work).not.toHaveBeenCalled();
                });
            }
        }
    });

    it("does not ask keyExtractor about calls made after an abort or close", async () => {
        const keyExtractor = vi.fn(() => {
            throw new Error("unexpected");
        });
        const aborted = startProxy(Account, controller.signal, { keyExtractor });
        const closed = startProxy(Account, new AbortController().signal, { keyExtractor });
        const reason = new Error("shutting down");
        controller.abort(reason);
        await closed.close();
        for (const via of ["proxy", "tryProxy"] as const) {
            await expect(aborted[via].deposit("a", 1)).rejects.toBe(reason);
            await expect(closed[via].deposit("a", 1)).rejects.toThrow(/closed/);
        }
        expect(keyExtractor).not.toHaveBeenCalled();
    });

    describe("queue options", () => {
        it.each(["partitionCount", "bufferSizePerPartition"] as const)("validates %s before starting a shard", (name) => {
            const factory = vi.fn(() => new Account());
            for (const value of [NaN, 1.5, 0, -1, Infinity, Number.MAX_SAFE_INTEGER + 1]) {
                const start = () => startProxyFrom(factory, controller.signal, { [name]: value });
                expect(start).toThrow(new RangeError(`proxxy: ${name} must be a positive safe integer`));
            }
            expect(factory).not.toHaveBeenCalled();
        });
    });

    describe("callTimeoutMs", () => {
        beforeEach(() => void vi.useFakeTimers());
        afterEach(() => void vi.useRealTimers());

        it("rejects a stuck call and those behind it, never runs the latter, and keeps the shard until the former ends", async () => {
            const manual = new Manual();
            const { proxy, close } = startProxyFrom(() => manual, controller.signal, {
                bufferSizePerPartition: 1,
                callTimeoutMs: 1000,
            });
            const calls = ["stuck", "queued", "waiting for room"].map((id) => outcome(proxy.run(id)));
            await vi.advanceTimersByTimeAsync(1000);
            const errors = (await Promise.all(calls)).map(([, error]) => error);
            for (const error of errors) expect(error).toBeInstanceOf(CallTimeoutError);
            expect(errors.map((error) => (error as CallTimeoutError).started)).toEqual([true, false, false]);

            // Still held: running the next one now would overlap the stuck one.
            const next = proxy.run("next");
            await vi.advanceTimersByTimeAsync(500);
            expect(manual.started).toEqual(["stuck"]);
            manual.finish("stuck");
            await vi.advanceTimersByTimeAsync(100);
            expect(manual.started).toEqual(["stuck", "next"]);
            manual.finish("next");
            await expect(next).resolves.toBe("next");
            await Promise.all([close(), vi.runAllTimersAsync()]);
        });

        it("leaves other shards alone", async () => {
            const shards = [new Manual(), new Manual()];
            const { proxy } = startProxyFrom((i) => shards[i], controller.signal, {
                partitionCount: 2,
                keyExtractor: byFirstArg,
                callTimeoutMs: 1000,
            });
            const stuck = outcome(proxy.run("0"));
            await vi.advanceTimersByTimeAsync(1000);
            await expect(stuck).resolves.toMatchObject(["rejected", { started: true }]);

            const other = proxy.run("1");
            await shards[1].start("1");
            shards[1].finish("1");
            await expect(other).resolves.toBe("1");
        });

        it("does not run a call whose time passed while the event loop was held, before its timer could fire", async () => {
            vi.useRealTimers();
            const manual = new Manual();
            const { proxy, close } = startProxyFrom(() => manual, controller.signal, { callTimeoutMs: 5 });
            const call = outcome(proxy.run("too late"));
            const until = performance.now() + 20;
            while (performance.now() < until);
            await expect(call).resolves.toMatchObject(["rejected", { name: "CallTimeoutError", started: false }]);
            expect(manual.started).toEqual([]);
            await close();
        });

        it("does not start the time over after keyExtractor", async () => {
            const manual = new Manual();
            const { proxy, close } = startProxyFrom(() => manual, controller.signal, {
                callTimeoutMs: 1000,
                keyExtractor: () => {
                    vi.advanceTimersByTime(600);
                    return 0;
                },
            });
            const settled = vi.fn();
            const call = outcome(proxy.run("slow"));
            void call.then(settled);
            await vi.advanceTimersByTimeAsync(399);
            expect(settled).not.toHaveBeenCalled();
            await vi.advanceTimersByTimeAsync(1);
            await expect(call).resolves.toMatchObject(["rejected", { name: "CallTimeoutError", started: true }]);
            manual.finish("slow");
            await Promise.all([close(), vi.runAllTimersAsync()]);
        });

        it("counts the time that keyExtractor takes", async () => {
            const work = vi.fn();
            const { proxy } = startProxyFrom(() => ({ work: () => work() }), controller.signal, {
                callTimeoutMs: 1000,
                keyExtractor: () => {
                    vi.advanceTimersByTime(1000);
                    return 0;
                },
            });
            await expect(outcome(proxy.work())).resolves.toMatchObject([
                "rejected",
                { name: "CallTimeoutError", started: false },
            ]);
            expect(work).not.toHaveBeenCalled();
        });

        it("delivers a result that a held event loop made late", async () => {
            vi.useRealTimers();
            const { proxy, close } = startProxyFrom(
                () => ({
                    work: () => {
                        const until = performance.now() + 20;
                        while (performance.now() < until);
                        return "done";
                    },
                }),
                controller.signal,
                { callTimeoutMs: 5 }
            );
            await expect(proxy.work()).resolves.toBe("done");
            await close();
        });

        it("settles a call once when the time runs out and the signal aborts together", async () => {
            const manual = new Manual();
            const { proxy, close } = startProxyFrom(() => manual, controller.signal, { callTimeoutMs: 1000 });
            const running = outcome(proxy.run("running"));
            const queued = outcome(proxy.run("queued"));
            setTimeout(() => controller.abort(), 1000);
            await vi.advanceTimersByTimeAsync(1000);
            await expect(running).resolves.toMatchObject(["rejected", { name: "CallTimeoutError", started: true }]);
            await expect(queued).resolves.toMatchObject(["rejected", { name: "CallTimeoutError", started: false }]);
            manual.finish("running");
            await Promise.all([close(), vi.runAllTimersAsync()]);
            expect(manual.started).toEqual(["running"]);
        });

        it("must fit a timer", () => {
            for (const callTimeoutMs of [0, -1, NaN, Infinity, 2 ** 31]) {
                expect(() => startProxy(Account, controller.signal, { callTimeoutMs })).toThrow(/callTimeoutMs/);
            }
        });
    });

    describe("tryProxy", () => {
        it("returns undefined without running the method when the queue is full, and accepts again once there is room", async () => {
            const manual = new Manual();
            const { proxy, tryProxy, close } = startProxyFrom(() => manual, controller.signal, { bufferSizePerPartition: 1 });
            const running = proxy.run("running");
            await manual.start("running");
            const queued = tryProxy.run("queued");
            expect(queued).toBeInstanceOf(Promise);
            expect(tryProxy.run("refused")).toBeUndefined();

            manual.finish("running");
            await running;
            await manual.start("queued");
            const accepted = tryProxy.run("accepted");
            expect(accepted).toBeInstanceOf(Promise);
            manual.finish("queued");
            await manual.start("accepted");
            manual.finish("accepted");
            await expect(Promise.all([queued, accepted])).resolves.toEqual(["queued", "accepted"]);
            expect(manual.started).toEqual(["running", "queued", "accepted"]);
            await close();
        });

        it("rejects, rather than refuses, once closed", async () => {
            const { tryProxy, close } = startProxy(Account, controller.signal);
            await close();
            await expect(tryProxy.deposit("a", 1)).rejects.toThrow(/closed/);
        });

        it("propagates errors from the method and from keyExtractor", async () => {
            const { tryProxy, close } = startProxy(Account, controller.signal, {
                keyExtractor: (method) => {
                    if (method === "deposit") throw new Error("no key");
                    return 0;
                },
            });
            await expect(tryProxy.explode()).rejects.toThrow("boom");
            await expect(tryProxy.deposit("a", 1)).rejects.toThrow("no key");
            await close();
        });
    });

    describe("startProxyFrom", () => {
        it("builds one object per shard with its index, and sees functions however they are defined", async () => {
            const built: number[] = [];
            const { proxy, close } = startProxyFrom(
                (index) => {
                    built.push(index);
                    return { size: 3, where: (_key: number) => index, async twice(x: number) { return x * 2; } };
                },
                controller.signal,
                { partitionCount: 3, keyExtractor: byFirstArg }
            );
            expect(built).toEqual([0, 1, 2]);
            await expect(proxy.where(2)).resolves.toBe(2);
            await expect(proxy.twice(4)).resolves.toBe(8);
            expect(() => proxy.size).toThrow(/not a method/);
            await close();
        });

        it("treats a getter as a property, without running it", async () => {
            const getter = vi.fn(() => () => "value");
            const { proxy, close } = startProxyFrom(
                () => Object.defineProperty({} as { read: () => string }, "read", { get: getter }),
                controller.signal
            );
            expect(() => proxy.read).toThrow(/not a method/);
            expect(getter).not.toHaveBeenCalled();
            await close();
        });

        it("keeps the shard going when looking a method up throws", async () => {
            const { proxy, close } = startProxyFrom(
                (index) => {
                    const target = { read: () => "read", ping: () => "ok" };
                    if (index === 0) return target;
                    return Object.defineProperty(target, "read", {
                        get() {
                            throw new Error("disconnected");
                        },
                    });
                },
                controller.signal,
                { partitionCount: 2, keyExtractor: () => 1 }
            );
            await expect(proxy.read()).rejects.toThrow("disconnected");
            await expect(proxy.ping()).resolves.toBe("ok");
            await close();
        });

        it("accepts an object that is itself a Proxy, such as another proxxy", async () => {
            const inner = startProxy(Account, controller.signal);
            const outer = startProxyFrom(() => inner.proxy, controller.signal);
            await expect(outer.proxy.deposit("a", 3)).resolves.toBe(3);
            await outer.close();
            await inner.close();
        });

        it("throws what the factory throws, and listens to nothing afterwards", () => {
            const listen = vi.spyOn(controller.signal, "addEventListener");
            expect(() =>
                startProxyFrom(
                    (index) => {
                        if (index === 1) throw new Error("no connection");
                        return new Manual();
                    },
                    controller.signal,
                    { partitionCount: 3 }
                )
            ).toThrow("no connection");
            expect(listen).not.toHaveBeenCalled();
        });
    });

    // Item #5: this file itself. Listed for completeness — all the scenarios above are the
    // regression coverage that didn't exist before.
});
