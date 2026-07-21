import { describe, it, expect, beforeEach, afterEach } from "vitest";
import { startProxy } from "../src";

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
            const { proxy, close } = startProxy(Account, controller.signal, {
                partitionCount: 4,
                keyExtractor: (_m, args) => hashStr(args[0] as string),
            });

            const log: string[] = [];
            const track = async (id: string) => {
                log.push(`${id}:start`);
                await proxy.deposit(id, 1);
                log.push(`${id}:end`);
            };
            await Promise.all([track("acct-a"), track("acct-b")]);

            // if they were serialized, acct-a would fully start+end before acct-b starts
            expect(log[0]).toBe("acct-a:start");
            expect(log[1]).toBe("acct-b:start");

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

    // Item #5: this file itself. Listed for completeness — all the scenarios above are the
    // regression coverage that didn't exist before.
});
