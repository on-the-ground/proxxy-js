// Plain JS because it needs Node's own modules, whose types this package does not otherwise need.
import { setFlagsFromString } from "node:v8";
import { runInNewContext } from "node:vm";
import { it, expect } from "vitest";
import { startProxyFrom } from "../src";

setFlagsFromString("--expose_gc");
const gc = runInNewContext("gc");

it("lets go of calls that timed out while waiting for room, even if the shard stays stuck", async () => {
    const { proxy } = startProxyFrom(() => ({ run: () => new Promise(() => {}) }), new AbortController().signal, {
        bufferSizePerPartition: 1,
        callTimeoutMs: 20,
    });
    // Counts the errors rather than keeping them: V8 lets an error hold on to the frames it came from.
    let timedOut = 0;
    const count = () => void timedOut++;
    const calls = [proxy.run().catch(count)];
    const args = Array.from({ length: 500 }, (_, i) => {
        const arg = { i };
        calls.push(proxy.run(arg).catch(count));
        return new WeakRef(arg);
    });
    await Promise.all(calls);
    expect(timedOut).toBe(501);
    await new Promise((r) => setTimeout(r, 5));
    gc();
    // The one in the queue stays there until the shard moves. A few more may still be on the stack.
    expect(args.filter((ref) => ref.deref()).length).toBeLessThan(10);
});
