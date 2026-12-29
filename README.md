# @on-the-ground/proxxy

Async proxies that shard an object across N independently-constructed instances and dispatch
method calls onto per-shard [`@on-the-ground/daemonizer`](https://github.com/on-the-ground/daemonizer-js)
`Daemon` queues — a JS/TS counterpart to [proxxy](https://github.com/on-the-ground/proxxy) (JVM).

## 🚀 Installation

```bash
yarn add @on-the-ground/proxxy
# or
npm install @on-the-ground/proxxy
```

## 📁 Directory Structure

```
src/
├── index.ts   # Entry point
└── proxxy.ts  # startProxy, startProxyFrom
```

## ✅ Features

- Wraps a `constructor` — not a live instance — and builds one independent instance per shard (via `new constructor()`), so shards never share mutable state. Keys that map to the same shard do share its instance — see [State per key](#state-per-key)
- A caller-supplied `keyExtractor` routes each call to a shard; calls routed to the same shard are strictly ordered, calls on different shards run concurrently
- Every call returns `Promise<Awaited<R>>`, propagating the method's result or thrown error straight back to the caller — proxxy never swallows or redirects errors, that's the caller's call
- A bounded queue between the call and the method: when it is full, `proxy` waits for room and `tryProxy` refuses — see [Backpressure](#backpressure)
- Optional time limit per call
- Cancellation via `AbortSignal`: calls that have not started, and later ones, reject with the signal's reason
- `close()` returns a `Promise<void>` that resolves once no method is running or will run, also after an abort — see [Shutting down](#shutting-down)
- Only methods are proxied — plain property access (get and set) throws, since a single field has no coherent value once state is sharded
- With `startProxy`, proxied methods must use regular method syntax (`method() {}`), not arrow-function class fields (`method = () => {}`) — see [Method syntax](#method-syntax) below

## Usage

```ts
import { startProxy } from "@on-the-ground/proxxy";

class AccountStore {
  // One entry per account: accounts on the same shard share this instance.
  private balances = new Map<string, number>();

  async deposit(id: string, amount: number) {
    const balance = (this.balances.get(id) ?? 0) + amount;
    this.balances.set(id, balance);
    return balance;
  }
}

const controller = new AbortController();
const { proxy, close } = startProxy(AccountStore, controller.signal, {
  partitionCount: 4,
  // calls for the same accountId must land on the same shard to observe each other
  keyExtractor: (_method, args) => hashOf(args[0] as string),
});

await Promise.all([
  proxy.deposit("acct-1", 100), // 100
  proxy.deposit("acct-1", 50),  // 150 — same shard, runs after the first call
  proxy.deposit("acct-2", 10),  // 10 — runs concurrently with acct-1's calls if on another shard
]);

await close();
```

Wrapping a single object with no sharding at all is just the default: omit `partitionCount`
(defaults to `1`) and `keyExtractor` (defaults to always routing to shard 0).

### State per key

Each shard owns one instance, and different keys may map to the same shard. When keys must not
see each other's state, keep it per key inside the instance, as `balances` does above.

### Backpressure

**Compatibility note:** `partitionCount` and `bufferSizePerPartition` must be positive safe integers.
Passing a fraction or `NaN` now throws a `RangeError` naming the option before any shard starts.
Omit the options for the defaults of one shard and ten queued calls per shard.

Each shard runs one call at a time and queues up to `bufferSizePerPartition` more (default 10).
A caller chooses what happens when that queue is full:

```ts
const { proxy, tryProxy } = startProxy(AccountStore, controller.signal);

await proxy.deposit("acct-1", 100);              // waits for room

const deposit = tryProxy.deposit("acct-1", 100); // never waits for room
if (!deposit) return busy();                     // undefined: refused, the method did not run
await deposit;
```

Both share the same queues, and calls run in the order they were made: while others wait for
room, `tryProxy` refuses rather than getting ahead of them. Waiting suits calls made in the middle of some work; refusing suits
the place where work begins, since nothing has been done yet.

The number of calls waiting for room is not limited. `callTimeoutMs` limits how long each one
waits; where the number itself must stay bounded, use `tryProxy`.

### Time limit

```ts
startProxy(AccountStore, controller.signal, { callTimeoutMs: 3000 });
```

A call that takes longer, time in the queue included, rejects with `CallTimeoutError`. Its
`started` tells whether the method ever ran:

- `false` — it was still queued, and never will run.
- `true` — it was running. It may still take effect, and it keeps its shard until it actually
  finishes, so that the next call never overlaps it. Give the method a way to end, such as a
  socket timeout; until it does, later calls on that shard time out as well.

When something holds the event loop, such as a long synchronous method, no timer can fire. A call
that has not started by its time still never runs, but one that finishes meanwhile delivers its
result, late as it is: a known outcome is worth more than an error that leaves it open.

### Objects built by a function

`startProxyFrom` takes a factory in place of a class. It is called once per shard:

```ts
const { proxy } = startProxyFrom(() => redisStore(connection), controller.signal, {
  partitionCount: 32,
  keyExtractor: (_method, args) => hashOf(args[0] as string),
});
```

Any function on the object it returns is a method, arrow functions included. A getter is a
property, even if it returns a function. Shards share state
if the factory returns the same object, or objects over the same connection. That is fine when
sharding is only there to order and limit the calls.

### Shutting down

`close()` resolves once no method is running or will run, so whatever the methods use can be
released after it:

```ts
controller.abort(); // optional: rejects the calls that have not started
await close();
await database.disconnect();
```

Without the abort, calls already in a queue still run first, while those waiting for room are
rejected. A method that never finishes keeps `close()` waiting, so give methods a way to end.

## Method syntax

This applies to `startProxy`. Define proxied methods with regular method syntax:

```ts
class Account {
  async deposit(id: string, amount: number) { /* ... */ } // ✅ visible to startProxy
}
```

Not as arrow-function class fields:

```ts
class Account {
  deposit = async (id: string, amount: number) => { /* ... */ }; // ❌ not recognized
}
```

`startProxy` tells methods apart from plain properties by checking `constructor.prototype`,
without constructing a throwaway instance just to inspect its shape. Regular methods live on
the prototype; arrow-function class fields are assigned per-instance in the constructor, so
they're invisible until an instance already exists. This costs nothing in practice — proxxy
always invokes methods via `fn.apply(instance, args)`, so the usual reason to reach for an
arrow field (auto-bound `this`) doesn't apply here.

## 🔧 Build

```bash
yarn build
```

## 🧪 Testing

```bash
yarn test       # vitest
yarn typecheck  # tsc --noEmit, covers src/ and test/
```
