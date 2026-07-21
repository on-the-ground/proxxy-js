# @on-the-ground/proxxy-js

Async proxies that route method calls through [`@on-the-ground/daemonizer`](https://github.com/on-the-ground/daemonizer)'s `PartitionedDaemon`, giving per-method-name ordering with cross-method concurrency — a JS/TS counterpart to [proxxy](https://github.com/on-the-ground/proxxy) (JVM).

## 📁 Directory Structure

```
src/
├── index.ts   # Entry point
└── proxxy.ts  # startFireAndForgetProxy / startResumableProxy
```

## ✅ Features

- Wraps any object instance in a `Proxy` and dispatches its method calls onto a `PartitionedDaemon`
- Calls to the same method name are serialized; calls to different method names run concurrently
- Two proxy flavors:
  - `startFireAndForgetProxy` – every call returns `Promise<void>`; handler errors are surfaced via `reportError` but never reach the caller
  - `startResumableProxy` – every call returns `Promise<Awaited<R>>`, propagating the handler's result or thrown error back to the caller
- Cancellation via `AbortSignal`; `close()` returns a `Promise<void>` that resolves once the daemon has fully drained

## Usage

```ts
import { startResumableProxy } from "@on-the-ground/proxxy-js";

class Counter {
  private n = 0;
  async increment() {
    return ++this.n;
  }
}

const controller = new AbortController();
const { proxy, close } = startResumableProxy(new Counter(), controller.signal);

await proxy.increment(); // 1
await proxy.increment(); // 2

await close();
```

## 🔧 Build

```bash
yarn build
```

## 🧪 Testing

```bash
yarn test
```
