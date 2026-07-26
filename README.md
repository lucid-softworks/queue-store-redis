# `@lucid-softworks/queue-store-redis`

An atomic Redis `QueueStore` for clients exposing the node-redis
`sendCommand(string[])` contract.

```sh
npm install @lucid-softworks/queue-store-redis redis
```

```ts
import { createClient } from "redis";
import { RedisQueueStore } from "@lucid-softworks/queue-store-redis";

const redis = createClient();
await redis.connect();

const store = new RedisQueueStore(redis, { prefix: "my-service:jobs" });
```

Add, claim, save, heartbeat, delete, and deduplication lookup use Lua scripts so
each state transition is atomic. Claims recover expired leases and choose the
highest priority eligible job, then creation time and id. The baseline claim
script scans the queue's job-id set, favoring correctness and portability; use
separate prefixes to bound very large independent queues.

Jobs use one string key each, plus a job-id set and optional deduplication keys.
Terminal saves remove their active deduplication mapping. No migration step is
required. The prefix must be non-empty.
