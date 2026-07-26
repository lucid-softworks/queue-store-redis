import { type QueueJob } from "@lucid-softworks/queue-core";
import {
  queueJobToRecord,
  serializeQueueJobRecord,
} from "@lucid-softworks/queue-store-codec";
import { describe, expect, it } from "vitest";

import { RedisQueueStore, type RedisQueueClient } from "../src/index.js";

class ScriptedRedisClient implements RedisQueueClient {
  readonly calls: readonly string[][] = [];

  constructor(readonly responses: unknown[]) {}

  async sendCommand(arguments_: readonly string[]): Promise<unknown> {
    (this.calls as string[][]).push([...arguments_]);
    return this.responses.shift();
  }
}

const job = (id: string, overrides: Partial<QueueJob> = {}): QueueJob => ({
  attempt: 0,
  availableAt: 0,
  createdAt: 0,
  data: { id },
  id,
  maxAttempts: 2,
  name: "work",
  priority: 0,
  state: "waiting",
  updatedAt: 0,
  ...overrides,
});

const source = (value: QueueJob): string =>
  serializeQueueJobRecord(queueJobToRecord(value));

describe("RedisQueueStore", () => {
  it("adds jobs atomically with and without deduplication", async () => {
    const client = new ScriptedRedisClient([1, 0]);
    expect(() => new RedisQueueStore(client, { prefix: "" })).toThrow(
      TypeError,
    );
    const store = new RedisQueueStore(client);
    expect(await store.add(job("plain"))).toBe(true);
    expect(await store.add(job("dedupe", { deduplicationKey: "key" }))).toBe(
      false,
    );
    expect(client.calls[0]?.[0]).toBe("EVAL");
    expect(client.calls[0]?.[1]).toContain("queue:add");
    expect(client.calls[1]).toContain("lucid:queue:dedupe:key");
  });

  it("gets and lists string or binary records in deterministic order", async () => {
    const first = job("a", { createdAt: 1 });
    const second = job("b", { createdAt: 0 });
    const third = job("c", { createdAt: 0 });
    const encoder = new TextEncoder();
    const client = new ScriptedRedisClient([
      undefined,
      42,
      source(first),
      encoder.encode(source(second)),
      "not-an-array",
      [],
      [encoder.encode("c"), "b", "a"],
      [source(third), source(second), source(first), undefined],
      ["a"],
      "not-an-array",
    ]);
    const store = new RedisQueueStore(client, { prefix: "queue" });
    expect(await store.get("missing")).toBeUndefined();
    expect(await store.get("number")).toBeUndefined();
    expect(await store.get("a")).toEqual(first);
    expect(await store.get("b")).toEqual(second);
    expect(await store.list()).toEqual([]);
    expect(await store.list()).toEqual([]);
    expect((await store.list()).map(({ id }) => id)).toEqual(["b", "c", "a"]);
    expect(await store.list()).toEqual([]);
  });

  it("claims with Lua filtering and validates lease options", async () => {
    const active = job("active", {
      attempt: 1,
      lease: { expiresAt: 10, token: "token", workerId: "worker" },
      state: "active",
    });
    const client = new ScriptedRedisClient([
      undefined,
      source(active),
      new TextEncoder().encode(source(active)),
    ]);
    const store = new RedisQueueStore(client);
    await expect(
      store.claim({ leaseDuration: 10, now: 0, workerId: "" }),
    ).rejects.toThrow(TypeError);
    await expect(
      store.claim({ leaseDuration: 0, now: 0, workerId: "worker" }),
    ).rejects.toThrow(RangeError);
    await expect(
      store.claim({
        leaseDuration: Number.NaN,
        now: 0,
        workerId: "worker",
      }),
    ).rejects.toThrow(RangeError);
    expect(
      await store.claim({
        leaseDuration: 10,
        now: 0,
        workerId: "worker",
      }),
    ).toBeUndefined();
    expect(
      await store.claim({
        leaseDuration: 10,
        names: [],
        now: 0,
        workerId: "worker",
      }),
    ).toEqual(active);
    expect(
      await store.claim({
        leaseDuration: 10,
        names: ["work"],
        now: 0,
        workerId: "worker",
      }),
    ).toEqual(active);
    expect(client.calls[0]?.[1]).toContain("queue:claim");
    expect(client.calls[0]).toContain("0");
    expect(client.calls[1]).toContain("1");
  });

  it("saves, heartbeats, deletes, and resolves deduplication mappings", async () => {
    const plain = job("plain");
    const dedupe = job("dedupe", { deduplicationKey: "key" });
    const active = job("active", {
      lease: { expiresAt: 10, token: "token", workerId: "worker" },
      state: "active",
    });
    const client = new ScriptedRedisClient([
      1,
      0,
      undefined,
      source(active),
      1,
      0,
      undefined,
      source(dedupe),
    ]);
    const store = new RedisQueueStore(client);
    await store.save(plain);
    await expect(store.save(dedupe)).rejects.toThrow("not found");
    await expect(store.heartbeat("active", "token", 0, 0)).rejects.toThrow(
      RangeError,
    );
    await expect(
      store.heartbeat("active", "token", 0, Number.NaN),
    ).rejects.toThrow(RangeError);
    expect(await store.heartbeat("active", "wrong", 0, 10)).toBeUndefined();
    expect(await store.heartbeat("active", "token", 0, 10)).toEqual(active);
    expect(await store.delete("plain")).toBe(true);
    expect(await store.delete("plain")).toBe(false);
    expect(await store.findByDeduplicationKey("missing")).toBeUndefined();
    expect(await store.findByDeduplicationKey("key")).toEqual(dedupe);
    expect(client.calls.some((call) => call[1]?.includes("queue:save"))).toBe(
      true,
    );
    expect(
      client.calls.some((call) => call[1]?.includes("queue:heartbeat")),
    ).toBe(true);
    expect(client.calls.some((call) => call[1]?.includes("queue:delete"))).toBe(
      true,
    );
    expect(
      client.calls.some((call) => call[1]?.includes("queue:find-dedupe")),
    ).toBe(true);
  });
});
