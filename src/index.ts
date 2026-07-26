import { randomUUID } from "node:crypto";

import {
  QueueJobNotFoundError,
  type QueueClaimOptions,
  type QueueJob,
  type QueueStore,
} from "@lucid-softworks/queue-core";
import {
  deserializeQueueJobRecord,
  queueJobFromRecord,
  queueJobToRecord,
  serializeQueueJobRecord,
} from "@lucid-softworks/queue-store-codec";

export interface RedisQueueClient {
  sendCommand(arguments_: readonly string[]): PromiseLike<unknown>;
}

const addScript = `
-- queue:add
if redis.call('EXISTS', KEYS[1]) == 1 then return 0 end
if ARGV[3] == '1' then
  local existing = redis.call('GET', KEYS[3])
  if existing then
    local payload = redis.call('GET', ARGV[4] .. existing)
    if payload then
      local job = cjson.decode(payload)
      local terminal = job.state == 'completed' or job.state == 'failed'
        or job.state == 'dead-letter' or job.state == 'cancelled'
      if not terminal then return 0 end
    end
    redis.call('DEL', KEYS[3])
  end
end
redis.call('SET', KEYS[1], ARGV[1])
redis.call('SADD', KEYS[2], ARGV[2])
if ARGV[3] == '1' then redis.call('SET', KEYS[3], ARGV[2]) end
return 1
`;

const claimScript = `
-- queue:claim
local ids = redis.call('SMEMBERS', KEYS[1])
local names = cjson.decode(ARGV[6])
local allowed = {}
for _, name in ipairs(names) do allowed[name] = true end
local filterNames = ARGV[7] == '1'
local best = nil
for _, id in ipairs(ids) do
  local key = ARGV[1] .. id
  local payload = redis.call('GET', key)
  if payload then
    local job = cjson.decode(payload)
    if job.state == 'active' and job.leaseExpiresAt ~= cjson.null
      and tonumber(job.leaseExpiresAt) <= tonumber(ARGV[2]) then
      job.state = 'waiting'
      job.availableAt = tonumber(ARGV[2])
      job.updatedAt = tonumber(ARGV[2])
      job.leaseToken = cjson.null
      job.leaseWorkerId = cjson.null
      job.leaseExpiresAt = cjson.null
      redis.call('SET', key, cjson.encode(job))
    end
    local eligible = (job.state == 'waiting' or job.state == 'scheduled')
      and tonumber(job.availableAt) <= tonumber(ARGV[2])
      and (not filterNames or allowed[job.name])
    if eligible and (not best
      or tonumber(job.priority) > tonumber(best.priority)
      or (tonumber(job.priority) == tonumber(best.priority)
        and tonumber(job.createdAt) < tonumber(best.createdAt))
      or (tonumber(job.priority) == tonumber(best.priority)
        and tonumber(job.createdAt) == tonumber(best.createdAt)
        and job.id < best.id)) then
      best = job
    end
  end
end
if not best then return nil end
best.state = 'active'
best.attempt = tonumber(best.attempt) + 1
best.updatedAt = tonumber(ARGV[2])
best.leaseToken = ARGV[5]
best.leaseWorkerId = ARGV[4]
best.leaseExpiresAt = tonumber(ARGV[2]) + tonumber(ARGV[3])
local encoded = cjson.encode(best)
redis.call('SET', ARGV[1] .. best.id, encoded)
return encoded
`;

const saveScript = `
-- queue:save
local oldPayload = redis.call('GET', KEYS[1])
if not oldPayload then return 0 end
local old = cjson.decode(oldPayload)
if old.deduplicationKey ~= cjson.null
  and (ARGV[3] == '0' or old.deduplicationKey ~= ARGV[2]) then
  redis.call('DEL', ARGV[4] .. old.deduplicationKey)
end
redis.call('SET', KEYS[1], ARGV[1])
local current = cjson.decode(ARGV[1])
local terminal = current.state == 'completed' or current.state == 'failed'
  or current.state == 'dead-letter' or current.state == 'cancelled'
if ARGV[3] == '1' then
  if terminal then redis.call('DEL', ARGV[4] .. ARGV[2])
  else redis.call('SET', ARGV[4] .. ARGV[2], current.id) end
end
return 1
`;

const heartbeatScript = `
-- queue:heartbeat
local payload = redis.call('GET', KEYS[1])
if not payload then return nil end
local job = cjson.decode(payload)
if job.state ~= 'active' or job.leaseToken ~= ARGV[1] then return nil end
job.leaseExpiresAt = tonumber(ARGV[2]) + tonumber(ARGV[3])
job.updatedAt = tonumber(ARGV[2])
local encoded = cjson.encode(job)
redis.call('SET', KEYS[1], encoded)
return encoded
`;

const deleteScript = `
-- queue:delete
local payload = redis.call('GET', KEYS[1])
if not payload then return 0 end
local job = cjson.decode(payload)
redis.call('DEL', KEYS[1])
redis.call('SREM', KEYS[2], ARGV[1])
if job.deduplicationKey ~= cjson.null then
  redis.call('DEL', ARGV[2] .. job.deduplicationKey)
end
return 1
`;

const findDedupeScript = `
-- queue:find-dedupe
local id = redis.call('GET', KEYS[1])
if not id then return nil end
local payload = redis.call('GET', ARGV[1] .. id)
if not payload then
  redis.call('DEL', KEYS[1])
  return nil
end
local job = cjson.decode(payload)
local terminal = job.state == 'completed' or job.state == 'failed'
  or job.state == 'dead-letter' or job.state == 'cancelled'
if terminal then
  redis.call('DEL', KEYS[1])
  return nil
end
return payload
`;

function text(value: unknown): string | undefined {
  if (typeof value === "string") return value;
  if (value instanceof Uint8Array) return new TextDecoder().decode(value);
  return undefined;
}

/** Atomic Lua-backed QueueStore for node-redis compatible clients. */
export class RedisQueueStore implements QueueStore {
  readonly #prefix: string;
  readonly #indexKey: string;
  readonly #jobPrefix: string;
  readonly #dedupePrefix: string;

  constructor(
    readonly client: RedisQueueClient,
    options: Readonly<{ prefix?: string }> = {},
  ) {
    this.#prefix = options.prefix ?? "lucid:queue";
    if (this.#prefix.length === 0)
      throw new TypeError("Redis queue prefix cannot be empty");
    this.#indexKey = `${this.#prefix}:jobs`;
    this.#jobPrefix = `${this.#prefix}:job:`;
    this.#dedupePrefix = `${this.#prefix}:dedupe:`;
  }

  async add(job: QueueJob): Promise<boolean> {
    const record = queueJobToRecord(job);
    const hasDedupe = record.deduplicationKey !== null;
    const result = await this.#eval(
      addScript,
      [
        this.#jobKey(job.id),
        this.#indexKey,
        hasDedupe
          ? this.#dedupeKey(record.deduplicationKey as string)
          : `${this.#dedupePrefix}_`,
      ],
      [
        serializeQueueJobRecord(record),
        job.id,
        hasDedupe ? "1" : "0",
        this.#jobPrefix,
      ],
    );
    return Number(result) === 1;
  }

  async get(id: string): Promise<QueueJob | undefined> {
    const result = await this.client.sendCommand(["GET", this.#jobKey(id)]);
    const source = text(result);
    return source === undefined
      ? undefined
      : queueJobFromRecord(deserializeQueueJobRecord(source));
  }

  async list(): Promise<readonly QueueJob[]> {
    const rawIds = await this.client.sendCommand(["SMEMBERS", this.#indexKey]);
    const ids = Array.isArray(rawIds)
      ? rawIds.map((id) => text(id) as string)
      : [];
    if (ids.length === 0) return [];
    const rawJobs = await this.client.sendCommand([
      "MGET",
      ...ids.map((id) => this.#jobKey(id)),
    ]);
    const jobs = (Array.isArray(rawJobs) ? rawJobs : [])
      .map((value) => text(value))
      .filter((value): value is string => value !== undefined)
      .map((source) => queueJobFromRecord(deserializeQueueJobRecord(source)));
    // Jobs is a fresh decoded array, so sorting cannot mutate caller state.
    // eslint-disable-next-line unicorn/no-array-sort
    return jobs.sort(
      (left, right) =>
        left.createdAt - right.createdAt || left.id.localeCompare(right.id),
    );
  }

  async claim(options: QueueClaimOptions): Promise<QueueJob | undefined> {
    if (options.workerId.length === 0)
      throw new TypeError("workerId cannot be empty");
    if (!Number.isFinite(options.leaseDuration) || options.leaseDuration <= 0)
      throw new RangeError("leaseDuration must be positive and finite");
    const source = text(
      await this.#eval(
        claimScript,
        [this.#indexKey],
        [
          this.#jobPrefix,
          String(options.now),
          String(options.leaseDuration),
          options.workerId,
          randomUUID(),
          JSON.stringify(options.names ?? []),
          options.names === undefined ? "0" : "1",
        ],
      ),
    );
    return source === undefined
      ? undefined
      : queueJobFromRecord(deserializeQueueJobRecord(source));
  }

  async save(job: QueueJob): Promise<void> {
    const record = queueJobToRecord(job);
    const hasDedupe = record.deduplicationKey !== null;
    const result = await this.#eval(
      saveScript,
      [this.#jobKey(job.id)],
      [
        serializeQueueJobRecord(record),
        record.deduplicationKey ?? "",
        hasDedupe ? "1" : "0",
        this.#dedupePrefix,
      ],
    );
    if (Number(result) === 0) throw new QueueJobNotFoundError(job.id);
  }

  async heartbeat(
    id: string,
    leaseToken: string,
    now: number,
    leaseDuration: number,
  ): Promise<QueueJob | undefined> {
    if (!Number.isFinite(leaseDuration) || leaseDuration <= 0)
      throw new RangeError("leaseDuration must be positive and finite");
    const source = text(
      await this.#eval(
        heartbeatScript,
        [this.#jobKey(id)],
        [leaseToken, String(now), String(leaseDuration)],
      ),
    );
    return source === undefined
      ? undefined
      : queueJobFromRecord(deserializeQueueJobRecord(source));
  }

  async delete(id: string): Promise<boolean> {
    const result = await this.#eval(
      deleteScript,
      [this.#jobKey(id), this.#indexKey],
      [id, this.#dedupePrefix],
    );
    return Number(result) === 1;
  }

  async findByDeduplicationKey(key: string): Promise<QueueJob | undefined> {
    const source = text(
      await this.#eval(
        findDedupeScript,
        [this.#dedupeKey(key)],
        [this.#jobPrefix],
      ),
    );
    return source === undefined
      ? undefined
      : queueJobFromRecord(deserializeQueueJobRecord(source));
  }

  #jobKey(id: string): string {
    return `${this.#jobPrefix}${id}`;
  }

  #dedupeKey(key: string): string {
    return `${this.#dedupePrefix}${key}`;
  }

  #eval(
    script: string,
    keys: readonly string[],
    arguments_: readonly string[],
  ): PromiseLike<unknown> {
    return this.client.sendCommand([
      "EVAL",
      script,
      String(keys.length),
      ...keys,
      ...arguments_,
    ]);
  }
}
