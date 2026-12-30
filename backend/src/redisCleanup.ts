import { Queue } from 'bullmq';
import type { Redis } from 'ioredis';
import loggerStream from './logger';

const HOUR = 3600 * 1000;
// The age limit plus one interval must stay under 8 hours, the longest time patient data can stay in Redis.
const MAX_AGE = 7.5 * HOUR;
const CLEANUP_INTERVAL = 5 * 60 * 1000;
// Each batch is one Lua script, and Redis answers nobody else while it runs.
export const REMOVAL_BATCH_SIZE = 1000;

/**
 * Removes the finished jobs and the events older than `maxAge` milliseconds.
 * The events need their own removal: BullMQ copies the result of each job there, and limits them by number, not by age.
 */
export const removeOldData = async (queue: Queue, maxAge: number): Promise<void> => {
  for (const state of ['completed', 'failed'] as const) {
    let removedJobs: string[];
    do {
      removedJobs = await queue.clean(maxAge, REMOVAL_BATCH_SIZE, state);
    } while (removedJobs.length === REMOVAL_BATCH_SIZE);
  }
  // The BullMQ type leaves out MINID, but the client behind it is ioredis and accepts it.
  const client = await queue.client as unknown as Redis;
  await client.xtrim(queue.toKey('events'), 'MINID', Date.now() - maxAge);
};

/**
 * Cleans the queues now, then at each interval.
 * BullMQ can remove old jobs by itself, but only when another job finishes: never on an idle platform.
 */
export const startRedisCleanup = async (queues: Queue[]): Promise<void> => {
  for (const queue of queues) {
    try {
      await removeOldData(queue, MAX_AGE);
    } catch (e) {
      loggerStream.write(JSON.stringify({
        "backend": {
          "server-date": new Date(Date.now()).toISOString(),
          redisCleanupError: e.toString(),
          queue: queue.name
        }
      }));
    }
  }
  setTimeout(() => { void startRedisCleanup(queues); }, CLEANUP_INTERVAL);
};
