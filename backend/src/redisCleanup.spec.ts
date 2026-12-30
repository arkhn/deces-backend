import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { Queue, QueueEvents, Worker } from 'bullmq';
import type { Redis } from 'ioredis';
import { REMOVAL_BATCH_SIZE, removeOldData } from './redisCleanup';
import { redisConnection as connection } from './redisConnection';

const HOUR = 3600 * 1000;
const PATIENT = 'DUPONT-TEST';

describe('redisCleanup.ts - Remove old data', () => {
  const queue = new Queue('cleanup-test', { connection });
  const queueEvents = new QueueEvents('cleanup-test', { connection });
  const worker = new Worker('cleanup-test', (job) => job.data.fail
    ? Promise.reject(new Error('expected failure'))
    : Promise.resolve({ lastName: job.data.lastName }), { connection });

  const getClient = async (): Promise<Redis> => await queue.client as unknown as Redis;

  const run = async (jobId: string, data: any = {}): Promise<void> => {
    const job = await queue.add(jobId, { lastName: PATIENT, randomKey: 'secret', ...data }, { jobId });
    await job.waitUntilFinished(queueEvents).catch((): void => undefined);
  };

  const ageJob = async (jobId: string, state: 'completed'|'failed', age: number): Promise<void> => {
    await (await getClient()).zadd(queue.toKey(state), Date.now() - age, jobId);
  };

  const readEvents = async (): Promise<string> =>
    JSON.stringify(await (await getClient()).xrange(queue.toKey('events'), '-', '+'));

  beforeAll(async () => {
    await queueEvents.waitUntilReady();
    await worker.waitUntilReady();
  });

  beforeEach(async () => {
    await queue.clean(0, 0, 'completed');
    await queue.clean(0, 0, 'failed');
    await (await getClient()).del(queue.toKey('events'));
  });

  afterAll(async () => {
    await worker.close();
    await queueEvents.close();
    await queue.obliterate({ force: true });
    await queue.close();
  });

  it('removes old completed and failed jobs, keeps recent ones', async () => {
    await run('old-completed');
    await run('old-failed', { fail: true });
    await run('recent-completed');
    await run('recent-failed', { fail: true });
    await ageJob('old-completed', 'completed', 2 * HOUR);
    await ageJob('old-failed', 'failed', 2 * HOUR);

    await removeOldData(queue, HOUR);

    expect(await queue.getJob('old-completed')).toBeUndefined();
    expect(await queue.getJob('old-failed')).toBeUndefined();
    expect(await queue.getJob('recent-completed')).toBeDefined();
    expect(await queue.getJob('recent-failed')).toBeDefined();
  });

  it('keeps jobs that are not finished', async () => {
    await queue.add('unfinished', {}, { jobId: 'unfinished', delay: HOUR, timestamp: Date.now() - 2 * HOUR });

    await removeOldData(queue, 0);

    expect(await queue.getJob('unfinished')).toBeDefined();
    await queue.remove('unfinished');
  });

  it('removes a backlog larger than one batch', async () => {
    const client = await getClient();
    const finishedOn = Date.now() - 2 * HOUR;
    const pipeline = client.pipeline();
    const backlogSize = 2 * REMOVAL_BATCH_SIZE + 1;
    for (let i = 0; i < backlogSize; i++) {
      pipeline.hset(queue.toKey(`backlog-${i}`), { name: 'backlog', data: '{}', finishedOn });
      pipeline.zadd(queue.toKey('completed'), finishedOn, `backlog-${i}`);
    }
    await pipeline.exec();

    await removeOldData(queue, HOUR);

    expect(await queue.getCompletedCount()).toBe(0);
    expect(await client.exists(queue.toKey('backlog-0'), queue.toKey(`backlog-${backlogSize - 1}`))).toBe(0);
  });

  it('removes the match results of old events, keeps recent ones', async () => {
    await run('old', { lastName: 'OLD-RESULT' });
    await new Promise(resolve => setTimeout(resolve, 500));
    const between = Date.now();
    await new Promise(resolve => setTimeout(resolve, 500));
    await run('recent', { lastName: 'RECENT-RESULT' });
    expect(await readEvents()).toContain('OLD-RESULT');

    await removeOldData(queue, Date.now() - between);

    const events = await readEvents();
    expect(events).not.toContain('OLD-RESULT');
    expect(events).toContain('RECENT-RESULT');
  });
});
