import { expect, it, vi } from 'vitest';
import supertest from 'supertest';
import loggerStream from './logger';
import { app } from './server';

it('logs the Job header of a response as an object', async () => {
  const write = vi.spyOn(loggerStream, 'write');
  app.get('/job-header', (_req, res) => { res.setHeader('Job', JSON.stringify({ rows: 100 })).send('ok'); });
  // The routes of the app end with a 404 handler: the test route has to run before it.
  const layers = (app as any)._router.stack;
  layers.splice(layers.findIndex((layer: any) => layer.name === 'logger') + 1, 0, layers.pop());

  await supertest(app).get('/job-header').expect(200);

  const logs = write.mock.calls.map(([line]) => JSON.parse(line).backend);
  expect(logs).toContainEqual(expect.objectContaining({ url: '/job-header', job: { rows: 100 } }));
});
