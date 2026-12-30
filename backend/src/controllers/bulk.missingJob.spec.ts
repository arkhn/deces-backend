import { describe, expect, it, vi } from 'vitest';
import express from 'express';
import { BulkController } from './bulk.controller';

const createRequest = (): { request: express.Request, response: any } => {
  const response: any = { send: vi.fn() };
  response.status = vi.fn().mockReturnValue(response);
  return { request: { res: response } as unknown as express.Request, response };
};

describe('BulkController - job that is not in Redis anymore', () => {
  const controller = new BulkController();

  it('answers 404 to a results request', async () => {
    const { request, response } = createRequest();
    await controller.downloadResults(request, 'csv', 'removed-job');
    expect(response.status).toHaveBeenCalledWith(404);
    expect(response.send).toHaveBeenCalledWith({ msg: 'job doesn\'t exists' });
  });

  it('answers 404 to a cancel request', async () => {
    const { request, response } = createRequest();
    await controller.deleteJob(request, 'removed-job');
    expect(response.status).toHaveBeenCalledWith(404);
    expect(response.send).toHaveBeenCalledWith({ msg: 'no job found' });
  });
});
