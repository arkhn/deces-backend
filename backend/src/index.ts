import { app } from './server';
import { chunkQueue, jobQueue } from './processStream';
import { startRedisCleanup } from './redisCleanup';

const port = 8080;

app.listen( port, () => {
  // eslint-disable-next-line no-console
  console.log( `server started at http://localhost:${ port }` );
} );

void startRedisCleanup([jobQueue, chunkQueue]);
