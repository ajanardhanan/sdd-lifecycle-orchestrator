import { NativeConnection, Worker } from '@temporalio/worker';
import * as activities from './activities';

export const TASK_QUEUE = 'sdd-lifecycle';

async function connectWithRetry(address: string, retries = 30): Promise<NativeConnection> {
  let lastErr: unknown;
  for (let i = 0; i < retries; i++) {
    try {
      return await NativeConnection.connect({ address });
    } catch (err) {
      lastErr = err;
      await new Promise((r) => setTimeout(r, 1000));
    }
  }
  throw lastErr;
}

async function run() {
  const address = process.env.TEMPORAL_ADDRESS ?? '127.0.0.1:7233';
  const connection = await connectWithRetry(address);

  const worker = await Worker.create({
    connection,
    namespace: 'default',
    taskQueue: TASK_QUEUE,
    workflowsPath: require.resolve('./workflows'),
    activities,
  });

  console.log(`[Temporal Worker] Connected to ${address} | TaskQueue: ${TASK_QUEUE}`);
  await worker.run();
}

run().catch((err) => {
  console.error('[Temporal Worker] Fatal error:', err);
  process.exit(1);
});
