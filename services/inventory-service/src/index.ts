import 'dotenv/config';
import express from 'express';
import pino from 'pino';
import { connectMongo } from './mongo';
import { buildKafkaConsumer } from './kafka';
import { Inventory } from './models/inventory';

const log = pino({ name: 'inventory-service' });
const app = express();
const kafkaTopic = process.env.KAFKA_TOPIC ?? 'orders.created';
const port = Number(process.env.PORT ?? 3001);

async function main() {
  await connectMongo();
  const consumer = await buildKafkaConsumer(kafkaTopic);

  app.get('/inventory/:sku', async (req, res) => {
    const doc = await Inventory.findOne({ sku: req.params.sku });
    res.json({ sku: req.params.sku, quantity: doc?.quantity ?? 0 });
  });

  app.get('/health', (_req, res) => res.json({ status: 'ok' }));

  app.listen(port, () => log.info({ port }, 'inventory-service ready'));

  process.on('SIGTERM', async () => {
    log.info('shutting down');
    await consumer.disconnect();
    process.exit(0);
  });
}

main().catch((err) => {
  log.error({ err }, 'startup failure');
  process.exit(1);
});
