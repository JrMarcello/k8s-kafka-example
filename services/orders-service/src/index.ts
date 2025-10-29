import 'dotenv/config';
import express from 'express';
import pino from 'pino';
import { connectMongo } from './mongo';
import { buildKafkaProducer } from './kafka';
import { Order } from './models/order';

const log = pino({ name: 'orders-service' });
const app = express();
app.use(express.json());

const kafkaTopic = process.env.KAFKA_TOPIC ?? 'orders.created';
const port = Number(process.env.PORT ?? 3000);

async function main() {
  const mongo = await connectMongo();
  const producer = await buildKafkaProducer();

  app.post('/orders', async (req, res) => {
    try {
      const { sku, quantity } = req.body;
      const order = await Order.create({ sku, quantity });
      await producer.send({
        topic: kafkaTopic,
        messages: [{ value: JSON.stringify({ orderId: order.id, sku, quantity }) }]
      });
      res.status(201).json(order);
    } catch (err) {
      log.error({ err }, 'failed to process order');
      res.status(500).json({ message: 'internal error' });
    }
  });

  app.get('/health', (_req, res) => res.json({ status: 'ok' }));

  app.listen(port, () => log.info({ port }, 'orders-service ready'));

  process.on('SIGTERM', async () => {
    log.info('shutting down');
    await producer.disconnect();
    process.exit(0);
  });
}

main().catch((err) => {
  log.error({ err }, 'startup failure');
  process.exit(1);
});
