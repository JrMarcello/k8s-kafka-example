import { Kafka, logLevel } from 'kafkajs';
import { Inventory } from './models/inventory';

export async function buildKafkaConsumer(topic: string) {
  const brokers = (process.env.KAFKA_BROKERS ?? 'kafka.study-lab.svc.cluster.local:9092').split(',');
  const kafka = new Kafka({ brokers, clientId: 'inventory-service', logLevel: logLevel.INFO });
  const consumer = kafka.consumer({ groupId: 'inventory-service' });

  await consumer.connect();
  await consumer.subscribe({ topic, fromBeginning: false });

  await consumer.run({
    eachMessage: async ({ message }) => {
      if (!message.value) return;
      const payload = JSON.parse(message.value.toString());
      await Inventory.updateOne(
        { sku: payload.sku },
        { $inc: { quantity: -payload.quantity } },
        { upsert: true }
      );
    }
  });

  return consumer;
}
