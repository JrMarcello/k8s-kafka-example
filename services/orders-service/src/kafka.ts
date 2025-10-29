import { Kafka, logLevel } from 'kafkajs';

export async function buildKafkaProducer() {
  const brokers = (process.env.KAFKA_BROKERS ?? 'kafka.study-lab.svc.cluster.local:9092').split(',');
  const kafka = new Kafka({ brokers, clientId: 'orders-service', logLevel: logLevel.INFO });
  const producer = kafka.producer();
  await producer.connect();
  return producer;
}
