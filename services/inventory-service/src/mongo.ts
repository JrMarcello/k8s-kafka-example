import mongoose from 'mongoose';

export async function connectMongo() {
  const uri = process.env.MONGO_URI ?? 'mongodb://mongo-0.mongo:27017/orders?replicaSet=rs0';
  await mongoose.connect(uri, {
    serverSelectionTimeoutMS: 5000,
    retryWrites: true,
    maxPoolSize: 10
  });
  return mongoose;
}
