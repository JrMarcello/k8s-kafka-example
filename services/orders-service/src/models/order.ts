import { Schema, model } from 'mongoose';

const orderSchema = new Schema(
  {
    sku: { type: String, required: true },
    quantity: { type: Number, required: true }
  },
  { timestamps: true }
);

export const Order = model('Order', orderSchema);
