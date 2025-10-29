import { Schema, model } from 'mongoose';

const inventorySchema = new Schema(
  {
    sku: { type: String, required: true, unique: true },
    quantity: { type: Number, required: true, default: 0 }
  },
  { timestamps: true }
);

export const Inventory = model('Inventory', inventorySchema);
