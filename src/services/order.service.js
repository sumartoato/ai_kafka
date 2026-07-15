const OrderModel = require('../db/order.model');
const { sendOrderCreated } = require('../producers/order.producer');
const logger = require('../utils/logger');

async function createOrder(orderData) {
  // Simpan ke database
  const order = await OrderModel.create(orderData);
  logger.info('Order created & saved', { id: order.id });

  // Kirim event ke Kafka
  await sendOrderCreated(order);

  return order;
}

async function getOrder(orderId) {
  const order = await OrderModel.findById(orderId);
  if (!order) {
    const err = new Error('Order not found');
    err.statusCode = 404;
    throw err;
  }
  return order;
}

async function listOrders({ page, limit, status } = {}) {
  const orders = await OrderModel.findAll({ page, limit, status });
  const total = await OrderModel.count(status);
  return { orders, total, page, limit };
}

async function cancelOrder(orderId) {
  const order = await OrderModel.findById(orderId);
  if (!order) {
    const err = new Error('Order not found');
    err.statusCode = 404;
    throw err;
  }
  if (order.status !== 'pending') {
    const err = new Error('Only pending orders can be cancelled');
    err.statusCode = 400;
    throw err;
  }
  return OrderModel.updateStatus(orderId, 'cancelled');
}

async function deleteOrder(orderId) {
  const order = await OrderModel.findById(orderId);
  if (!order) {
    const err = new Error('Order not found');
    err.statusCode = 404;
    throw err;
  }
  await OrderModel.delete(orderId);
  return { deleted: true };
}

module.exports = { createOrder, getOrder, listOrders, cancelOrder, deleteOrder };
