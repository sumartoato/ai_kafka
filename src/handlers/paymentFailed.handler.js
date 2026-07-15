const { sendNotification } = require('../producers/notification.producer');
const { restoreStock } = require('../services/stock.service');
const OrderModel = require('../db/order.model');
const logger = require('../utils/logger');

async function paymentFailedHandler(data) {
  logger.info('Payment failed', { orderId: data.orderId });

  // Update status di DB
  await OrderModel.updateStatus(data.orderId, 'failed');

  // Kembalikan stok
  for (const item of data.items || []) {
    await restoreStock(item.productId, item.quantity);
  }

  await sendNotification({
    channel: 'email',
    to: data.customerEmail,
    subject: 'Pembayaran Gagal',
    body: `<h1>Pembayaran Gagal</h1><p>Pembayaran untuk pesanan #${data.orderId} gagal. Silakan coba lagi.</p>`,
  });
}

module.exports = { paymentFailedHandler };
