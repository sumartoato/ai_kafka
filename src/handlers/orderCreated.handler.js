const { sendNotification } = require('../producers/notification.producer');
const { restoreStock } = require('../services/stock.service');
const OrderModel = require('../db/order.model');
const logger = require('../utils/logger');

async function orderCreatedHandler(data) {
  logger.info('Handling order.created', { orderId: data.id });

  // Kurangi stok
  for (const item of data.items || []) {
    await restoreStock(item.productId, item.quantity);
  }

  // Trigger payment process — update status jadi 'paid' (simulasi sukses)
  await OrderModel.updateStatus(data.id, 'paid');

  await sendNotification({
    channel: 'email',
    to: data.email || data.customerEmail,
    subject: 'Pesanan Dibuat',
    body: `<h1>Pesanan #${data.id}</h1><p>Pesanan Anda telah diterima dan sedang diproses.</p>`,
  });
}

module.exports = { orderCreatedHandler };
