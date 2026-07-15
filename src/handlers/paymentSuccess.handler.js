const { sendNotification } = require('../producers/notification.producer');
const OrderModel = require('../db/order.model');
const logger = require('../utils/logger');

async function paymentSuccessHandler(data) {
  logger.info('Payment success', { orderId: data.orderId });

  await OrderModel.updateStatus(data.orderId, 'paid');

  await sendNotification({
    channel: 'email',
    to: data.customerEmail,
    subject: 'Pembayaran Berhasil',
    body: `<h1>Terima kasih!</h1><p>Pembayaran untuk pesanan #${data.orderId} telah berhasil.</p>`,
  });
}

module.exports = { paymentSuccessHandler };
