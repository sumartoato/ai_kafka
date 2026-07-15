const kafka = require('../config/kafka.config');
const topics = require('../topics/topics');
const logger = require('../utils/logger');

const producer = kafka.producer();

async function sendOrderCreated(orderData) {
  try {
    await producer.connect();
    await producer.send({
      topic: topics.ORDER_CREATED,
      messages: [{ value: JSON.stringify(orderData) }],
    });
    logger.info('Order created event sent', { orderId: orderData.id });
  } catch (err) {
    logger.error('Failed to send order.created', err);
  } finally {
    await producer.disconnect();
  }
}

module.exports = { sendOrderCreated };
