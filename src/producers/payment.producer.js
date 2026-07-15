const kafka = require('../config/kafka.config');
const topics = require('../topics/topics');
const logger = require('../utils/logger');

const producer = kafka.producer();

async function sendPaymentProcessed(paymentData) {
  try {
    await producer.connect();
    await producer.send({
      topic: topics.PAYMENT_PROCESSED,
      messages: [{ value: JSON.stringify(paymentData) }],
    });
    logger.info('Payment processed event sent', { paymentId: paymentData.id });
  } catch (err) {
    logger.error('Failed to send payment.processed', err);
  } finally {
    await producer.disconnect();
  }
}

module.exports = { sendPaymentProcessed };
