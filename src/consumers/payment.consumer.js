const kafka = require('../config/kafka.config');
const topics = require('../topics/topics');
const { paymentSuccessHandler } = require('../handlers/paymentSuccess.handler');
const { paymentFailedHandler } = require('../handlers/paymentFailed.handler');
const logger = require('../utils/logger');

const consumer = kafka.consumer({ groupId: process.env.KAFKA_GROUP_ID || 'payment-group' });

async function run() {
  await consumer.connect();
  await consumer.subscribe({ topic: topics.PAYMENT_PROCESSED, fromBeginning: true });

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const data = JSON.parse(message.value.toString());
      logger.info(`Payment consumer received`, { topic, partition, data });

      if (data.status === 'success') {
        await paymentSuccessHandler(data);
      } else {
        await paymentFailedHandler(data);
      }
    },
  });
}

module.exports = { run };
