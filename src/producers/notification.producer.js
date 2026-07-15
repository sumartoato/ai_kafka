const kafka = require('../config/kafka.config');
const topics = require('../topics/topics');
const logger = require('../utils/logger');

const producer = kafka.producer();

async function sendNotification(notificationData) {
  try {
    await producer.connect();
    await producer.send({
      topic: topics.NOTIFICATION_SEND,
      messages: [{ value: JSON.stringify(notificationData) }],
    });
    logger.info('Notification event sent', { type: notificationData.type });
  } catch (err) {
    logger.error('Failed to send notification', err);
  } finally {
    await producer.disconnect();
  }
}

module.exports = { sendNotification };
