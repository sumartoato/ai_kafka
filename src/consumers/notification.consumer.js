const kafka = require('../config/kafka.config');
const topics = require('../topics/topics');
const { emailService } = require('../services/email.service');
const logger = require('../utils/logger');

const consumer = kafka.consumer({ groupId: process.env.KAFKA_GROUP_ID || 'notification-group' });

async function run() {
  await consumer.connect();
  await consumer.subscribe({ topic: topics.NOTIFICATION_SEND, fromBeginning: true });

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const data = JSON.parse(message.value.toString());
      logger.info(`Notification consumer received`, { topic, partition, data });

      if (data.channel === 'email') {
        await emailService.send(data.to, data.subject, data.body);
      }
    },
  });
}

module.exports = { run };
