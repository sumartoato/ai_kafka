const kafka = require('../config/kafka.config');
const topics = require('../topics/topics');
const { orderCreatedHandler } = require('../handlers/orderCreated.handler');
const logger = require('../utils/logger');

const consumer = kafka.consumer({ groupId: process.env.KAFKA_GROUP_ID || 'order-group' });

async function run() {
  await consumer.connect();
  await consumer.subscribe({ topic: topics.ORDER_CREATED, fromBeginning: true });

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const data = JSON.parse(message.value.toString());
      logger.info(`Order consumer received`, { topic, partition, data });
      await orderCreatedHandler(data);
    },
  });
}

module.exports = { run };
