const app = require('./app');
const env = require('./config/env');
const orderConsumer = require('./consumers/order.consumer');
const paymentConsumer = require('./consumers/payment.consumer');
const notificationConsumer = require('./consumers/notification.consumer');
const logger = require('./utils/logger');

async function startConsumers() {
  try {
    await Promise.all([
      orderConsumer.run(),
      paymentConsumer.run(),
      notificationConsumer.run(),
    ]);
  } catch (err) {
    logger.warn('Consumer startup failed (Kafka may not be ready yet)', err);
  }
}

async function start() {
  // Start HTTP server immediately (doesn't depend on Kafka)
  app.listen(env.PORT, () => {
    logger.info(`AI Kafka API running on port ${env.PORT}`);
  });

  // Start consumers in background (Kafka might still be starting)
  startConsumers();
}

start().catch((err) => {
  logger.error('Failed to start application', err);
  process.exit(1);
});
