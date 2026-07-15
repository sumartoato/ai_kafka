const nodemailer = require('nodemailer');
const env = require('../config/env');
const logger = require('../utils/logger');

const transporter = nodemailer.createTransport({
  host: env.SMTP_HOST,
  port: env.SMTP_PORT,
  auth: { user: env.SMTP_USER, pass: env.SMTP_PASS },
});

async function send(to, subject, body) {
  try {
    await transporter.sendMail({
      from: '"AI Kafka" <noreply@aikafka.app>',
      to,
      subject,
      html: body,
    });
    logger.info('Email sent', { to, subject });
  } catch (err) {
    logger.error('Email send failed', err);
  }
}

module.exports = { send };
