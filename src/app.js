const express = require('express');
const env = require('./config/env');
const orderService = require('./services/order.service');
const logger = require('./utils/logger');

const app = express();
app.use(express.json());

// --- Health ---
app.get('/health', (_req, res) => {
  res.json({ status: 'ok', timestamp: new Date().toISOString() });
});

// --- Orders CRUD ---

// Create order
app.post('/api/orders', async (req, res) => {
  try {
    const order = await orderService.createOrder(req.body);
    res.status(201).json({ success: true, data: order });
  } catch (err) {
    logger.error('Create order error', err);
    res.status(500).json({ success: false, message: err.message });
  }
});

// List orders (with pagination & filter)
app.get('/api/orders', async (req, res) => {
  try {
    const page = parseInt(req.query.page, 10) || 1;
    const limit = Math.min(parseInt(req.query.limit, 10) || 20, 100);
    const status = req.query.status || undefined;
    const result = await orderService.listOrders({ page, limit, status });
    res.json({ success: true, ...result });
  } catch (err) {
    logger.error('List orders error', err);
    res.status(500).json({ success: false, message: err.message });
  }
});

// Get single order
app.get('/api/orders/:id', async (req, res) => {
  try {
    const order = await orderService.getOrder(req.params.id);
    res.json({ success: true, data: order });
  } catch (err) {
    const status = err.statusCode || 500;
    res.status(status).json({ success: false, message: err.message });
  }
});

// Cancel order
app.patch('/api/orders/:id/cancel', async (req, res) => {
  try {
    const order = await orderService.cancelOrder(req.params.id);
    res.json({ success: true, data: order });
  } catch (err) {
    const status = err.statusCode || 500;
    res.status(status).json({ success: false, message: err.message });
  }
});

// Delete order
app.delete('/api/orders/:id', async (req, res) => {
  try {
    const result = await orderService.deleteOrder(req.params.id);
    res.json({ success: true, ...result });
  } catch (err) {
    const status = err.statusCode || 500;
    res.status(status).json({ success: false, message: err.message });
  }
});

module.exports = app;
