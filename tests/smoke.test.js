const request = require('supertest');
const topics = require('../src/topics/topics');

// Mock KafkaJS — no broker needed in tests
jest.mock('kafkajs', () => {
  const mockProducer = {
    connect: jest.fn().mockResolvedValue(),
    send: jest.fn().mockResolvedValue(),
    disconnect: jest.fn().mockResolvedValue(),
  };
  return {
    Kafka: jest.fn().mockImplementation(() => ({
      producer: jest.fn().mockReturnValue(mockProducer),
      consumer: jest.fn().mockReturnValue({
        connect: jest.fn().mockResolvedValue(),
        subscribe: jest.fn().mockResolvedValue(),
        run: jest.fn().mockResolvedValue(),
        disconnect: jest.fn().mockResolvedValue(),
      }),
    })),
  };
});

// Mock mysql2 with smarter execute that handles COUNT vs SELECT
const mockExecute = jest.fn().mockImplementation((sql) => {
  if (sql.trim().toUpperCase().startsWith('SELECT COUNT')) {
    return [[{ count: 0 }]];
  }
  return [[]]; // empty rows for SELECT
});

jest.mock('mysql2/promise', () => {
  const mockPool = {
    execute: mockExecute,
    getConnection: jest.fn().mockResolvedValue({ release: jest.fn() }),
  };
  return {
    createPool: jest.fn().mockReturnValue(mockPool),
  };
});

const app = require('../src/app');

describe('Smoke Tests', () => {
  describe('App', () => {
    beforeAll(() => {
      process.env.KAFKAJS_NO_PARTITIONER_WARNING = '1';
    });

    it('should respond 200 on GET /health', async () => {
      const res = await request(app).get('/health');
      expect(res.status).toBe(200);
      expect(res.body.status).toBe('ok');
    });

    it('should respond 201 on POST /api/orders', async () => {
      const res = await request(app)
        .post('/api/orders')
        .send({ id: 'test-1', customer: 'John', items: [{ productId: 'p1', quantity: 2 }], total: 50000 });
      expect(res.status).toBe(201);
      expect(res.body.success).toBe(true);
    });

    it('should respond 200 on GET /api/orders', async () => {
      const res = await request(app).get('/api/orders');
      expect(res.status).toBe(200);
      expect(res.body.success).toBe(true);
      expect(Array.isArray(res.body.orders)).toBe(true);
    });

    it('should respond 200 on GET /api/orders with status filter', async () => {
      const res = await request(app).get('/api/orders?status=pending');
      expect(res.status).toBe(200);
      expect(res.body.success).toBe(true);
    });

    it('should respond 404 on GET /api/orders/nonexistent', async () => {
      const res = await request(app).get('/api/orders/nonexistent');
      expect(res.status).toBe(404);
    });
  });

  describe('Topics', () => {
    it('should export expected Kafka topics', () => {
      expect(topics).toMatchObject({
        ORDER_CREATED: expect.any(String),
        PAYMENT_PROCESSED: expect.any(String),
        NOTIFICATION_SEND: expect.any(String),
      });
    });
  });

  describe('Config (env)', () => {
    it('should have NODE_ENV default', () => {
      const env = require('../src/config/env');
      expect(env.NODE_ENV).toBeDefined();
      expect(typeof env.PORT).toBe('number');
    });
  });
});
