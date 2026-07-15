const db = require('./index');
const { generateId } = require('../utils/helper');
const logger = require('../utils/logger');

const TABLE = 'orders';

const OrderModel = {
  async create(data) {
    const id = data.id || generateId('ord');
    const customer = data.customer || '';
    const email = data.email || '';
    const items = JSON.stringify(data.items || []);
    const total = data.total || 0;

    await db.query(
      `INSERT INTO ${TABLE} (id, customer, email, items, total, status) VALUES (?, ?, ?, ?, ?, 'pending')`,
      [id, customer, email, items, total]
    );

    logger.info('Order saved to DB', { id });
    return { id, customer, email, items: data.items || [], total, status: 'pending' };
  },

  async findById(id) {
    const rows = await db.query(`SELECT * FROM ${TABLE} WHERE id = ?`, [id]);
    if (rows.length === 0) return null;
    const row = rows[0];
    row.items = typeof row.items === 'string' ? JSON.parse(row.items) : row.items;
    row.total = parseFloat(row.total);
    return row;
  },

  async findAll({ page = 1, limit = 20, status } = {}) {
    let sql = `SELECT * FROM ${TABLE}`;
    const params = [];
    if (status) {
      sql += ' WHERE status = ?';
      params.push(status);
    }
    sql += ' ORDER BY created_at DESC LIMIT ? OFFSET ?';
    params.push(limit, (page - 1) * limit);

    const rows = await db.query(sql, params);
    return rows.map((r) => ({
      ...r,
      items: typeof r.items === 'string' ? JSON.parse(r.items) : r.items,
      total: parseFloat(r.total),
    }));
  },

  async updateStatus(id, status) {
    await db.query(`UPDATE ${TABLE} SET status = ? WHERE id = ?`, [status, id]);
    logger.info('Order status updated', { id, status });
    return this.findById(id);
  },

  async delete(id) {
    await db.query(`DELETE FROM ${TABLE} WHERE id = ?`, [id]);
    logger.info('Order deleted', { id });
  },

  async count(status) {
    if (status) {
      const [row] = await db.query(`SELECT COUNT(*) as count FROM ${TABLE} WHERE status = ?`, [status]);
      return row.count;
    }
    const [row] = await db.query(`SELECT COUNT(*) as count FROM ${TABLE}`);
    return row.count;
  },
};

module.exports = OrderModel;
