const logger = require('../utils/logger');

async function reduceStock(productId, quantity) {
  // TODO: kurangi stok di database
  logger.info('Stock reduced', { productId, quantity });
}

async function restoreStock(productId, quantity) {
  // TODO: kembalikan stok ke database (refund scenario)
  logger.info('Stock restored', { productId, quantity });
}

module.exports = { reduceStock, restoreStock };
