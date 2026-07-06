// Pipeline 2: orders where total_amount > 1000 with no electronics line items,
// for a date range. Finds high-spend orders driven by volume rather than
// individual high-price items. Returns first 100.
//
// Usage:
//   mongosh "mongodb://localhost:37017/?replicaSet=rs0" queries/agg2_highspend_no_electronics.js

db = db.getSiblingDB("d3");

db.ecomm.aggregate([
    { $match: {
        order_date: { $gte: ISODate("2024-01-01"), $lt: ISODate("2024-07-01") }
    }},
    { $match: {
        total_amount:          { $gt: NumberDecimal("1000") },
        "line_items.category": { $ne: "electronics" }
    }},
    { $limit: 100 }
]).forEach(r => printjson(r));
