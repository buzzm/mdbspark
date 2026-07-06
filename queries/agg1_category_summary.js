// Pipeline 1: item count and average unit price by category for a date range.
//
// Usage:
//   mongosh "mongodb://localhost:37017/?replicaSet=rs0" queries/agg1_category_summary.js

db = db.getSiblingDB("d3");

db.ecomm.aggregate([
    { $match: {
        order_date: { $gte: ISODate("2024-01-01"), $lt: ISODate("2024-07-01") }
    }},
    { $unwind: "$line_items" },
    { $group: {
        _id:            "$line_items.category",
        item_count:     { $sum: "$line_items.quantity" },
        avg_unit_price: { $avg: "$line_items.unit_price" }
    }},
    { $sort: { item_count: -1 } }
]).forEach(r => printjson(r));
