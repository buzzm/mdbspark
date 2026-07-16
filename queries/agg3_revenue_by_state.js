// Pipeline 3: revenue and order count by shipping state for a date range.
//
// total_amount is a Decimal128 stored at cent scale, and $sum over Decimal128
// is exact: the sum of scale-2 values keeps exponent -2 (IEEE 754-2008), so the
// result is exact cents with no rounding. The Spark counterpart in pipeline.py
// prints the identical figures -- that equality is the point of this pipeline.
//
// Note there is no $unwind here. total_amount is order-level; summing it after
// unwinding line_items would multiply each order's total by its line-item count.
//
// Usage:
//   mongosh "mongodb://localhost:37017/?replicaSet=rs0" queries/agg3_revenue_by_state.js

db = db.getSiblingDB("d3");

db.ecomm.aggregate([
    { $match: {
        order_date: { $gte: ISODate("2024-01-01"), $lt: ISODate("2024-07-01") }
    }},
    { $group: {
        _id:         "$shipping_address.state",
        revenue:     { $sum: "$total_amount" },
        order_count: { $sum: 1 }
    }},
    { $sort: { revenue: -1 } }
]).forEach(r => printjson(r));
