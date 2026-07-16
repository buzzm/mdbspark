#!/usr/bin/env python3
"""
Generate synthetic e-commerce order data in EJSON format for mongoimport.

Usage:
    gen_orders.py --month 2024-01 [--month 2024-02 ...] [--count N] [--out FILE] [--seed N]
    gen_orders.py --emitSchema ecomm.bson.jsch
    gen_orders.py --month 2024-01 --count 500 --emitSchema ecomm.bson.jsch --out orders-202401.ejson

mongoimport:
    mongoimport -d d3 -c ecomm --file orders-202401.ejson
"""

import argparse
import calendar
import json
import random
import sys
from datetime import datetime, timezone
from decimal import Decimal


PRODUCTS = {
    "electronics": [
        {"product_id": "ELEC-001", "unit_price": "29.99",   "details": {"brand": "Anker",   "model": "USB-C Hub 7-in-1",    "warranty_years": 1, "voltage": 5}},
        {"product_id": "ELEC-002", "unit_price": "49.99",   "details": {"brand": "TP-Link",  "model": "Smart Plug EP25",     "warranty_years": 1, "voltage": 110}},
        {"product_id": "ELEC-003", "unit_price": "99.99",   "details": {"brand": "Logitech", "model": "MX Master 3S",        "warranty_years": 1, "voltage": 5}},
        {"product_id": "ELEC-004", "unit_price": "149.99",  "details": {"brand": "Bose",     "model": "SoundLink Flex",      "warranty_years": 1, "voltage": 5}},
        {"product_id": "ELEC-005", "unit_price": "249.99",  "details": {"brand": "Apple",    "model": "AirPods Pro 2",       "warranty_years": 1, "voltage": 5}},
        {"product_id": "ELEC-006", "unit_price": "349.99",  "details": {"brand": "Sony",     "model": "WH-1000XM5",         "warranty_years": 1, "voltage": 5}},
        {"product_id": "ELEC-007", "unit_price": "399.99",  "details": {"brand": "LG",       "model": "27UP850N Monitor",   "warranty_years": 3, "voltage": 110}},
        {"product_id": "ELEC-008", "unit_price": "799.99",  "details": {"brand": "Samsung",  "model": "Galaxy Tab S9",      "warranty_years": 1, "voltage": 5}},
        {"product_id": "ELEC-009", "unit_price": "1299.99", "details": {"brand": "Samsung",  "model": "QN65Q80C TV",        "warranty_years": 2, "voltage": 110}},
        {"product_id": "ELEC-010", "unit_price": "2149.99", "details": {"brand": "Lenovo",   "model": "ThinkPad X1 Carbon", "warranty_years": 3, "voltage": 110}},
    ],
    "clothing": [
        # size is randomized per order; all other details are stable per SKU
        {"product_id": "CLTH-001", "unit_price": "19.99",  "details": {"color": "white",  "material": "cotton"}},
        {"product_id": "CLTH-002", "unit_price": "34.99",  "details": {"color": "black",  "material": "cotton"}},
        {"product_id": "CLTH-003", "unit_price": "59.99",  "details": {"color": "white",  "material": "cotton"}},
        {"product_id": "CLTH-004", "unit_price": "79.99",  "details": {"color": "navy",   "material": "cotton"}},
        {"product_id": "CLTH-005", "unit_price": "69.99",  "details": {"color": "olive",  "material": "polyester"}},
        {"product_id": "CLTH-006", "unit_price": "89.99",  "details": {"color": "beige",  "material": "linen"}},
        {"product_id": "CLTH-007", "unit_price": "119.99", "details": {"color": "grey",   "material": "wool"}},
        {"product_id": "CLTH-008", "unit_price": "129.99", "details": {"color": "black",  "material": "polyester"}},
        {"product_id": "CLTH-009", "unit_price": "159.99", "details": {"color": "ivory",  "material": "silk"}},
        {"product_id": "CLTH-010", "unit_price": "249.99", "details": {"color": "cream",  "material": "cashmere"}},
    ],
    "food": [
        {"product_id": "FOOD-001", "unit_price": "5.99",   "details": {"weight_g": 150,  "is_perishable": False, "dietary_flags": ["vegan", "organic"]}},
        {"product_id": "FOOD-002", "unit_price": "8.99",   "details": {"weight_g": 150,  "is_perishable": False, "dietary_flags": ["vegan", "gluten-free", "organic"]}},
        {"product_id": "FOOD-003", "unit_price": "11.99",  "details": {"weight_g": 400,  "is_perishable": False, "dietary_flags": ["gluten-free", "organic"]}},
        {"product_id": "FOOD-004", "unit_price": "14.99",  "details": {"weight_g": 450,  "is_perishable": False, "dietary_flags": ["gluten-free"]}},
        {"product_id": "FOOD-005", "unit_price": "18.99",  "details": {"weight_g": 500,  "is_perishable": False, "dietary_flags": ["vegan", "organic"]}},
        {"product_id": "FOOD-006", "unit_price": "22.99",  "details": {"weight_g": 340,  "is_perishable": False, "dietary_flags": ["vegan", "organic"]}},
        {"product_id": "FOOD-007", "unit_price": "24.99",  "details": {"weight_g": 250,  "is_perishable": True,  "dietary_flags": ["vegan", "gluten-free"]}},
        {"product_id": "FOOD-008", "unit_price": "29.99",  "details": {"weight_g": 100,  "is_perishable": False, "dietary_flags": ["vegan", "organic"]}},
        {"product_id": "FOOD-009", "unit_price": "34.99",  "details": {"weight_g": 200,  "is_perishable": False, "dietary_flags": ["gluten-free", "halal"]}},
        {"product_id": "FOOD-010", "unit_price": "54.99",  "details": {"weight_g": 1000, "is_perishable": True,  "dietary_flags": ["gluten-free"]}},
    ],
    "books": [
        {"product_id": "BOOK-001", "unit_price": "19.99",  "details": {"author": "Lutz, Mark",          "isbn": "978-1449355739", "pages": 1540}},
        {"product_id": "BOOK-002", "unit_price": "34.99",  "details": {"author": "Martin, Robert",      "isbn": "978-0132350884", "pages": 431}},
        {"product_id": "BOOK-003", "unit_price": "44.99",  "details": {"author": "Thomas, David",       "isbn": "978-0135957059", "pages": 352}},
        {"product_id": "BOOK-004", "unit_price": "49.99",  "details": {"author": "Kimball, Ralph",      "isbn": "978-1118530801", "pages": 600}},
        {"product_id": "BOOK-005", "unit_price": "54.99",  "details": {"author": "Chodorow, Kristina",  "isbn": "978-1491954454", "pages": 514}},
        {"product_id": "BOOK-006", "unit_price": "59.99",  "details": {"author": "Kleppmann, Martin",   "isbn": "978-1449373320", "pages": 616}},
        {"product_id": "BOOK-007", "unit_price": "64.99",  "details": {"author": "Damji, Jules",        "isbn": "978-1492050049", "pages": 396}},
        {"product_id": "BOOK-008", "unit_price": "69.99",  "details": {"author": "Ramalho, Luciano",    "isbn": "978-1492056355", "pages": 1012}},
        {"product_id": "BOOK-009", "unit_price": "74.99",  "details": {"author": "Petrov, Alex",        "isbn": "978-1492040347", "pages": 373}},
        {"product_id": "BOOK-010", "unit_price": "89.99",  "details": {"author": "Skiena, Steven",      "isbn": "978-3030542559", "pages": 793}},
    ],
}

MAX_QUANTITY = 3        # per line item
MAX_LINE_ITEMS = 4      # per order


def _int_digits(d: Decimal) -> int:
    """Digits left of the decimal point, floored at 1 (0.05 still needs a '0')."""
    t = d.as_tuple()
    return max(len(t.digits) + t.exponent, 1)


# Decimal128 precision/scale for the two money fields, derived from PRODUCTS so
# they cannot drift when the catalogue changes. Every price is quantized to
# cents, so scale is 2 everywhere; unit_price is bounded by the priciest product
# (discounts only ever reduce it) and total_amount by a full basket of them.
_PRICE_SCALE = 2
_MAX_UNIT_PRICE = max(Decimal(p["unit_price"]) for ps in PRODUCTS.values() for p in ps)
_MAX_TOTAL = _MAX_UNIT_PRICE * MAX_QUANTITY * MAX_LINE_ITEMS

UNIT_PRICE_PRECISION = _int_digits(_MAX_UNIT_PRICE) + _PRICE_SCALE
TOTAL_AMOUNT_PRECISION = _int_digits(_MAX_TOTAL) + _PRICE_SCALE

# JSON Schema (draft 2020-12) describing what this generator produces.
# _id is added by mongoimport as ObjectId and is included here for completeness.
SCHEMA = {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "title": "ecomm",
    "type": "object",
    "required": ["order_date", "customer_id", "status", "shipping_address", "line_items", "total_amount"],
    "properties": {
        "_id":          {"type": "string", "format": "objectid"},
        "order_date":   {"type": "string", "format": "date-time"},
        "customer_id":  {"type": "string"},
        "status":       {"type": "string"},
        "shipping_address": {
            "type": "object",
            "required": ["city", "state", "country"],
            "properties": {
                "city":    {"type": "string"},
                "state":   {"type": "string"},
                "country": {"type": "string"},
            },
        },
        "line_items": {
            "type": "array",
            "items": {
                "type": "object",
                "required": ["product_id", "category", "quantity", "unit_price", "details"],
                "properties": {
                    "product_id": {"type": "string"},
                    "category":   {"type": "string"},
                    "quantity":   {"type": "integer"},
                    "unit_price": {"type": "string", "format": "decimal128",
                                   "x-precision": UNIT_PRICE_PRECISION,
                                   "x-scale": _PRICE_SCALE},
                    "details": {
                        "type": "object",
                        "properties": {
                            # electronics
                            "brand":         {"type": "string"},
                            "model":         {"type": "string"},
                            "warranty_years":{"type": "integer"},
                            "voltage":       {"type": "integer"},
                            # clothing
                            "color":         {"type": "string"},
                            "material":      {"type": "string"},
                            "size":          {"type": "string"},
                            # food
                            "weight_g":      {"type": "integer"},
                            "is_perishable": {"type": "boolean"},
                            "dietary_flags": {"type": "array", "items": {"type": "string"}},
                            # books
                            "author":        {"type": "string"},
                            "isbn":          {"type": "string"},
                            "pages":         {"type": "integer"},
                        },
                    },
                },
            },
        },
        "total_amount": {"type": "string", "format": "decimal128",
                         "x-precision": TOTAL_AMOUNT_PRECISION,
                         "x-scale": _PRICE_SCALE},
    },
}


CLOTHING_SIZES = ["XS", "S", "M", "L", "XL", "XXL"]

CITIES = [
    ("New York", "NY"), ("Los Angeles", "CA"), ("Chicago", "IL"),
    ("Houston", "TX"), ("Phoenix", "AZ"), ("Philadelphia", "PA"),
    ("San Antonio", "TX"), ("San Diego", "CA"), ("Dallas", "TX"),
    ("San Jose", "CA"), ("Austin", "TX"), ("Jacksonville", "FL"),
    ("Denver", "CO"), ("Seattle", "WA"), ("Boston", "MA"),
]

STATUSES = ["placed", "shipped", "delivered", "cancelled"]
STATUS_WEIGHTS = [0.15, 0.20, 0.60, 0.05]

CATEGORIES = list(PRODUCTS.keys())
NUM_CUSTOMERS = 150


def ejson_date(dt: datetime) -> dict:
    return {"$date": dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"}


def ejson_decimal(value: Decimal) -> dict:
    return {"$numberDecimal": str(value)}


def random_datetime_in_month(year: int, month: int, rng: random.Random) -> datetime:
    _, last_day = calendar.monthrange(year, month)
    return datetime(
        year, month,
        rng.randint(1, last_day),
        rng.randint(0, 23),
        rng.randint(0, 59),
        rng.randint(0, 59),
        tzinfo=timezone.utc,
    )


def gen_line_item(rng: random.Random) -> tuple[dict, Decimal]:
    category = rng.choice(CATEGORIES)
    product = rng.choice(PRODUCTS[category])
    quantity = rng.randint(1, MAX_QUANTITY)

    base_price = Decimal(product["unit_price"])
    if rng.random() < 0.20:
        factor = Decimal(str(round(1 - rng.uniform(0.05, 0.25), 2)))
        unit_price = (base_price * factor).quantize(Decimal("0.01"))
    else:
        unit_price = base_price

    details = dict(product["details"])
    if category == "clothing":
        details["size"] = rng.choice(CLOTHING_SIZES)

    item = {
        "product_id": product["product_id"],
        "category": category,
        "quantity": quantity,
        "unit_price": ejson_decimal(unit_price),
        "details": details,
    }
    return item, unit_price * quantity


def gen_order(year: int, month: int, rng: random.Random) -> dict:
    city, state = rng.choice(CITIES)
    line_items = []
    total = Decimal("0")
    for _ in range(rng.randint(1, MAX_LINE_ITEMS)):
        item, line_total = gen_line_item(rng)
        line_items.append(item)
        total += line_total

    return {
        "order_date": ejson_date(random_datetime_in_month(year, month, rng)),
        "customer_id": f"CUST-{rng.randint(1, NUM_CUSTOMERS):04d}",
        "status": rng.choices(STATUSES, weights=STATUS_WEIGHTS)[0],
        "shipping_address": {"city": city, "state": state, "country": "US"},
        "line_items": line_items,
        "total_amount": ejson_decimal(total),
    }


def parse_month(s: str) -> tuple[int, int]:
    try:
        dt = datetime.strptime(s, "%Y-%m")
        return dt.year, dt.month
    except ValueError:
        raise argparse.ArgumentTypeError(f"expected YYYY-MM, got {s!r}")


def main():
    parser = argparse.ArgumentParser(
        description="Generate synthetic e-commerce orders in EJSON format."
    )
    parser.add_argument("--month", metavar="YYYY-MM", type=parse_month,
                        action="append", dest="months",
                        help="Month to generate (repeatable)")
    parser.add_argument("--count", type=int, default=200,
                        help="Orders per month (default: 200)")
    parser.add_argument("--out", metavar="FILE", default=None,
                        help="Output file for orders (default: stdout)")
    parser.add_argument("--seed", type=int, default=None,
                        help="Random seed for reproducibility")
    parser.add_argument("--emitSchema", metavar="FILE", default=None,
                        help="Write JSON Schema (draft 2020-12) to FILE ('-' for stdout)")
    args = parser.parse_args()

    if not args.months and not args.emitSchema:
        parser.error("at least one of --month or --emitSchema is required")

    if args.emitSchema:
        dest = sys.stdout if args.emitSchema == "-" else open(args.emitSchema, "w")
        try:
            json.dump(SCHEMA, dest, indent=2)
            dest.write("\n")
        finally:
            if args.emitSchema != "-":
                dest.close()

    if args.months:
        rng = random.Random(args.seed)
        out = open(args.out, "w") if args.out else sys.stdout
        try:
            for year, month in sorted(args.months):
                for _ in range(args.count):
                    out.write(json.dumps(gen_order(year, month, rng), separators=(",", ":")) + "\n")
        finally:
            if args.out:
                out.close()


if __name__ == "__main__":
    main()
