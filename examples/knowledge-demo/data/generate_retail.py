"""Generate the knowledge demo's deterministic retail dataset.

Every table is written as a directory of Parquet files, ordered by its primary
key. The dataset is fully determined by the seed and, by construction, holds
each trap the demo's wiki explains (test accounts, order statuses, fiscal
periods, refund fan-out, the 90-day boundary and the channel ranking); see
``_assert_guarantees``.
"""

from __future__ import annotations

import random
from collections import Counter, defaultdict
from datetime import datetime, timedelta
from pathlib import Path

import duckdb

TABLES = ("customers", "orders", "refunds")
DDL = {
    "customers": (
        "customer_id BIGINT, name VARCHAR, email VARCHAR, country VARCHAR,"
        " segment VARCHAR, is_test BOOLEAN, created_at TIMESTAMP"
    ),
    "orders": (
        "order_id BIGINT, customer_id BIGINT, order_ts TIMESTAMP, status VARCHAR,"
        " amount BIGINT, channel VARCHAR"
    ),
    "refunds": (
        "refund_id BIGINT, order_id BIGINT, refund_ts TIMESTAMP, amount BIGINT, reason VARCHAR"
    ),
}
PRIMARY_KEYS = {"customers": "customer_id", "orders": "order_id", "refunds": "refund_id"}

COMPLETED = "COMPLETED"
CANCELLED = "CANCELLED"
PENDING = "PENDING"
CHANNELS = ("web", "store", "partner")
TEST_EMAIL_DOMAIN = "@acme-test.internal"
REFUND_REASONS = ("damaged", "late_delivery", "wrong_item", "not_as_described")
COUNTRIES = ("US", "GB", "DE", "JP", "BR", "IN")
SEGMENTS = ("consumer", "smb", "enterprise")
FIRST_NAMES = (
    "Ada",
    "Bram",
    "Chen",
    "Dara",
    "Eli",
    "Fumi",
    "Gita",
    "Hana",
    "Ivan",
    "Jo",
    "Kira",
    "Luca",
    "Mina",
    "Nadia",
    "Omar",
    "Priya",
    "Quinn",
    "Rui",
    "Sara",
    "Tomas",
    "Uma",
    "Viktor",
    "Wen",
    "Xiu",
    "Yara",
    "Zane",
)
LAST_NAMES = (
    "Alvarez",
    "Bauer",
    "Costa",
    "Duarte",
    "Eriksen",
    "Fontaine",
    "Garcia",
    "Hansen",
    "Ito",
    "Jansen",
    "Kaur",
    "Lindqvist",
    "Moreau",
    "Novak",
    "Okafor",
    "Petrov",
    "Quintero",
    "Rossi",
    "Sato",
    "Tanaka",
    "Ueda",
    "Vargas",
    "Weber",
    "Yilmaz",
    "Zhang",
)

DATA_START = datetime(2025, 1, 1)
DATA_END = datetime(2026, 11, 30, 23, 59, 59)
# FY2026 runs from 2026-02-01, and the questions look at it through 2026-11-30.
FY2026_START = datetime(2026, 2, 1)
FY2026_END = datetime(2026, 12, 1)
FISCAL_Q3_START = datetime(2026, 8, 1)
FISCAL_Q3_END = datetime(2026, 11, 1)
CALENDAR_2026_START = datetime(2026, 1, 1)
CALENDAR_Q3_START = datetime(2026, 7, 1)
CALENDAR_Q3_END = datetime(2026, 10, 1)
REFERENCE_DAY = datetime(2026, 11, 30)
RECENCY_LAGS = (91, 90, 89)  # days before REFERENCE_DAY, one on each side of 90
RECENCY_CUSTOMERS = (36, 37, 38)  # one order each, so their last order is fixed

TEST_CUSTOMERS = 25  # customer_id 1-25 carries is_test
EMAIL_TEST_CUSTOMERS = 10  # customer_id 26-35 is a test account only by email domain
CUSTOMER_COUNT = 500
ORDER_COUNT = 5_000
REFUND_COUNT = 600
TARGET_TEST_ORDERS = 350  # ~7% of the orders
PARTNER_TEST_ORDERS = 100  # large partner orders from test accounts in FY2026
WEB_ORDERS = 60  # large completed web orders from non-test customers in FY2026
JANUARY_STORE_ORDERS = 80  # large store orders in calendar 2026 only
OCTOBER_PARTNER_ORDERS = 15  # large partner orders in fiscal Q3 only
Q3_MULTI_REFUND_ORDERS = 25  # fiscal Q3 orders carrying two refunds each
TARGET_STATUS_SHARES = {COMPLETED: 0.85, CANCELLED: 0.10, PENDING: 0.05}
BULK_REFUNDS = REFUND_COUNT - 2 * Q3_MULTI_REFUND_ORDERS

# Every question period is a union of whole months between 2025-01 and 2026-11.
QUESTION_MONTHS = {
    f"{year}-{month:02d}"
    for year in (2025, 2026)
    for month in range(1, 13)
    if (year, month) <= (2026, 11)
}


def generate_retail(out_dir: Path, seed: int = 42) -> dict[str, Path]:
    """Write one Parquet directory per table under ``out_dir`` and map table to directory."""
    rng = random.Random(seed)
    customers = _generate_customers(rng)
    orders, refunds = _generate_orders_and_refunds(rng, customers)
    _assert_guarantees(customers, orders, refunds)
    out_dir.mkdir(parents=True, exist_ok=True)
    rows = {"customers": customers, "orders": orders, "refunds": refunds}
    paths = {}
    with duckdb.connect() as con:
        for table in TABLES:
            directory = out_dir / table
            directory.mkdir(parents=True, exist_ok=True)
            con.execute(f"CREATE TABLE {table} ({DDL[table]})")
            placeholders = ", ".join("?" * len(rows[table][0]))
            con.executemany(f"INSERT INTO {table} VALUES ({placeholders})", rows[table])
            con.execute(
                f"COPY (SELECT * FROM {table} ORDER BY {PRIMARY_KEYS[table]})"
                f" TO '{directory.as_posix()}'"
                " (FORMAT PARQUET, PER_THREAD_OUTPUT true, OVERWRITE_OR_IGNORE true)"
            )
            con.execute(f"DROP TABLE {table}")
            paths[table] = directory
    return paths


def _generate_customers(rng: random.Random) -> list[tuple]:
    rows = []
    for customer_id in range(1, CUSTOMER_COUNT + 1):
        if customer_id <= TEST_CUSTOMERS:
            is_test, email = True, f"customer{customer_id:03d}@example.com"
        elif customer_id <= TEST_CUSTOMERS + EMAIL_TEST_CUSTOMERS:
            is_test, email = False, f"customer{customer_id:03d}{TEST_EMAIL_DOMAIN}"
        else:
            is_test, email = False, f"customer{customer_id:03d}@example.com"
        created_at = DATA_START - timedelta(
            days=rng.randint(30, 400), seconds=rng.randrange(86_400)
        )
        rows.append(
            (
                customer_id,
                f"{rng.choice(FIRST_NAMES)} {rng.choice(LAST_NAMES)}",
                email,
                rng.choice(COUNTRIES),
                rng.choice(SEGMENTS),
                is_test,
                created_at,
            )
        )
    return rows


def _generate_orders_and_refunds(
    rng: random.Random, customers: list[tuple]
) -> tuple[list[list], list[list]]:
    test_ids = [c[0] for c in customers if c[5] or c[2].endswith(TEST_EMAIL_DOMAIN)]
    # The boundary customers get exactly one order, so they never appear in the bulk pool.
    plain_ids = [
        c[0]
        for c in customers
        if c[0] > TEST_CUSTOMERS + EMAIL_TEST_CUSTOMERS and c[0] not in RECENCY_CUSTOMERS
    ]
    orders: list[list] = []
    refunds: list[list] = []

    def add_order(customer_id, ts, status, amount, channel):
        orders.append([len(orders) + 1, customer_id, ts, status, amount, channel])
        return orders[-1][0]

    def add_refund(order_id, order_ts, amount, age_days, reason):
        refunds.append(
            [
                len(refunds) + 1,
                order_id,
                order_ts + timedelta(days=age_days, seconds=rng.randrange(86_400)),
                amount,
                reason,
            ]
        )

    # Every question period (a union of whole months) holds test, cancelled and pending orders.
    month = datetime(2025, 1, 1)
    while month < FY2026_END:
        add_order(
            test_ids[len(orders) % len(test_ids)],
            month + timedelta(days=13, hours=10, minutes=30),
            COMPLETED,
            4_000,
            CHANNELS[len(orders) % 3],
        )
        add_order(
            rng.choice(plain_ids),
            month + timedelta(days=19, hours=11, minutes=45),
            CANCELLED,
            3_000,
            CHANNELS[1],
        )
        add_order(
            rng.choice(plain_ids),
            month + timedelta(days=24, hours=16, minutes=15),
            PENDING,
            2_000,
            CHANNELS[2],
        )
        month = (month + timedelta(days=32)).replace(day=1)

    # One non-test customer per side of the 90-day boundary, with no later order.
    for lag, customer_id in zip(RECENCY_LAGS, RECENCY_CUSTOMERS, strict=True):
        add_order(
            customer_id,
            (REFERENCE_DAY - timedelta(days=lag)).replace(hour=15),
            COMPLETED,
            5_000,
            CHANNELS[lag % 3],
        )

    # Large partner orders from test accounts: they inflate the naive channel
    # ranking (which ignores the test filter) without touching net revenue.
    for i in range(PARTNER_TEST_ORDERS):
        ts = FY2026_START + timedelta(
            days=30 + i * 267 // PARTNER_TEST_ORDERS, seconds=rng.randrange(86_400)
        )
        add_order(test_ids[i % len(test_ids)], ts, COMPLETED, 49_500, "partner")

    # Large completed web orders from non-test customers: they lift web net revenue.
    for i in range(WEB_ORDERS):
        ts = FY2026_START + timedelta(
            days=30 + i * 267 // WEB_ORDERS, seconds=rng.randrange(86_400)
        )
        add_order(rng.choice(plain_ids), ts, COMPLETED, 49_500, "web")

    # Large January store orders: they sit in calendar 2026 but outside fiscal
    # FY2026, so store tops net revenue for the calendar year while web keeps
    # the top spot for the fiscal year, and the fiscal-period rule changes q8.
    for i in range(JANUARY_STORE_ORDERS):
        ts = CALENDAR_2026_START + timedelta(
            days=i * 30 // JANUARY_STORE_ORDERS, seconds=rng.randrange(86_400)
        )
        add_order(rng.choice(plain_ids), ts, COMPLETED, 49_500, "store")

    # Large October partner orders: October is in fiscal Q3 but not in calendar
    # Q3, which gives the fiscal-period rule a clear margin on q3 and q4.
    for i in range(OCTOBER_PARTNER_ORDERS):
        ts = FISCAL_Q3_START + timedelta(
            days=61 + i * 29 // OCTOBER_PARTNER_ORDERS, seconds=rng.randrange(86_400)
        )
        add_order(rng.choice(plain_ids), ts, COMPLETED, 49_500, "partner")

    # Fiscal Q3 orders that each carry two refunds on the store channel, which
    # depresses store net revenue for the channel-ranking trap. They all sit in
    # October, outside calendar Q3, to widen the fiscal-period gap for q4.
    for i in range(Q3_MULTI_REFUND_ORDERS):
        ts = FISCAL_Q3_START + timedelta(
            days=61 + i * 29 // Q3_MULTI_REFUND_ORDERS, seconds=rng.randrange(86_400)
        )
        order_id = add_order(rng.choice(plain_ids), ts, COMPLETED, 49_000, "store")
        refunded = int(49_000 * (0.40 + 0.02 * (i % 3)))
        add_refund(order_id, ts, refunded // 2, 2, rng.choice(REFUND_REASONS))
        add_refund(order_id, ts, refunded - refunded // 2, 5, rng.choice(REFUND_REASONS))

    # The bulk of the orders, drawn from the seeded distributions. The status
    # cutoffs keep the 85/10/5 split across the whole table, engineered blocks
    # included.
    bulk_start = len(orders)
    bulk_count = ORDER_COUNT - bulk_start
    bulk_test_count = TARGET_TEST_ORDERS - sum(1 for o in orders if o[1] in test_ids)
    bulk_test_positions = set(rng.sample(range(bulk_count), bulk_test_count))
    span_seconds = int((DATA_END - DATA_START).total_seconds())
    remaining = {
        status: round(ORDER_COUNT * share) - sum(1 for o in orders if o[3] == status)
        for status, share in TARGET_STATUS_SHARES.items()
    }
    completed_cutoff = remaining[COMPLETED] / bulk_count
    cancelled_cutoff = completed_cutoff + remaining[CANCELLED] / bulk_count
    while len(orders) < ORDER_COUNT:
        position = len(orders) - bulk_start
        draw = rng.random()
        status = (
            COMPLETED
            if draw < completed_cutoff
            else (CANCELLED if draw < cancelled_cutoff else PENDING)
        )
        customer_id = (
            rng.choice(test_ids) if position in bulk_test_positions else rng.choice(plain_ids)
        )
        orders.append(
            [
                len(orders) + 1,
                customer_id,
                DATA_START + timedelta(seconds=rng.randrange(span_seconds + 1)),
                status,
                rng.randint(1_000, 50_000),
                None,
            ]
        )

    # Balance the bulk amount across channels so no channel wins on volume by accident.
    sums = dict.fromkeys(CHANNELS, 0)
    for row in sorted(orders[bulk_start:], key=lambda row: (-row[4], row[0])):
        channel = min(sums, key=lambda name: (sums[name], name))
        row[5] = channel
        sums[channel] += row[4]

    # Refunds land on completed bulk orders, up to three per order. Orders too
    # close to the reporting date are left unrefunded so refund_ts, which runs
    # up to 31 days after order_ts, never passes 2026-11-30 23:59:59.
    refund_counts: dict[int, int] = defaultdict(int)
    candidates = [
        row
        for row in orders[bulk_start:]
        if row[3] == COMPLETED and row[2] + timedelta(days=31) <= DATA_END
    ]
    rng.shuffle(candidates)
    pending = BULK_REFUNDS
    index = 0
    while pending > 0:
        order = candidates[index % len(candidates)]
        index += 1
        already = refund_counts[order[0]]
        if already >= 3:
            continue
        count = min(3 - already, pending, 1 + int(rng.random() < 0.35) + int(rng.random() < 0.12))
        total = int(order[4] * (0.15 + 0.30 * rng.random()))
        for part in _split(rng, total, count):
            add_refund(order[0], order[2], part, 1 + rng.randrange(30), rng.choice(REFUND_REASONS))
        refund_counts[order[0]] += count
        pending -= count
    return orders, refunds


def _split(rng: random.Random, total: int, parts: int) -> list[int]:
    if parts == 1:
        return [total]
    cuts = sorted(rng.sample(range(1, total), parts - 1))
    return [right - left for left, right in zip([0, *cuts], [*cuts, total], strict=True)]


def _assert_guarantees(customers: list[tuple], orders: list[list], refunds: list[list]) -> None:
    if (len(customers), len(orders), len(refunds)) != (CUSTOMER_COUNT, ORDER_COUNT, REFUND_COUNT):
        raise RuntimeError("unexpected row counts")
    test_ids = {c[0] for c in customers if c[5] or c[2].endswith(TEST_EMAIL_DOMAIN)}

    def months_of(rows):
        return {row[2].strftime("%Y-%m") for row in rows}

    test_orders = [row for row in orders if row[1] in test_ids]
    if not 0.065 <= len(test_orders) / len(orders) <= 0.075:
        raise RuntimeError("test-account order share is not about 7%")
    if not QUESTION_MONTHS <= months_of(test_orders):
        raise RuntimeError("a question period has no test-account order")
    for status in (CANCELLED, PENDING):
        if not QUESTION_MONTHS <= months_of([row for row in orders if row[3] == status]):
            raise RuntimeError(f"a question period has no {status} order")

    q3_orders = {row[0] for row in orders if FISCAL_Q3_START <= row[2] < FISCAL_Q3_END}
    q3_refund_counts = Counter(row[1] for row in refunds if row[1] in q3_orders)
    if sum(1 for count in q3_refund_counts.values() if count >= 2) < 20:
        raise RuntimeError("fewer than 20 fiscal Q3 orders carry two or more refunds")

    last_completed = {}
    for row in orders:
        if (
            row[3] == COMPLETED
            and row[1] not in test_ids
            and (row[1] not in last_completed or row[2] > last_completed[row[1]])
        ):
            last_completed[row[1]] = row[2]
    boundary_dates = {(REFERENCE_DAY - timedelta(days=lag)).date() for lag in RECENCY_LAGS}
    if sum(1 for ts in last_completed.values() if ts.date() in boundary_dates) < 3:
        raise RuntimeError("fewer than 3 non-test customers sit on the 90-day boundary")

    refunded = defaultdict(int)
    for row in refunds:
        refunded[row[1]] += row[3]

    def channel_revenue(start, end):
        naive_sum, net_sum = defaultdict(int), defaultdict(int)
        for row in orders:
            if start <= row[2] < end:
                naive_sum[row[5]] += row[4]
                if row[3] == COMPLETED and row[1] not in test_ids:
                    net_sum[row[5]] += row[4] - refunded[row[0]]
        return naive_sum, net_sum

    fiscal_naive, fiscal_net = channel_revenue(FY2026_START, FY2026_END)
    if max(fiscal_naive, key=fiscal_naive.get) == max(fiscal_net, key=fiscal_net.get):
        raise RuntimeError("the naive and net channel rankings agree")
    calendar_net = channel_revenue(CALENDAR_2026_START, FY2026_END)[1]
    if max(fiscal_net, key=fiscal_net.get) == max(calendar_net, key=calendar_net.get):
        raise RuntimeError("the fiscal period does not change the top channel")

    def window_net(start, end):
        return sum(channel_revenue(start, end)[1].values())

    def refund_rate(start, end):
        refunded_total, order_total = 0, 0
        for row in orders:
            if start <= row[2] < end and row[3] == COMPLETED and row[1] not in test_ids:
                refunded_total += refunded[row[0]]
                order_total += row[4]
        return 100 * refunded_total / order_total

    fiscal_q3_net = window_net(FISCAL_Q3_START, FISCAL_Q3_END)
    calendar_q3_net = window_net(CALENDAR_Q3_START, CALENDAR_Q3_END)
    if abs(fiscal_q3_net - calendar_q3_net) < 0.03 * min(fiscal_q3_net, calendar_q3_net):
        raise RuntimeError("the fiscal period does not move q3's net revenue by 3%")
    fiscal_q3_rate = refund_rate(FISCAL_Q3_START, FISCAL_Q3_END)
    calendar_q3_rate = refund_rate(CALENDAR_Q3_START, CALENDAR_Q3_END)
    if abs(fiscal_q3_rate - calendar_q3_rate) < 0.3:
        raise RuntimeError("the fiscal period does not move q4's refund rate by 0.3 points")

    by_id = {row[0]: row for row in orders}
    for row in refunds:
        order = by_id[row[1]]
        if order[3] != COMPLETED or row[2] <= order[2]:
            raise RuntimeError("a refund is not on a completed order or precedes it")
    for order_id, total in refunded.items():
        if total > by_id[order_id][4]:
            raise RuntimeError("refunds exceed the order amount")
