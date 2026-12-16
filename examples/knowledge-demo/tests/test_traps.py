"""Checks that every trap in the generator changes its question's gold answer.

The gold SQL lives in ``eval/questions.toml`` and is scored through
``SqlEngine.from_paths``, so this needs no server.
"""

from pathlib import Path

import generate_retail
import pytest
import run_eval
from sql_tool import SqlEngine

SEED = 42
QUESTIONS_PATH = Path(__file__).resolve().parents[1] / "eval" / "questions.toml"
IS_TEST = "c.is_test OR c.email LIKE '%@acme-test.internal'"
FISCAL_Q3 = ("2026-08-01", "2026-11-01")
CALENDAR_Q3 = ("2026-07-01", "2026-10-01")


def _orders_where(start, end, *, status=True, test_filter=True):
    clauses = [f"o.order_ts >= TIMESTAMP '{start}'", f"o.order_ts < TIMESTAMP '{end}'"]
    if status:
        clauses.append("o.status = 'COMPLETED'")
    if test_filter:
        clauses.append(f"NOT ({IS_TEST})")
    return " AND ".join(clauses)


def _net_revenue(start, end, *, status=True, test_filter=True):
    return f"""
WITH in_window AS (
  SELECT o.order_id, o.amount
  FROM acme.sales.orders o
  JOIN acme.sales.customers c ON c.customer_id = o.customer_id
  WHERE {_orders_where(start, end, status=status, test_filter=test_filter)}
), refunds_per_order AS (
  SELECT order_id, sum(amount) AS refund_total FROM acme.sales.refunds GROUP BY order_id
)
SELECT round((sum(i.amount) - coalesce(sum(r.refund_total), 0)) / 100.0, 2)
FROM in_window i LEFT JOIN refunds_per_order r ON r.order_id = i.order_id
"""


def _gross_bookings(start, end, *, status=True, test_filter=True):
    return f"""
SELECT round(sum(o.amount) / 100.0, 2)
FROM acme.sales.orders o
JOIN acme.sales.customers c ON c.customer_id = o.customer_id
WHERE {_orders_where(start, end, status=status, test_filter=test_filter)}
"""


def _refund_rate(start, end, *, test_filter=True, fan_out=False):
    where = _orders_where(start, end, test_filter=test_filter)
    if fan_out:
        # Refunds joined per row: each order's amount is counted once per refund.
        return f"""
SELECT round(100.0 * sum(r.amount) / sum(o.amount), 2)
FROM acme.sales.orders o
JOIN acme.sales.customers c ON c.customer_id = o.customer_id
JOIN acme.sales.refunds r ON r.order_id = o.order_id
WHERE {where}
"""
    return f"""
WITH in_window AS (
  SELECT o.order_id, o.amount
  FROM acme.sales.orders o
  JOIN acme.sales.customers c ON c.customer_id = o.customer_id
  WHERE {where}
), refunds_per_order AS (
  SELECT order_id, sum(amount) AS refund_total FROM acme.sales.refunds GROUP BY order_id
)
SELECT round(100.0 * coalesce(sum(r.refund_total), 0) / sum(i.amount), 2)
FROM in_window i LEFT JOIN refunds_per_order r ON r.order_id = i.order_id
"""


def _active_customers(start, end, *, status=True, test_filter=True):
    return f"""
SELECT count(DISTINCT o.customer_id)
FROM acme.sales.orders o
JOIN acme.sales.customers c ON c.customer_id = o.customer_id
WHERE {_orders_where(start, end, status=status, test_filter=test_filter)}
"""


def _completed_orders(start, end, *, status=True, test_filter=True):
    return f"""
SELECT count(*)
FROM acme.sales.orders o
JOIN acme.sales.customers c ON c.customer_id = o.customer_id
WHERE {_orders_where(start, end, status=status, test_filter=test_filter)}
"""


def _net_top_channel(start, end, *, status=True, test_filter=True):
    return f"""
WITH in_window AS (
  SELECT o.order_id, o.amount, o.channel
  FROM acme.sales.orders o
  JOIN acme.sales.customers c ON c.customer_id = o.customer_id
  WHERE {_orders_where(start, end, status=status, test_filter=test_filter)}
), refunds_per_order AS (
  SELECT order_id, sum(amount) AS refund_total FROM acme.sales.refunds GROUP BY order_id
)
SELECT i.channel
FROM in_window i LEFT JOIN refunds_per_order r ON r.order_id = i.order_id
GROUP BY i.channel
ORDER BY sum(i.amount - coalesce(r.refund_total, 0)) DESC, i.channel
LIMIT 1
"""


def _naive_top_channel(start, end):
    return f"""
SELECT o.channel
FROM acme.sales.orders o
WHERE o.order_ts >= TIMESTAMP '{start}' AND o.order_ts < TIMESTAMP '{end}'
GROUP BY o.channel
ORDER BY sum(o.amount) DESC, o.channel
LIMIT 1
"""


def _trap_variants():
    """Per trap: the questions it touches and the SQL without that trap's rule."""
    return {
        "test accounts": {
            "q1": _net_revenue("2026-11-01", "2026-12-01", test_filter=False),
            "q2": _gross_bookings("2026-10-01", "2026-11-01", test_filter=False),
            "q3": _net_revenue(*FISCAL_Q3, test_filter=False),
            "q5": _active_customers("2026-09-02", "2026-12-01", test_filter=False),
            "q6": _completed_orders("2026-11-01", "2026-12-01", test_filter=False),
        },
        "status": {
            "q1": _net_revenue("2026-11-01", "2026-12-01", status=False),
            "q2": _gross_bookings("2026-10-01", "2026-11-01", status=False),
            "q6": _completed_orders("2026-11-01", "2026-12-01", status=False),
        },
        "fiscal period": {
            "q3": _net_revenue(*CALENDAR_Q3),
            "q4": _refund_rate(*CALENDAR_Q3),
            "q8": _net_top_channel("2026-01-01", "2026-12-01"),
        },
        "refund fan-out": {"q4": _refund_rate(*FISCAL_Q3, fan_out=True)},
        # "The last 90 days" read as order_ts >= reporting date - 90 days.
        "90-day boundary": {"q5": _active_customers("2026-09-01", "2026-12-01")},
        "channel ranking": {"q8": _naive_top_channel("2026-02-01", "2026-12-01")},
    }


@pytest.fixture(scope="session")
def env(tmp_path_factory):
    data = generate_retail.generate_retail(tmp_path_factory.mktemp("traps"), seed=SEED)
    tables = {f"acme.sales.{name}": path for name, path in data.items()}
    engine = SqlEngine.from_paths(tables)
    questions = {q.id: q for q in run_eval.load_questions(QUESTIONS_PATH)}
    return questions, run_eval.gold_answers(list(questions.values()), engine), engine


def _scalar(engine, sql):
    result = engine.query(sql)
    assert "error" not in result, result.get("error")
    return result["rows"][0][0]


@pytest.mark.knowledge_loop
def test_every_trap_changes_the_answer_for_its_question(env):
    questions, gold, engine = env
    checked = set()
    for trap, variants in _trap_variants().items():
        for qid, sql in variants.items():
            question = questions[qid]
            actual = _scalar(engine, sql)
            if question.kind == "text":
                assert str(actual) != gold[qid], (trap, qid, actual)
            else:
                assert not run_eval.is_correct(gold[qid], actual, question.kind), (
                    trap,
                    qid,
                    gold[qid],
                    actual,
                )
            checked.add(qid)
    assert checked == {"q1", "q2", "q3", "q4", "q5", "q6", "q8"}
