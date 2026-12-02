"""Tests for rejected-order recovery: quarantine, late customers, retries, and injected failures.

Story used in most tests: the fake data has 24 orders for customer 999, who does not exist, so they are rejected.
Then a LATER batch (batch3, built here in a temp folder) delivers customer 999. Recovery must move those orders
into silver and gold exactly once.
"""
import shutil, sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).parent.parent))
import pytest
import pipeline
from pipeline import connect, load_batch, retry_rejected, checks, BATCHES, RAW

BATCH3 = ("batch3", "2026-12-01")
HEADERS = {
    "customers.csv": "customer_id,name,city,signup_date\n",
    "orders.csv": "order_id,customer_id,order_date,status\n",
    "order_items.csv": "order_id,product_id,quantity,unit_price\n",
}


def q(con, sql, *args):
    return con.execute(sql, list(args)).fetchall()


def make_raw(tmp_path, late_customers=("999,Late Customer,Mumbai,2026-11-30",)):
    """Copy batch1/batch2 and add a batch3 that only brings (late) customers, no orders."""
    raw = tmp_path / "raw"
    shutil.copytree(RAW, raw)
    b3 = raw / "batch3"
    b3.mkdir()
    shutil.copy(RAW / "batch2" / "products.csv", b3 / "products.csv")
    for name, header in HEADERS.items():
        text = header + ("\n".join(late_customers) + "\n" if name == "customers.csv" and late_customers else "")
        (b3 / name).write_text(text)
    return raw


def two_batches(raw=RAW):
    con = connect()
    for b, d in BATCHES:
        load_batch(con, b, d, raw)
    return con


def snapshot(con):
    tables = ["silver_orders", "silver_order_items", "silver_rejected_orders", "silver_rejected_items", "fact_sales", "dim_customer"]
    return {t: q(con, f"select count(*), coalesce(sum(hash(t)), 0) from {t} t")[0] for t in tables}


# ---- 1. quarantine: nothing is silently dropped -------------------------------------------------------

def test_rejected_orders_are_quarantined_with_their_lines():
    con = two_batches()
    assert q(con, "select count(*) from silver_rejected_orders where recovery_state = 'pending'")[0][0] == 24
    # every rejected order kept its lines
    assert q(con, "select count(*) from silver_rejected_orders where order_id not in (select order_id from silver_rejected_items)")[0][0] == 0
    # and none of them leaked into silver or gold
    assert q(con, "select count(*) from silver_orders where customer_id = 999")[0][0] == 0
    assert q(con, "select count(*) from fact_sales f join silver_rejected_orders r using (order_id)")[0][0] == 0


def test_no_recovery_when_customer_never_arrives(tmp_path):
    raw = make_raw(tmp_path, late_customers=())
    con = two_batches(raw)
    before = q(con, "select sum(attempts) from silver_rejected_orders")[0][0]
    load_batch(con, *BATCH3, raw)
    assert q(con, "select count(*) from silver_rejected_orders where recovery_state = 'pending'")[0][0] == 24
    assert q(con, "select sum(attempts) from silver_rejected_orders")[0][0] == before + 24   # one more failed attempt each
    assert [c for c in checks(con) if c[1] != 0] == []


# ---- 2. recovery of late-arriving customers -----------------------------------------------------------

def test_late_customer_recovers_all_rejected_orders(tmp_path):
    raw = make_raw(tmp_path)
    con = two_batches(raw)
    lines_before = q(con, "select count(*) from fact_sales")[0][0]
    expected_lines = q(con, "select count(*) from silver_rejected_items")[0][0]
    load_batch(con, *BATCH3, raw)
    assert q(con, "select count(*) from silver_rejected_orders where recovery_state = 'recovered' and recovered_batch = 'batch3'")[0][0] == 24
    assert q(con, "select count(*) from silver_rejected_orders where recovery_state = 'pending'")[0][0] == 0
    assert q(con, "select count(*) from silver_orders where customer_id = 999")[0][0] == 24
    assert q(con, "select count(*) from fact_sales")[0][0] == lines_before + expected_lines
    assert [c for c in checks(con) if c[1] != 0] == []


def test_recovery_creates_no_duplicates(tmp_path):
    raw = make_raw(tmp_path)
    con = two_batches(raw)
    load_batch(con, *BATCH3, raw)
    # compare line counts per order: a doubled order would show up as extra fact lines
    assert q(con, """select count(*) from (select order_id, count(*) n from fact_sales group by 1) f
                    join (select order_id, count(*) n from silver_order_items group by 1) s using (order_id) where f.n <> s.n""")[0][0] == 0
    assert q(con, "select count(*) from fact_sales")[0][0] == q(con, "select count(*) from silver_order_items")[0][0]
    assert q(con, "select count(*) - count(distinct order_id) from silver_orders")[0][0] == 0


def test_recovered_orders_use_customer_version_valid_on_order_date(tmp_path):
    raw = make_raw(tmp_path)
    con = two_batches(raw)
    load_batch(con, *BATCH3, raw)
    bad = q(con, """select count(*) from fact_sales f join dim_customer d using (customer_key)
                    join silver_orders o using (order_id)
                    where o.customer_id = 999 and o.order_date not between d.valid_from and d.valid_to""")[0][0]
    assert bad == 0


# ---- 3. retries ---------------------------------------------------------------------------------------

def test_retry_is_a_no_op_when_nothing_is_recoverable():
    con = two_batches()
    before = snapshot(con)
    min_before = q(con, "select min(attempts) from silver_rejected_orders")[0][0]
    assert retry_rejected(con) == 0
    after = snapshot(con)
    assert {k: v for k, v in before.items() if k != "silver_rejected_orders"} == {k: v for k, v in after.items() if k != "silver_rejected_orders"}
    assert q(con, "select min(attempts) from silver_rejected_orders")[0][0] == min_before + 1   # the retry counted as another attempt


def test_manual_fix_then_retry_recovers_once():
    """Simulates fixing the cause by hand (adding the customer), then retrying without any new batch."""
    con = two_batches()
    con.execute("insert into silver_customers values (999, 'Fixed Customer', 'Pune', DATE '2026-11-30')")
    assert retry_rejected(con) == 24
    state = snapshot(con)
    assert retry_rejected(con) == 0           # second retry: nothing left, nothing duplicated
    assert snapshot(con) == state
    assert [c for c in checks(con) if c[1] != 0] == []


def test_rerunning_the_recovery_batch_changes_nothing(tmp_path):
    raw = make_raw(tmp_path)
    con = two_batches(raw)
    load_batch(con, *BATCH3, raw)
    state = snapshot(con)
    assert load_batch(con, *BATCH3, raw) is False
    assert snapshot(con) == state


# ---- 4. injected failures -----------------------------------------------------------------------------

def test_failure_after_recovery_rolls_everything_back(tmp_path, monkeypatch):
    """Recovery already moved rows into silver when gold blows up. The whole batch must roll back."""
    raw = make_raw(tmp_path)
    con = two_batches(raw)
    before = snapshot(con)
    attempts_before = q(con, "select sum(attempts) from silver_rejected_orders")[0][0]
    real_sql = pipeline.sql

    def exploding_sql(name, **params):
        if name == "03_gold.sql":
            raise RuntimeError("injected failure in gold")
        return real_sql(name, **params)

    monkeypatch.setattr(pipeline, "sql", exploding_sql)
    with pytest.raises(RuntimeError):
        load_batch(con, *BATCH3, raw)
    assert snapshot(con) == before                                   # silver, quarantine, gold untouched
    assert q(con, "select sum(attempts) from silver_rejected_orders")[0][0] == attempts_before
    assert q(con, "select count(*) from bronze_batches")[0][0] == 2   # batch3 was not recorded

    monkeypatch.setattr(pipeline, "sql", real_sql)                    # the problem is fixed: retry the same batch
    assert load_batch(con, *BATCH3, raw) is True
    assert q(con, "select count(*) from silver_rejected_orders where recovery_state = 'recovered'")[0][0] == 24
    assert [c for c in checks(con) if c[1] != 0] == []


def test_failure_in_retry_rolls_back(monkeypatch):
    con = two_batches()
    con.execute("insert into silver_customers values (999, 'Fixed Customer', 'Pune', DATE '2026-11-30')")
    before = snapshot(con)
    real_sql = pipeline.sql

    def exploding_sql(name, **params):
        if name == "03_gold.sql":
            raise RuntimeError("injected failure in gold")
        return real_sql(name, **params)

    monkeypatch.setattr(pipeline, "sql", exploding_sql)
    with pytest.raises(RuntimeError):
        retry_rejected(con)
    assert snapshot(con) == before
    monkeypatch.setattr(pipeline, "sql", real_sql)
    assert retry_rejected(con) == 24


def test_corrupt_late_batch_does_not_touch_quarantine(tmp_path):
    raw = make_raw(tmp_path, late_customers=("999,Late Customer,Mumbai,not-a-date",))   # bad signup date -> cast error
    con = two_batches(raw)
    before = snapshot(con)
    with pytest.raises(Exception):
        load_batch(con, *BATCH3, raw)
    assert snapshot(con) == before
    assert q(con, "select count(*) from silver_rejected_orders where recovery_state = 'pending'")[0][0] == 24


# ---- 5. a rejected order that is re-sent after its customer exists ------------------------------------

def test_resent_order_after_customer_arrives_is_not_double_counted(tmp_path):
    raw = make_raw(tmp_path)
    b3 = raw / "batch3"
    victim = q(two_batches(raw), "select order_id, order_date, status from silver_rejected_orders order by order_id limit 1")[0]
    (b3 / "orders.csv").write_text(HEADERS["orders.csv"] + f"{victim[0]},999,{victim[1]},{victim[2]}\n")   # same order sent again
    con = two_batches(raw)
    load_batch(con, *BATCH3, raw)
    assert q(con, "select count(*) from silver_orders where order_id = ?", victim[0])[0][0] == 1
    assert q(con, "select count(*) from silver_orders where customer_id = 999")[0][0] == 24
    assert q(con, "select count(*) from fact_sales")[0][0] == q(con, "select count(*) from silver_order_items")[0][0]
    assert [c for c in checks(con) if c[1] != 0] == []


# ---- 6. dashboard definition --------------------------------------------------------------------------

def test_dashboard_queries_run_and_widgets_point_at_real_datasets(tmp_path):
    """No Databricks needed: run every dataset query on DuckDB (we strip the Databricks catalog prefix)."""
    import json
    spec = json.loads((Path(__file__).parent.parent / "dashboard" / "sales-dashboard.lvdash.json").read_text())
    raw = make_raw(tmp_path)
    con = two_batches(raw)
    load_batch(con, *BATCH3, raw)
    columns = {}
    for ds in spec["datasets"]:
        text = "".join(ds["queryLines"]).replace("workspace.sales_lakehouse.", "")
        cur = con.execute(text)
        columns[ds["name"]] = [c[0] for c in cur.description]
        assert cur.fetchall() is not None
    for page in spec["pages"]:
        for item in page["layout"]:
            for query in item["widget"].get("queries", []):
                body = query["query"]
                for field in body["fields"]:
                    assert field["name"] in columns[body["datasetName"]], (item["widget"]["name"], field["name"])
    assert con.execute("select recovered_revenue from (" + "".join(next(d for d in spec["datasets"] if d["name"] == "recovered_revenue")["queryLines"]).replace("workspace.sales_lakehouse.", "") + ")").fetchone()[0] > 0
