import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lifecycle_manager import tier_for
from spark_common import add_checks, get_spark, CDR_SCHEMA
from aggregate_kpis import tower_kpis

GOOD = ("12345678-1234-4234-8234-123456789012", "+919812345678", "+919912345678",
        "2026-12-28T10:00:00Z", 60, "KLB-001", "NORMAL")


@pytest.fixture(scope="session")
def spark():
    return get_spark("tests")


@pytest.mark.parametrize("age,tier", [(0, "hot"), (30, "hot"), (31, "warm"), (180, "warm"), (181, "cold"),
                                      (365, "cold"), (366, "vault"), (2555, "vault"), (2556, "expired")])
def test_tier_boundaries(age, tier):
    assert tier_for(age) == tier


def reason(spark, index, value):
    row = list(GOOD)
    row[index] = value
    return add_checks(spark.createDataFrame([tuple(row)], CDR_SCHEMA)).first()["reject_reason"]


def test_validation_rules(spark):
    assert reason(spark, 4, 60) is None
    assert reason(spark, 0, "x") == "bad_cdr_id"
    assert reason(spark, 1, "ABC") == "bad_calling_msisdn"
    assert reason(spark, 2, None) == "bad_called_msisdn"
    assert reason(spark, 3, "yesterday") == "bad_timestamp"
    assert reason(spark, 4, -1) == "bad_duration"
    assert reason(spark, 4, 86401) == "bad_duration"
    assert reason(spark, 5, "XXX") == "unknown_tower"


def test_kpis(spark):
    rows = [GOOD, GOOD[:4] + (0, "KLB-001", "BUSY"), GOOD[:4] + (30, "KLB-001", "DROPPED")]
    k = tower_kpis(add_checks(spark.createDataFrame(rows, CDR_SCHEMA))).first()
    assert (k["attempts"], k["answered"], k["dropped"]) == (3, 2, 1)
    assert (k["asr_pct"], k["cdr_pct"], k["erlangs"]) == (66.67, 50.0, 0.025)
