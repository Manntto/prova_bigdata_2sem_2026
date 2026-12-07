"""Smoke test: SparkSession local cria DataFrame trivial e o collect funciona."""

from __future__ import annotations


def test_sparksession_dataframe_trivial(spark):
    df = spark.createDataFrame([(1, "a"), (2, "b")], ["id", "v"])
    rows = df.collect()
    assert sorted(rows, key=lambda r: r["id"]) == [
        (1, "a"),
        (2, "b"),
    ]
    assert df.count() == 2


def test_sparksession_config_local(spark):
    assert spark.sparkContext.master == "local[*]"
    assert spark.version.startswith("3.")
