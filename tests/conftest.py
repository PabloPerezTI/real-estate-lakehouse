"""Shared fixtures for the unit tests of the pipeline utilities."""

import os
import sys

import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    """
    One local SparkSession for the whole test run, with ANSI mode and UTC
    like Databricks serverless, so the functions behave as in the pipeline.
    It always runs the PySpark installed with pip and the current Python,
    ignoring any other Spark installation that SPARK_HOME points to.
    """
    os.environ.pop("SPARK_HOME", None)
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    session = (
        SparkSession.builder.master("local[1]")
        .appName("unit-tests")
        .config("spark.sql.ansi.enabled", "true")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    yield session
    session.stop()