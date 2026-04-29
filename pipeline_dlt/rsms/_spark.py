"""Helpers to get spark session and dbutils in module context."""

from pyspark.sql import SparkSession


def get_spark():
    """Return the active SparkSession (works in notebooks and jobs)."""
    return SparkSession.builder.getOrCreate()


def get_dbutils():
    """Return dbutils (works in Databricks notebooks and jobs)."""
    try:
        from pyspark.dbutils import DBUtils
        return DBUtils(get_spark())
    except ImportError:
        import IPython
        return IPython.get_ipython().user_ns["dbutils"]
