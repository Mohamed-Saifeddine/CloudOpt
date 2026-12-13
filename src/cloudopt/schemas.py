"""Official schemas for the Alibaba Cluster Trace 2018 files used by CloudOpt."""

from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType


MACHINE_META_SCHEMA = StructType(
    [
        StructField("machine_id", StringType(), True),
        StructField("time_stamp", LongType(), True),
        StructField("failure_domain_1", LongType(), True),
        StructField("failure_domain_2", StringType(), True),
        StructField("cpu_num", LongType(), True),
        StructField("mem_size", LongType(), True),
        StructField("status", StringType(), True),
    ]
)

MACHINE_USAGE_SCHEMA = StructType(
    [
        StructField("machine_id", StringType(), True),
        StructField("time_stamp", DoubleType(), True),
        StructField("cpu_util_percent", LongType(), True),
        StructField("mem_util_percent", LongType(), True),
        StructField("mem_gps", DoubleType(), True),
        StructField("mkpi", LongType(), True),
        StructField("net_in", DoubleType(), True),
        StructField("net_out", DoubleType(), True),
        StructField("disk_io_percent", DoubleType(), True),
    ]
)
