"""Resolve Spark packages with Ivy at image build time and copy them into PySpark's jars.

The goal is one version of each library on the classpath:
- a jar whose artifact PySpark already ships (any version) is skipped;
- commons-logging is skipped, because PySpark ships jcl-over-slf4j, which provides
  the same classes;
- a Jackson module is fetched at the Jackson version PySpark ships, so that it
  matches jackson-core and jackson-databind.
"""

from __future__ import annotations

import re
import shutil
import sys
import tempfile
import urllib.request
from pathlib import Path

import pyspark
from pyspark.sql import SparkSession

MAVEN = "https://repo1.maven.org/maven2"
EQUIVALENTS = {"commons-logging": "jcl-over-slf4j"}


def strip_org(name: str) -> tuple[str, str]:
    """Ivy names jars <organisation>_<artifact>-<version>.jar; split off the organisation."""
    org, file_name = name.split("_", 1)
    return org, file_name


def artifact_name(file_name: str) -> str:
    """Return the artifact id without its version: hadoop-aws-3.5.0.jar -> hadoop-aws."""
    return re.sub(r"-\d[\w.\-]*$", "", file_name.removesuffix(".jar"))


def shipped_version(spark_jars: Path, artifact: str) -> str:
    for jar in spark_jars.glob(f"{artifact}-*.jar"):
        if artifact_name(jar.name) == artifact:
            return jar.name.removesuffix(".jar")[len(artifact) + 1 :]
    raise FileNotFoundError(artifact)


def main(packages: str) -> None:
    spark_jars = Path(pyspark.__file__).parent / "jars"
    shipped = {artifact_name(jar.name) for jar in spark_jars.glob("*.jar")}
    jackson_version = shipped_version(spark_jars, "jackson-databind")
    with tempfile.TemporaryDirectory() as ivy_dir:
        spark = (
            SparkSession.builder.master("local[1]")
            .config("spark.jars.packages", packages)
            .config("spark.jars.ivy", ivy_dir)
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
        spark.stop()
        for jar in sorted(Path(ivy_dir, "jars").glob("*.jar")):
            org, file_name = strip_org(jar.name)
            artifact = artifact_name(file_name)
            if artifact in shipped or EQUIVALENTS.get(artifact) in shipped:
                print(f"skip (already in PySpark): {file_name}")
                continue
            if org.startswith("com.fasterxml.jackson"):
                file_name = f"{artifact}-{jackson_version}.jar"
                url = f"{MAVEN}/{org.replace('.', '/')}/{artifact}/{jackson_version}/{file_name}"
                with urllib.request.urlopen(url) as response, open(spark_jars / file_name, "wb") as out:
                    shutil.copyfileobj(response, out)
                print(f"added (aligned to Jackson {jackson_version}): {file_name}")
                continue
            shutil.copy2(jar, spark_jars / file_name)
            print(f"added: {file_name}")


if __name__ == "__main__":
    main(sys.argv[1])
