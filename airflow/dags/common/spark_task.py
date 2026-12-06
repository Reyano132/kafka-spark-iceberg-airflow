"""Helper: run a lakehouse Spark job in its own short-lived container.

Airflow stays lightweight (no Java/Spark inside it). Each task starts a container from
the same `lakehouse-spark` image the streaming job uses, on the same Docker network,
with the shared Iceberg warehouse volume mounted.
"""

from __future__ import annotations

import os

from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount

SPARK_IMAGE = os.getenv("LAKEHOUSE_SPARK_IMAGE", "lakehouse-spark:latest")
DOCKER_URL = os.getenv("LAKEHOUSE_DOCKER_URL", "unix://var/run/docker.sock")
NETWORK = os.getenv("LAKEHOUSE_NETWORK", "lakehouse_net")
WAREHOUSE_VOLUME = os.getenv("LAKEHOUSE_WAREHOUSE_VOLUME", "lakehouse_warehouse")


def spark_job_kwargs(job: str, *args: str) -> dict:
    """Keyword arguments for DockerOperator (also usable with .partial())."""
    return {
        "image": SPARK_IMAGE,
        "command": ["spark-submit", "--driver-memory", "1g", f"/opt/lakehouse/jobs/{job}", *args],
        "docker_url": DOCKER_URL,
        "network_mode": NETWORK,
        "mounts": [Mount(source=WAREHOUSE_VOLUME, target="/warehouse", type="volume")],
        "mount_tmp_dir": False,
        "auto_remove": "success",
        "mem_limit": "2g",
        "force_pull": False,
        "do_xcom_push": False,
    }


def spark_job(task_id: str, job: str, *args: str, **kwargs) -> DockerOperator:
    return DockerOperator(task_id=task_id, **spark_job_kwargs(job, *args), **kwargs)
