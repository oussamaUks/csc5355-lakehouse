"""Helpers shared by the lakehouse DAGs (not a DAG itself).

Every heavy step runs where its runtime already lives: Spark jobs inside spark-master, dbt inside
dbt-worker, SQL inside trino. Airflow only orchestrates: it calls `docker exec` through the
restricted Docker API proxy (docker-proxy) and streams the output into the Airflow task log.
"""
import json
import logging
import time
import urllib.request

import docker

log = logging.getLogger("lakehouse")

# the only containers Airflow may execute commands in (defence in depth, on top of docker-proxy)
ALLOWED_CONTAINERS = {"spark-master", "dbt-worker", "trino"}

SPARK_SUBMIT = ["/opt/spark/bin/spark-submit", "--py-files", "/opt/spark/jobs/lake_common.py"]
CONNECT_URLS = ["http://connect1:8083", "http://connect2:8083"]
CONNECTORS = ["pg-source", "iceberg-bronze-sink"]


def run_in_container(container, cmd, tail=25):
    """docker exec <container> <cmd>; streams stdout/stderr to the task log, fails on a non-zero exit."""
    if container not in ALLOWED_CONTAINERS:
        raise ValueError(f"container {container!r} is not in the allow-list {sorted(ALLOWED_CONTAINERS)}")
    client = docker.from_env()                       # DOCKER_HOST=tcp://docker-proxy:2375
    target = client.containers.get(container)
    if target.status != "running":
        raise RuntimeError(f"{container} is {target.status}, not running")
    exec_id = client.api.exec_create(target.id, cmd, stdout=True, stderr=True)["Id"]
    log.info("exec in %s: %s", container, " ".join(cmd))
    lines, buf = [], ""
    for chunk in client.api.exec_start(exec_id, stream=True):
        buf += chunk.decode("utf-8", errors="replace")
        *complete, buf = buf.split("\n")
        for line in complete:
            log.info("[%s] %s", container, line)
            lines.append(line)
    if buf:
        log.info("[%s] %s", container, buf)
        lines.append(buf)
    code = None
    for _ in range(40):                              # the stream can end a moment before the exit code is set
        info = client.api.exec_inspect(exec_id)
        if not info["Running"] and info["ExitCode"] is not None:
            code = info["ExitCode"]
            break
        time.sleep(0.5)
    if code != 0:
        raise RuntimeError(f"{' '.join(cmd[:4])} ... in {container} exited with code {code}")
    return "\n".join(lines[-tail:])                  # short summary -> XCom (visible in the UI)


def spark_job(script, *args):
    return run_in_container("spark-master", SPARK_SUBMIT + [f"/opt/spark/jobs/{script}", *args])


def dbt(*args):
    return run_in_container("dbt-worker", ["dbt", *args])


def trino_sql(sql):
    return run_in_container("trino", ["trino", "--output-format", "ALIGNED", "--execute", sql])


def http_json(url, method="GET", timeout=10):
    req = urllib.request.Request(url, method=method)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        body = r.read()
        return json.loads(body) if body else {}


def connector_status(name):
    last = None
    for base in CONNECT_URLS:                        # either worker answers for the whole cluster
        try:
            return base, http_json(f"{base}/connectors/{name}/status")
        except Exception as e:                       # worker down -> try the other one
            last = e
    raise RuntimeError(f"no Kafka Connect worker reachable: {last}")


def is_running(status):
    return status["connector"]["state"] == "RUNNING" and all(t["state"] == "RUNNING" for t in status["tasks"])
