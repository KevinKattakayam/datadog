#!/usr/bin/env python3
"""Run the disposable, authenticated ReplayLens dashboard acceptance fixture."""
import argparse
import base64
from collections import Counter
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import ProxyHandler, Request, build_opener

from replaylens_final_broker import decode, unique_object
from replaylens_final_dashboard import rows, verify
from replaylens_final_oracle import reconcile
from replaylens_final_ownership import DockerOwnership

ROOT = Path(__file__).resolve().parents[1]
PORTS = {"kafka": 29092, "clickhouse": 18123, "ingestor": 18080,
         "prometheus": 19090, "grafana": 13000}
TENANTS = {"a": "tenant-a", "b": "tenant-b"}
TOPIC = "metrics.raw"
GROUP = "replaylens-final"
BROKERS = "localhost:29092"
HTTP = build_opener(ProxyHandler({}))
MAX_BODY = 8 << 20


class Blocked(RuntimeError):
    pass


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def basic(user, password):
    return "Basic " + base64.b64encode(f"{user}:{password}".encode()).decode()


def http(port, path, *, body=None, headers=None, method=None):
    request = Request(f"http://127.0.0.1:{PORTS[port]}{path}", data=body,
                      headers=headers or {}, method=method)
    try:
        response = HTTP.open(request, timeout=5)
    except HTTPError as error:
        response = error
    with response:
        content = response.read(MAX_BODY + 1)
        require(len(content) <= MAX_BODY, "HTTP response exceeds evidence limit")
        return response.status, content.decode()


def eventually(probe, message, seconds=90):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        try:
            if probe():
                return
        except (URLError, ConnectionError, TimeoutError, subprocess.TimeoutExpired):
            pass
        time.sleep(1)
    raise RuntimeError(message)


class Fixture:
    def __init__(self, args, private):
        self.args = args
        self.private = private
        self.project = "rlfinal" + secrets.token_hex(12)
        self.docker = DockerOwnership(self.project)
        self.compose_file = private / "compose.json"
        self.compose = ["docker", "compose", "-p", self.project, "-f", str(self.compose_file)]
        self.tokens = {tenant: secrets.token_urlsafe(32) for tenant in TENANTS}
        self.passwords = {key: secrets.token_urlsafe(24) for key in
                          ("sql_admin", "processor", "reader_a", "reader_b", "grafana", "viewer_a", "viewer_b")}
        self.kafka_root = None
        self.offers = []
        self.phases = {}
        self.frontiers = {}
        self.dashboard = {tenant: {} for tenant in TENANTS}
        self.results = {key: "NOT RUN" for key in ("stack", "authenticated_ingestion", "baseline", "offset_reset",
                        "replay", "after_new", "grafana", "prometheus", "tenant_isolation",
                        "integration", "reconciliation", "chaos", "cleanup")}

    def save(self, name, value):
        (self.args.evidence / name).write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")

    def redact(self, value):
        secrets_used = [*self.tokens.values(), *self.passwords.values()]
        if self.kafka_root:
            secrets_used.extend(path.read_text().strip() for path in (self.kafka_root / "creds").glob("*.password"))
        for secret in secrets_used:
            if secret:
                value = value.replace(secret, "[REDACTED]")
        return value

    def call(self, cmd, *, timeout=35, env=None, stdin=None, check=True):
        result = subprocess.run(cmd, cwd=ROOT, env=env, input=stdin, text=True,
                                capture_output=True, timeout=timeout)
        require(len(result.stdout) + len(result.stderr) <= MAX_BODY, "command output exceeds evidence limit")
        with (self.args.evidence / "commands.jsonl").open("a") as out:
            out.write(json.dumps({"argv": cmd, "exit": result.returncode,
                                  "time": time.time()}) + "\n")
        if check and result.returncode:
            raise RuntimeError(self.redact(f"{Path(str(cmd[0])).name} exited {result.returncode}: {result.stderr[-5000:]}"))
        return result

    def admit(self, profile):
        result = self.call([sys.executable, "scripts/resource_preflight.py", profile], check=False)
        (self.args.evidence / f"{profile}-admission.json").write_text(result.stdout)
        self.save(f"{profile}-admission-exit.json", result.returncode)
        docker_root = self.call(["docker", "info", "--format", "{{.DockerRootDir}}"]).stdout.strip()
        free = shutil.disk_usage(docker_root).free
        required = ({"stack": 15, "chaos": 20}[profile] + 2) * 1024**3
        self.save(f"{profile}-docker-disk.json", {"path": docker_root, "free_bytes": free,
                                                "required_bytes": required, "admitted": free >= required})
        return result.returncode == 0 and free >= required

    def spec(self, source):
        # Fresh task-only Compose network and volume names. No inherited profiles,
        # fixed names, externally bound ports, production credentials or volumes.
        def service(name, memory, port=None, **settings):
            result = {"image": source[name]["image"], "mem_limit": memory, "memswap_limit": memory,
                      "pids_limit": 256, "cpus": 1.0,
                      "logging": {"driver": "json-file", "options": {"max-size": "1m", "max-file": "2"}},
                      **settings}
            if port:
                result["ports"] = [f"127.0.0.1:{PORTS[name]}:{port}"]
            return result

        kafka_env = {key: value for key, value in source["kafka"]["environment"].items()
                     if key not in ("KAFKA_LISTENERS", "KAFKA_ADVERTISED_LISTENERS",
                                    "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP", "KAFKA_INTER_BROKER_LISTENER_NAME")}
        kafka_env.update(
            KAFKA_LISTENERS="SASL://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093,SASL_HOST://0.0.0.0:29092",
            KAFKA_ADVERTISED_LISTENERS=f"SASL://kafka:9092,SASL_HOST://{BROKERS}",
            KAFKA_LISTENER_SECURITY_PROTOCOL_MAP="CONTROLLER:PLAINTEXT,SASL:SASL_PLAINTEXT,SASL_HOST:SASL_PLAINTEXT",
            KAFKA_INTER_BROKER_LISTENER_NAME="SASL", KAFKA_SASL_ENABLED_MECHANISMS="PLAIN",
            KAFKA_SASL_MECHANISM_INTER_BROKER_PROTOCOL="PLAIN",
            KAFKA_AUTHORIZER_CLASS_NAME="org.apache.kafka.metadata.authorizer.StandardAuthorizer",
            KAFKA_ALLOW_EVERYONE_IF_NO_ACL_FOUND="false", KAFKA_SUPER_USERS="User:admin;User:broker;User:ANONYMOUS",
            KAFKA_OFFSETS_TOPIC_NUM_PARTITIONS="1", KAFKA_NUM_NETWORK_THREADS="2", KAFKA_NUM_IO_THREADS="2",
            KAFKA_HEAP_OPTS="-Xms384M -Xmx384M",
            KAFKA_OPTS="-Djava.security.auth.login.config=/task/creds/kafka_server_jaas.conf")
        kafka_options = {"KAFKA_BOOTSTRAP_SERVERS": "kafka:9092", "KAFKA_TOPIC_RAW": TOPIC,
                         "KAFKA_SECURITY_PROTOCOL": "SASL_PLAINTEXT", "KAFKA_SASL_MECHANISM": "PLAIN",
                         "KAFKA_SASL_PASSWORD_FILE": "/task/kafka.password"}
        credentials = self.private / "api-keys"
        credentials.write_text("".join(f"{hashlib.sha256(token.encode()).hexdigest()}:{TENANTS[key]}\n"
                                       for key, token in self.tokens.items()))
        credentials.chmod(0o444)
        apps = {}
        for name in ("ingestor", "processor"):
            password = self.private / f"{name}.password"
            password.write_bytes((self.kafka_root / "creds" / f"{name}.password").read_bytes())
            password.chmod(0o444)
            apps[name] = {"environment": {**kafka_options, "KAFKA_SASL_USERNAME": name},
                          "volumes": [f"{password}:/task/kafka.password:ro"], "user": "65532:65532"}
        apps["ingestor"]["environment"].update(API_KEYS_PATH="/task/api-keys",
                                               AUTH_ALLOW_INSECURE_DEV="false", INGESTOR_PORT="8080",
                                               KAFKA_TOPIC_GENERATION="broker-id", INGESTOR_DRAIN_DELAY_SECONDS="1")
        apps["ingestor"]["volumes"].extend([f"{credentials}:/task/api-keys:ro",
                                           f"{self.args.bin / 'ingestor'}:/task/ingestor:ro"])
        apps["processor"]["environment"].update(
            KAFKA_TOPIC_ALERTS="alerts.fired", KAFKA_TOPIC_DLQ="metrics.dlq",
            KAFKA_CONSUMER_GROUP=GROUP, KAFKA_AUTO_OFFSET_RESET="earliest",
            CLICKHOUSE_URL="http://clickhouse:8123", CLICKHOUSE_USER="processor",
            CLICKHOUSE_PASSWORD=self.passwords["processor"], PROCESSOR_EVENT_LEDGER_V2="false",
            PROCESSOR_BATCH_SIZE="1000", PROCESSOR_BATCH_MAX_BYTES="8388608",
            PROCESSOR_FLUSH_INTERVAL_MS="500", PROCESSOR_METRICS_PORT="9091",
            PROCESSOR_FAILPOINT="", RUST_LOG="info")
        source["ingestor"]["image"] = "alpine:3.22"
        source["processor"]["image"] = self.args.processor_image
        grafana_env = {"GF_SECURITY_ADMIN_USER": "admin", "GF_SECURITY_ADMIN_PASSWORD": self.passwords["grafana"],
                       "GF_USERS_ALLOW_SIGN_UP": "false", "GF_AUTH_ANONYMOUS_ENABLED": "false",
                       "GF_ANALYTICS_REPORTING_ENABLED": "false", "GF_ANALYTICS_CHECK_FOR_UPDATES": "false",
                       "GF_ANALYTICS_CHECK_FOR_PLUGIN_UPDATES": "false"}
        grafana_volumes = ["grafana:/var/lib/grafana"]
        if self.args.plugin_dir:
            plugin = self.args.plugin_dir.resolve()
            manifest = json.loads((plugin / "plugin.json").read_text())
            require(manifest["id"] == "grafana-clickhouse-datasource" and manifest["info"]["version"] == "4.3.0",
                    "unexpected preinstalled Grafana plugin")
            grafana_env["GF_PATHS_PLUGINS"] = "/task/plugins"
            grafana_volumes.append(f"{plugin}:/task/plugins/grafana-clickhouse-datasource:ro")
        else:
            grafana_env["GF_INSTALL_PLUGINS"] = "grafana-clickhouse-datasource 4.3.0"
        return {"services": {
            "kafka": service("kafka", "1g", 29092, environment=kafka_env,
                             volumes=["kafka:/var/lib/kafka/data", f"{self.kafka_root / 'creds'}:/task/creds:ro"]),
            "clickhouse": service("clickhouse", "1g", 8123, environment={
                "CLICKHOUSE_USER": "fixture_admin", "CLICKHOUSE_PASSWORD": self.passwords["sql_admin"],
                "CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT": "1"}, volumes=[
                    "clickhouse:/var/lib/clickhouse",
                    f"{ROOT}/infra/clickhouse/tests/limited-threads.xml:/etc/clickhouse-server/config.d/limited.xml:ro",
                    f"{ROOT}/infra/clickhouse/config.d/prometheus.xml:/etc/clickhouse-server/config.d/prometheus.xml:ro"]),
            "ingestor": service("ingestor", "256m", 8080, **apps["ingestor"], entrypoint=["/task/ingestor"]),
            "processor": service("processor", "256m", **apps["processor"], stop_grace_period="20s",
                                 ulimits={"core": 0}, pull_policy="never"),
            "prometheus": service("prometheus", "512m", 9090,
                                  command=["--config.file=/etc/prometheus/prometheus.yml",
                                           "--storage.tsdb.retention.time=1h"],
                                  volumes=["prometheus:/prometheus", *[
                                      f"{bind['source']}:{bind['target']}:ro"
                                      for bind in source["prometheus"]["volumes"] if bind["type"] == "bind"]]),
            "grafana": service("grafana", "256m", 3000, environment=grafana_env, volumes=grafana_volumes)
        }, "volumes": {name: {} for name in ("kafka", "clickhouse", "grafana", "prometheus")}}

    def container(self, service):
        ids = self.call([*self.compose, "ps", "-aq", service]).stdout.split()
        require(len(ids) == 1 and ids[0] in self.docker.receipt()["containers"],
                f"unverified container for {service}")
        return ids[0]

    def cli(self, *args, principal="admin", check=True):
        return self.call(["docker", "exec", "-e", "KAFKA_HEAP_OPTS=-Xmx128M", self.container("kafka"),
                          *args, "--bootstrap-server", "localhost:9092", "--command-config",
                          f"/task/creds/{principal}.properties"], check=check)

    def kafka_env(self, principal):
        return {**os.environ, "KAFKA_SECURITY_PROTOCOL": "SASL_PLAINTEXT", "KAFKA_SASL_MECHANISM": "PLAIN",
                "KAFKA_SASL_USERNAME": principal,
                "KAFKA_SASL_PASSWORD_FILE": str(self.kafka_root / "creds" / f"{principal}.password")}

    def sql(self, sql, user="fixture_admin", raw=False):
        name = {"fixture_admin": "sql_admin"}.get(user, user)
        status, body = http("clickhouse", "/", body=sql.encode(), headers={
            "X-ClickHouse-User": user, "X-ClickHouse-Key": self.passwords[name]})
        if raw:
            return status, body
        require(status == 200, f"ClickHouse HTTP {status}: {body[:1200]}")
        return [json.loads(line) for line in body.splitlines() if line]

    def ch(self, sql):
        # FORMAT settings are server-side because integer offsets must remain integers.
        return self.sql(sql + " SETTINGS output_format_json_quote_64bit_integers=0 FORMAT JSONEachRow")

    def start(self):
        kafka_root = Path("/tmp") / f"m1b-auth-ci.{secrets.token_hex(3)}"
        kafka_root.mkdir(mode=0o700)
        self.kafka_root = kafka_root
        self.call(["bash", "-c", 'source scripts/m1b_ci_kafka_auth.sh; m1b_auth_prepare "$1"', "_",
                   str(self.kafka_root)])
        source = json.loads(self.call(["docker", "compose", "-f", "docker-compose.yml", "config",
                                       "--format", "json"]).stdout)["services"]
        self.config = self.spec(source)
        self.docker.check_pristine({"obs-" + name for name in self.config["services"]}, list(PORTS.values()))
        if not self.admit("stack"):
            raise Blocked("stack resource admission denied")
        pulled = False
        for name, service in self.config["services"].items():
            image = service["image"]
            inspect = ["docker", "image", "inspect", "--format", "{{json .Config.Volumes}}", image]
            declared = self.call(inspect, check=False)
            if declared.returncode:
                require(service.get("pull_policy") != "never", f"required local image missing: {image}")
                self.call(["docker", "pull", image], timeout=180)
                pulled = True
                declared = self.call(inspect)
            volumes = service.setdefault("volumes", [])
            mounted = {mount.split(":")[1] for mount in volumes}
            for index, destination in enumerate(sorted(json.loads(declared.stdout) or {})):
                if destination not in mounted:
                    require(re.fullmatch(r"/[A-Za-z0-9_./-]+", destination) and ".." not in Path(destination).parts,
                            "invalid image volume path")
                    volume = f"{name}-image-{index}"
                    self.config["volumes"][volume] = {}
                    volumes.append(f"{volume}:{destination}")
        if pulled:
            # Staging may briefly raise the one-minute load average.
            eventually(lambda: os.getloadavg()[0] <= len(os.sched_getaffinity(0)) * 0.70,
                       "image staging load did not settle", seconds=180)
            (self.args.evidence / "stack-admission.json").rename(
                self.args.evidence / "stack-image-staging-admission.json")
            (self.args.evidence / "stack-admission-exit.json").rename(
                self.args.evidence / "stack-image-staging-admission-exit.json")
            (self.args.evidence / "stack-docker-disk.json").rename(
                self.args.evidence / "stack-image-staging-docker-disk.json")
            if not self.admit("stack"):
                raise Blocked("stack resource admission denied after image staging")
        self.compose_file.write_text(json.dumps(self.config))
        self.results["stack"] = "FAIL"
        self.call([*self.compose, "up", "-d", "--no-build", "kafka", "clickhouse", "prometheus", "grafana"],
                  timeout=600)
        for name in ("kafka", "clickhouse", "prometheus", "grafana"):
            self.container(name)
        eventually(lambda: http("clickhouse", "/ping")[0] == 200, "ClickHouse unavailable")
        schema = (ROOT / "infra/clickhouse/schema.sql").read_text()
        command = ["docker", "exec", "-i", self.container("clickhouse"), "sh", "-c",
                   'exec clickhouse-client --user "$CLICKHOUSE_USER" --multiquery']
        self.call(command, stdin=schema, timeout=60)
        self.sql("SYSTEM STOP MERGES observability.metrics")
        for name in ("processor", "reader_a", "reader_b"):
            digest = hashlib.sha256(self.passwords[name].encode()).hexdigest()
            self.sql(f"CREATE USER {name} IDENTIFIED WITH sha256_hash BY '{digest}'")
        self.sql("GRANT SELECT, INSERT ON observability.metrics TO processor")
        self.sql("GRANT INSERT ON observability.alerts TO processor")
        for table in ("metrics", "alerts"):
            self.sql(f"GRANT SELECT ON observability.{table} TO reader_a, reader_b")
            for key, tenant in TENANTS.items():
                self.sql(f"CREATE ROW POLICY {table}_{key} ON observability.{table} AS RESTRICTIVE "
                         f"FOR SELECT USING tenant_id = '{tenant}' TO reader_{key}")
            self.sql(f"CREATE ROW POLICY {table}_all ON observability.{table} FOR SELECT USING 1 TO ALL")
        eventually(lambda: self.cli("kafka-topics", "--list", check=False).returncode == 0,
                   "authenticated Kafka not ready")
        for topic in (TOPIC, "alerts.fired", "metrics.dlq"):
            self.cli("kafka-topics", "--create", "--topic", topic, "--partitions", "1", "--replication-factor", "1")
        self.call(["bash", "-c", 'source scripts/m1b_ci_kafka_auth.sh; m1b_auth_acls "$@"', "_",
                   self.container("kafka"), TOPIC, "alerts.fired", "metrics.dlq", GROUP], timeout=160)
        negatives = {}
        for principal in ("processor", "outsider"):
            result = self.call([str(self.args.bin / "kafkafixture"), BROKERS, TOPIC],
                               stdin="{}", env=self.kafka_env(principal), check=False)
            require(result.returncode and "TOPIC_AUTHORIZATION_FAILED" in result.stderr,
                    f"raw write was not explicitly denied for {principal}")
            negatives[f"{principal}_raw_write"] = self.redact(result.stderr)
        for principal in ("ingestor", "processor"):
            result = self.cli("kafka-topics", "--create", "--topic", "denied-admin", "--partitions", "1",
                              "--replication-factor", "1", principal=principal, check=False)
            require(result.returncode and "AuthorizationException" in result.stdout + result.stderr,
                    f"topic administration was not explicitly denied for {principal}")
            negatives[f"{principal}_topic_admin"] = self.redact(result.stdout + result.stderr)
        self.save("kafka-acl-negatives.json", negatives)
        empty = self.broker("empty")
        require(empty["partitions"] == [{"partition": 0, "start_offset": 0, "end_offset": 0}]
                and not decode(empty), "task topic is not empty")
        self.generation = empty["topic_uuid"]
        self.call([*self.compose, "up", "-d", "--no-build", "processor", "ingestor"], timeout=120)
        eventually(lambda: http("ingestor", "/ready")[0] == 200, "authenticated ingestor unavailable")
        self.results["stack"] = "PASS"

    def broker(self, phase):
        snapshot = json.loads(self.call([str(self.args.bin / "finalobserver"), BROKERS, TOPIC],
                                        env=self.kafka_env("admin")).stdout, object_pairs_hook=unique_object)
        self.save(f"{phase}-broker.json", snapshot)
        return snapshot

    def offset(self):
        result = self.call([str(self.args.bin / "groupoffset"), BROKERS, GROUP, TOPIC, "0", "--with-log-end"],
                           env=self.kafka_env("admin"))
        row = json.loads(result.stdout)
        require(row["group"] == GROUP and row["topic"] == TOPIC and row["partition"] == 0,
                "OffsetFetch returned an unexpected scope")
        return row

    def drained(self, end):
        def check():
            row = self.offset()
            return row["status"] == "committed" and row["offset"] == row["log_end_next_offset"] == end
        eventually(check, f"processor did not commit through offset {end}")

    def durable(self, phase):
        result = self.ch("SELECT tenant_id AS tenant, name, host, unit, tags, value, "
                         "toUnixTimestamp64Milli(ts) AS timestamp_ms, kafka_partition AS partition, "
                         "kafka_offset AS offset FROM observability.metrics ORDER BY partition, offset LIMIT 257")
        require(len(result) <= 256, "unexpected durable population")
        self.save(f"{phase}-durable.json", result)
        return result

    def capture(self, phase, end):
        self.drained(end)
        snapshot = self.broker(phase)
        offset = self.offset()
        self.save(f"{phase}-offset.json", offset)
        require(snapshot["topic_uuid"] == self.generation and len(snapshot["partitions"]) == 1
                and snapshot["partitions"][0]["end_offset"] == offset["offset"] == offset["log_end_next_offset"],
                "broker bounds and committed offset disagree")
        self.frontiers[phase] = [{"topic": TOPIC, "topic_uuid": self.generation, **snapshot["partitions"][0],
                                  "committed_next": offset["offset"]}]
        self.phases[phase] = self.durable(phase)
        summary = self.ch("SELECT count() AS count, sum(value) AS sum FROM observability.metrics FINAL "
                          "WHERE tenant_id='tenant-a'")
        expected = {"count": 11, "sum": 66} if phase == "after_new" else {"count": 10, "sum": 55}
        self.save(f"{phase}-sql-summary.json", summary)
        require(summary == [expected], "durable logical count or sum mismatch")
        return snapshot

    def ingest(self, key, value, timestamp):
        # Submit an untrusted tenant claim to exercise server-owned tenant identity.
        event = {"event_id": f"{self.project}:{key}:{value}", "schema_version": 2,
                 "tenant_id": TENANTS["b" if key == "a" else "a"], "timestamp": timestamp,
                 "value": value, "name": "replaylens.final.scalar", "host": f"host-{key}",
                 "unit": "count", "tags": {"fixture": "replaylens"}}
        status, body = http("ingestor", "/ingest", body=json.dumps(event).encode(),
                            headers={"Authorization": f"Bearer {self.tokens[key]}", "Content-Type": "application/json"})
        offer = {field: event[field] for field in ("event_id", "value", "name", "host", "unit", "tags")}
        acknowledged = status == 202 and json.loads(body).get("accepted") == 1
        offer.update(tenant=TENANTS[key], timestamp_ms=timestamp * 1000, acknowledged=acknowledged,
                     request=event, http_status=status, response=body)
        self.offers.append(offer)
        self.save("offers.json", self.offers)
        require(acknowledged, f"ingestion was not acknowledged for HTTP {status}")

    def reset(self, position, previous):
        self.call([*self.compose, "stop", "-t", "20", "processor"], timeout=35)
        require(self.offset()["offset"] == previous, "unexpected pre-reset commit")
        response = self.cli("kafka-consumer-groups", "--group", GROUP, "--topic", TOPIC,
                            "--reset-offsets", "--to-offset", str(position), "--execute")
        observed = self.offset()
        self.save(f"reset-{position}.json", {"before": previous, "cli": response.stdout, "after": observed})
        require(observed["status"] == "committed" and observed["offset"] == position
                and observed["log_end_next_offset"] == previous, "Kafka offset reset was not observed")

    def grafana(self, path, payload=None, *, as_user="grafana", org=None, auth_check=True):
        user = "admin" if as_user == "grafana" else as_user
        headers = {"Authorization": basic(user, self.passwords[as_user]), "Content-Type": "application/json"}
        if org is not None:
            headers["X-Grafana-Org-Id"] = str(org)
        status, body = http("grafana", path, body=None if payload is None else json.dumps(payload).encode(),
                            headers=headers)
        data = json.loads(body)
        if auth_check:
            require(status == 200, f"Grafana {path} returned HTTP {status}: {body[:1200]}")
            return data
        return status, data

    def provision(self):
        eventually(lambda: http("grafana", "/api/health")[0] == 200, "Grafana unavailable", seconds=120)
        self.orgs = {}
        for key in TENANTS:
            org = self.grafana("/api/orgs", {"name": TENANTS[key]})["orgId"]
            self.orgs[key] = org
            user = f"viewer_{key}"
            self.grafana("/api/admin/users", {"name": user, "email": f"{user}@example.invalid",
                                             "login": user, "password": self.passwords[user], "OrgId": org})
            self.grafana("/api/datasources", {
                "name": f"ReplayLens {key}", "uid": f"replaylens-{key}",
                "type": "grafana-clickhouse-datasource", "access": "proxy",
                "jsonData": {"host": "clickhouse", "port": 9000, "protocol": "native",
                             "username": f"reader_{key}", "defaultDatabase": "observability"},
                "secureJsonData": {"password": self.passwords[f"reader_{key}"]}}, org=org)
            identity = self.query(key, "SELECT currentUser() AS principal")
            require(rows(identity) == [{"principal": f"reader_{key}"}], "wrong datasource principal")
            self.save(f"datasource-{key}.json", identity)

    def query(self, key, sql, *, other=None, auth_check=True):
        target = other or key
        now_ms = int(time.time() * 1000)
        return self.grafana("/api/ds/query", {
            "from": str(now_ms - 86400000), "to": str(now_ms), "queries": [{
                "refId": "A", "datasource": {"uid": f"replaylens-{target}", "type": "grafana-clickhouse-datasource"},
                "rawSql": sql, "editorType": "sql", "format": 1, "queryType": "table", "maxDataPoints": 1024,
                "intervalMs": 1000}]}, as_user=f"viewer_{key}", org=self.orgs[target], auth_check=auth_check)

    def capture_dashboards(self, phase):
        measures = "count() AS count, sum(value) AS sum, avg(value) AS average, min(value) AS minimum, max(value) AS maximum"
        for key in TENANTS:
            data = {"panels": {title: self.query(key, sql) for title, sql in self.panels.items()},
                    "summary": self.query(key, f"SELECT {measures} FROM observability.metrics FINAL")}
            for grain in ("Hour", "Day"):
                data[{"Hour": "hourly", "Day": "daily"}[grain]] = self.query(
                    key, f"SELECT toStartOf{grain}(ts) AS period, count() AS count, sum(value) AS sum "
                         "FROM observability.metrics FINAL GROUP BY period ORDER BY period")
            self.dashboard[key][phase] = data
            self.save(f"{phase}-grafana-{key}.json", data)
            count, total = {"baseline": (10, 55), "replay": (10, 55), "after_new": (11, 66)}[phase]
            if key == "b":
                count, total = 1, 100
            summary = rows(data["summary"])
            require(len(summary) == 1 and summary[0].get("count") == count and summary[0].get("sum") == total,
                    "Grafana logical count or sum mismatch")

    def tenant_isolation(self):
        self.results["tenant_isolation"] = "FAIL"
        for key, other in (("a", "b"), ("b", "a")):
            sql = "SELECT count() AS count FROM observability.metrics FINAL"
            opposite = self.query(key, f"{sql} WHERE tenant_id='{TENANTS[other]}'")
            status, denied = self.query(key, sql, other=other, auth_check=False)
            direct, direct_body = self.sql(f"{sql} WHERE tenant_id='{TENANTS[other]}' FORMAT JSONEachRow",
                                           user=f"reader_{key}", raw=True)
            forbidden, forbidden_body = self.sql("SELECT count() FROM observability.metric_event_attempts_v2",
                                                 user=f"reader_{key}", raw=True)
            self.save(f"tenant-isolation-{key}.json", {"scoped_grafana": opposite, "org_http": status,
                      "org_response": denied, "direct_http": direct, "direct_response": direct_body,
                      "forbidden_http": forbidden, "forbidden_response": forbidden_body})
            require(rows(opposite) == [{"count": 0}] and status in (401, 403, 404)
                    and direct == 200 and int(json.loads(direct_body)["count"]) == 0
                    and forbidden != 200 and "ACCESS_DENIED" in forbidden_body, "tenant isolation failed")
            summary = rows(self.dashboard[key]["after_new"]["summary"])
            require(summary[0]["sum"] == (66 if key == "a" else 100), "own-tenant read incorrect")
        self.results["tenant_isolation"] = "PASS"

    def prometheus(self):
        self.results["prometheus"] = "FAIL"
        def observed(name, query, key):
            status, body = http("prometheus", "/api/v1/query?" + urlencode({"query": query}))
            if status != 200:
                return {}
            response = json.loads(body)
            self.save(f"prometheus-{name}.json", response)
            if response["status"] != "success":
                return {}
            values = response.get("data", {}).get("result", [])
            return {item["metric"][key]: float(item["value"][1]) for item in values}
        eventually(lambda: observed("up", 'up{job=~"go-ingestor|rust-processor|clickhouse"}', "job")
                   == {"go-ingestor": 1, "rust-processor": 1, "clickhouse": 1},
                   "required Prometheus targets did not scrape")
        eventually(lambda: observed("pipeline", '{__name__=~"ingestor_kafka_messages_published_total|'
                                    'processor_rows_committed_total"}', "__name__")
                   == {"ingestor_kafka_messages_published_total": 12, "processor_rows_committed_total": 12},
                   "Prometheus did not see the acknowledged and post-restart committed populations")
        self.results["prometheus"] = "PASS"

    def chaos(self, snapshot):
        self.results["chaos"] = "FAIL"
        self.reset(11, 12)
        self.config["services"]["processor"]["environment"]["PROCESSOR_FAILPOINT"] = "after_write_before_commit"
        self.compose_file.write_text(json.dumps(self.config))
        self.call([*self.compose, "up", "-d", "--no-build", "--force-recreate", "processor"])
        crashed = self.container("processor")
        state_format = "{{json .State}}"
        exit_state = {}

        def exited():
            state = json.loads(self.call(["docker", "inspect", "-f", state_format, crashed]).stdout)
            if state["Status"] != "exited":
                return False
            exit_state.update(state)
            self.save("chaos-process-exit.json", state)
            return True
        eventually(exited, "processor did not exit after the failpoint was armed")
        logs = self.call(["docker", "logs", "--tail", "200", crashed])
        capture = self.redact(logs.stdout + logs.stderr)
        (self.args.evidence / "chaos-processor.log").write_text(capture)
        fatal = {128 + signal.SIGABRT, 128 + signal.SIGSEGV}
        require(exit_state["ExitCode"] in fatal and not exit_state["OOMKilled"]
                and "failpoint after_write_before_commit triggered" in capture,
                "missing fatal failpoint exit evidence")
        held = self.offset()
        self.save("chaos-held-offset.json", held)
        require((held["status"], held["offset"], held["log_end_next_offset"]) == ("committed", 11, 12),
                "failed processor advanced the commit")
        initial = self.phases["after_new"]
        expected = Counter(json.dumps(row, sort_keys=True) for row in initial)
        last = next(row for row in initial if row["offset"] == 11)
        encoded = json.dumps(last, sort_keys=True)
        expected[encoded] += 1
        require(Counter(json.dumps(row, sort_keys=True) for row in self.durable("chaos-crash")) == expected,
                "wrong durable write at crash boundary")
        self.config["services"]["processor"]["environment"]["PROCESSOR_FAILPOINT"] = ""
        self.compose_file.write_text(json.dumps(self.config))
        self.call([*self.compose, "up", "-d", "--no-build", "--force-recreate", "processor"])
        self.drained(12)
        recovered = self.offset()
        self.save("chaos-recovered-offset.json", recovered)
        expected[encoded] += 1
        summary = self.ch("SELECT count() AS count, sum(value) AS sum FROM observability.metrics FINAL "
                          "WHERE tenant_id='tenant-a'")
        self.save("chaos-recovered-summary.json", summary)
        require(Counter(json.dumps(row, sort_keys=True) for row in self.durable("chaos-recovery")) == expected
                and self.broker("chaos-recovery") == snapshot and summary == [{"count": 11, "sum": 66}],
                "recovered broker records and durable storage do not agree")
        self.results["chaos"] = "PASS"

    def run(self):
        endpoint = os.environ.get("DOCKER_HOST") or self.call(
            ["docker", "context", "inspect", "--format", "{{.Endpoints.docker.Host}}"]).stdout.strip()
        if not endpoint.startswith("unix:///") or not Path(endpoint.removeprefix("unix://")).is_socket():
            raise Blocked("acceptance requires a visible, local Docker daemon")
        self.panels = {}
        for file in ("historical", "cardinality"):
            dashboard = json.loads((ROOT / f"infra/grafana/dashboards/{file}.json").read_text())
            for panel in dashboard["panels"]:
                for target in panel.get("targets", []):
                    sql = target.get("rawSql")
                    if sql and "system.parts" not in sql:
                        require(re.search(r"observability\.(metrics|alerts)\s+FINAL\b", sql),
                                f"dashboard requires replay-safe SQL: {panel['title']}")
                        self.panels[panel["title"]] = sql
        self.save("panel-sql.json", self.panels)
        self.save("source.json", {"revision": self.call(["git", "rev-parse", "HEAD"]).stdout.strip(),
                  "project": self.project, "start_epoch": time.time(), "environment": os.uname().release,
                  "processor_image": self.call(["docker", "image", "inspect", self.args.processor_image,
                                                "--format", "{{.Id}}"]).stdout.strip(),
                  "sha256": {path.name: hashlib.sha256(path.read_bytes()).hexdigest() for path in (
                      Path(__file__), *(self.args.bin / name for name in
                              ("ingestor", "finalobserver", "groupoffset", "kafkafixture")))}})
        chaos_allowed = self.admit("chaos")
        if not chaos_allowed:
            self.results["chaos"] = "BLOCKED"
        self.start()
        self.results["integration"] = "FAIL"
        self.results["authenticated_ingestion"] = "FAIL"
        unauthorized, _ = http("ingestor", "/ingest", body=b"{}", headers={"Content-Type": "application/json"})
        self.save("unauthenticated-http.json", unauthorized)
        require(unauthorized == 401, "unauthenticated request was not denied")
        self.results["grafana"] = "FAIL"
        grafana_ready = self.observe("grafana-provision", self.provision)
        timestamp = int(time.time())
        self.results["baseline"] = "FAIL"
        for value in range(1, 11):
            self.ingest("a", value, timestamp)
        self.ingest("b", 100, timestamp)
        baseline = self.capture("baseline", 11)
        if grafana_ready:
            self.observe("grafana-baseline", self.capture_dashboards, "baseline")
        self.results["baseline"] = "PASS"
        self.results["offset_reset"] = "FAIL"
        self.reset(0, 11)
        self.results["offset_reset"] = "PASS"
        self.results["replay"] = "FAIL"
        self.call([*self.compose, "start", "processor"])
        require(self.capture("replay", 11) == baseline, "broker records changed during replay")
        if grafana_ready:
            self.observe("grafana-replay", self.capture_dashboards, "replay")
        self.results["replay"] = "PASS"
        self.results["after_new"] = "FAIL"
        self.ingest("a", 11, timestamp)
        snapshot = self.capture("after_new", 12)
        if grafana_ready:
            self.observe("grafana-after_new", self.capture_dashboards, "after_new")
        require(snapshot["records"][:-1] == baseline["records"], "baseline Kafka bytes changed")
        self.results["reconciliation"] = "FAIL"
        by_id = {row["event_id"]: row["tenant"] for row in self.offers}
        boundary = {}
        for record in snapshot["records"]:
            payload = json.loads(base64.b64decode(record["payload_base64"]))
            headers = {base64.b64decode(row["key_base64"]): base64.b64decode(row["value_base64"])
                       for row in record["headers"]}
            require(headers.get(b"source_topic_generation") == self.generation.encode(),
                    "broker generation header differs from independently observed topic ID")
            require(payload["event_id"] not in boundary, "duplicate broker event ID")
            boundary[payload["event_id"]] = payload["tenant_id"]
        require(by_id == boundary, "broker event IDs and acknowledged tenant identities differ")
        self.results["authenticated_ingestion"] = "PASS"
        assertions = reconcile(self.offers, decode(snapshot), self.phases["baseline"], self.phases["replay"],
                               self.phases["after_new"], self.frontiers, topic=TOPIC, topic_uuid=self.generation,
                               tenant_a=TENANTS["a"], tenant_b=TENANTS["b"])
        self.save("membership-assertions.json", assertions)
        self.results["reconciliation"] = "PASS"
        self.results["after_new"] = "PASS"
        self.observe("prometheus", self.prometheus)
        if grafana_ready:
            if self.observe("grafana-assertions", self.verify_dashboards):
                self.results["grafana"] = "PASS"
            self.observe("tenant-isolation", self.tenant_isolation)
        self.results["integration"] = "PASS"
        if chaos_allowed:
            self.chaos(snapshot)

    def verify_dashboards(self):
        self.save("grafana-assertions.json", verify(self.dashboard["a"], self.dashboard["b"]))

    def observe(self, name, action, *args):
        try:
            action(*args)
        except (OSError, ValueError, RuntimeError, KeyError, subprocess.TimeoutExpired) as error:
            if isinstance(error, InterruptedError):
                raise
            self.save(f"{name}-error.json", {"error": self.redact(str(error))})
            return False
        return True

    def cleanup(self):
        if self.docker.pristine:
            self.results["cleanup"] = "FAIL"
            try:
                for identity in self.docker.receipt()["containers"]:
                    details = json.loads(self.call(["docker", "inspect", "-f",
                                                    "{{json .Name}}", identity]).stdout)
                    state = json.loads(self.call(["docker", "inspect", "-f", "{{json .State}}", identity]).stdout)
                    limits = self.call(["docker", "inspect", "-f", "{{.HostConfig.Memory}} "
                                        "{{.HostConfig.MemorySwap}} {{.HostConfig.PidsLimit}} "
                                        "{{.HostConfig.NanoCpus}}", identity]).stdout.split()
                    pid = state["Pid"]
                    metrics = {}
                    if pid > 0:
                        paths = Path(f"/proc/{pid}/cgroup").read_text().splitlines()
                        relative = next((line[3:].lstrip("/") for line in paths if line.startswith("0::")), None)
                        if relative:
                            for metric in ("memory.peak", "memory.events", "memory.swap.peak"):
                                item = Path("/sys/fs/cgroup") / relative / metric
                                if item.is_file():
                                    metrics[metric] = item.read_text()
                    self.save(f"container-{identity[:12]}.json", {
                        "id": identity, "name": details, "state": state, "cgroup": metrics,
                        "limits": dict(zip(("memory_bytes", "memory_plus_swap_bytes", "pids", "nano_cpus"),
                                           map(int, limits)))})
                    logs = self.call(["docker", "logs", "--tail", "200", identity], timeout=10, check=False)
                    (self.args.evidence / f"container-{identity[:12]}.log").write_text(
                        self.redact(logs.stdout + logs.stderr))
            finally:
                self.save("cleanup.json", self.docker.cleanup())
                self.results["cleanup"] = "PASS"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin", type=Path, required=True)
    parser.add_argument("--processor-image", required=True)
    parser.add_argument("--plugin-dir", type=Path, help="preinstalled signed ClickHouse plugin")
    parser.add_argument("--evidence", type=Path, required=True)
    args = parser.parse_args()
    args.bin = args.bin.resolve()
    args.evidence = args.evidence.resolve()
    os.umask(0o077)
    args.evidence.mkdir(parents=True, exist_ok=False)

    def terminate(signum, _):
        raise InterruptedError(f"received signal {signum}")

    signal.signal(signal.SIGTERM, terminate)
    with tempfile.TemporaryDirectory(prefix="replaylens-final-") as directory:
        fixture = Fixture(args, Path(directory))
        code = 0
        try:
            fixture.run()
        except Blocked as error:
            fixture.results["stack"] = "BLOCKED"
            fixture.save("error.json", {"error": str(error)})
            code = 2
        except (Exception, KeyboardInterrupt) as error:
            fixture.save("error.json", {"error": fixture.redact(str(error)) or type(error).__name__})
            code = 1
        finally:
            try:
                fixture.cleanup()
            except Exception as error:
                fixture.save("cleanup-error.json", {"error": fixture.redact(str(error))})
                code = 1
            finally:
                if fixture.kafka_root and fixture.kafka_root.exists():
                    shutil.rmtree(fixture.kafka_root)
            fixture.save("results.json", fixture.results)
            print(json.dumps(fixture.results, sort_keys=True))
        if code or "FAIL" in fixture.results.values():
            return code or 1
        return 0 if all(status == "PASS" for status in fixture.results.values()) else 2


if __name__ == "__main__":
    raise SystemExit(main())
