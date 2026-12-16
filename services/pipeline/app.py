"""Pipeline lakehouse: Kafka CDC -> Bronze -> Silver -> contract -> Gold -> publish (Delta trên MinIO),
và tài liệu -> Bronze -> Silver -> contract -> embed (LiteLLM alias `embed`) -> Qdrant.

Mọi bước idempotent; trạng thái chỉ nằm trong Delta/MinIO (+ serving.account_features khi publish).
Airflow chỉ gọi HTTP từng bước; dữ liệu không đi qua Airflow.
"""
import hashlib
import hmac
import json
import os
import re
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import httpx
import psycopg
import pyarrow as pa
import yaml
from confluent_kafka import Consumer, KafkaException, TopicPartition
from deltalake import DeltaTable, write_deltalake
from deltalake.exceptions import TableNotFoundError
from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.responses import JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, generate_latest
from pyarrow import fs as pafs

E = os.environ
BUCKET = "lake"
S3_HOST = E["S3_ENDPOINT"].split("://", 1)[1]
SO = {  # storage options cho delta-rs
    "AWS_ENDPOINT_URL": E["S3_ENDPOINT"], "AWS_ACCESS_KEY_ID": E["S3_ACCESS_KEY"],
    "AWS_SECRET_ACCESS_KEY": E["S3_SECRET_KEY"], "AWS_REGION": "us-east-1",
    "AWS_ALLOW_HTTP": "true", "AWS_S3_ALLOW_UNSAFE_RENAME": "true",  # một writer duy nhất (khóa trong tiến trình)
}
S3 = pafs.S3FileSystem(access_key=E["S3_ACCESS_KEY"], secret_key=E["S3_SECRET_KEY"],
                       endpoint_override=S3_HOST, scheme="http", region="us-east-1")
CONTRACT_DIR = Path(E.get("CONTRACT_DIR", "/app/contracts"))
DOC_DIR = Path(E.get("DOC_DIR", "/app/documents"))
QDRANT = E["QDRANT_URL"]
COLLECTION = "docs"
ROLE_RANK = {"viewer": 0, "analyst": 1, "admin": 2}

# topic -> (bảng Silver, tiền tố id)
TOPICS = {"vin.crm.accounts": ("accounts", "C"), "vin.erp.orders": ("orders", "O"),
          "vin.erp.credit_requests": ("credit_requests", "R")}
SILVER = {"accounts": """
    SELECT json_extract_string(after_json, '$.id') AS id,
           json_extract_string(after_json, '$.display_name') AS display_name,
           json_extract_string(after_json, '$.region') AS region,
           json_extract_string(after_json, '$.segment') AS segment,
           json_extract_string(after_json, '$.status') AS status,
           CAST(json_extract(after_json, '$.credit_vnd') AS BIGINT) AS credit_vnd,
           json_extract_string(after_json, '$.updated_at') AS updated_at""",
          "orders": """
    SELECT json_extract_string(after_json, '$.id') AS id,
           json_extract_string(after_json, '$.account_id') AS account_id,
           CAST(json_extract(after_json, '$.amount_vnd') AS BIGINT) AS amount_vnd,
           json_extract_string(after_json, '$.status') AS status,
           json_extract_string(after_json, '$.updated_at') AS updated_at""",
          "credit_requests": """
    SELECT json_extract_string(after_json, '$.id') AS id,
           json_extract_string(after_json, '$.account_id') AS account_id,
           CAST(json_extract(after_json, '$.requested_vnd') AS BIGINT) AS requested_vnd,
           json_extract_string(after_json, '$.reason') AS reason,
           json_extract_string(after_json, '$.status') AS status,
           json_extract_string(after_json, '$.idempotency_key') AS idempotency_key,
           json_extract_string(after_json, '$.requested_by') AS requested_by,
           json_extract_string(after_json, '$.approved_by') AS approved_by,
           json_extract_string(after_json, '$.updated_at') AS updated_at"""}

BRONZE_SCHEMA = pa.schema([("topic", pa.string()), ("offset_id", pa.int64()), ("key_id", pa.string()),
                           ("op", pa.string()), ("after_json", pa.string()), ("source_ms", pa.int64()),
                           ("ingested_at", pa.timestamp("us", tz="UTC"))])
QUAR_SCHEMA = pa.schema([("topic", pa.string()), ("offset_id", pa.int64()), ("raw_key", pa.string()),
                         ("raw_value", pa.string()), ("reason", pa.string()),
                         ("ingested_at", pa.timestamp("us", tz="UTC"))])
DOCS_BRONZE_SCHEMA = pa.schema([("seq", pa.int64()), ("doc_id", pa.string()), ("revision", pa.string()),
                                ("op", pa.string()), ("doc_json", pa.string()),
                                ("ingested_at", pa.timestamp("us", tz="UTC"))])

# ---------------- metrics ----------------
STEPS = Counter("day28_pipeline_steps_total", "Số lần chạy bước pipeline", ["step", "outcome"])
GOLD_VERSION = Gauge("day28_pipeline_gold_version", "Phiên bản Gold account_facts đã công bố")
PUBLISHED = Gauge("day28_pipeline_published_seconds", "Unix time lần publish gần nhất")
CDC_DELAY = Gauge("day28_pipeline_cdc_delay_seconds", "Độ trễ CDC (nguồn -> bronze) của lô gần nhất")
LAST_OK = Gauge("day28_pipeline_last_ok_timestamp", "Unix time lần chạy ok gần nhất", ["step"])
VIOLATIONS = Counter("day28_pipeline_contract_violations_total", "Số dòng vi phạm contract", ["dataset", "check"])
QUARANTINED = Counter("day28_pipeline_quarantine_total", "Số bản ghi đưa vào quarantine", ["source"])
ROWS = Gauge("day28_pipeline_table_rows", "Số dòng bảng Delta sau bước ghi", ["table"])

CDC_LOCK, DOCS_LOCK = threading.Lock(), threading.Lock()
_cache: dict = {}


# ---------------- storage helpers ----------------
def now() -> datetime:
    return datetime.now(timezone.utc)


def uri(path: str) -> str:
    return f"s3://{BUCKET}/{path}"


def delta_version(path: str):
    try:
        return DeltaTable(uri(path), storage_options=SO).version()
    except TableNotFoundError:
        return None


def read_delta(path: str, version=None):
    try:
        if version is not None and (path, version) in _cache:
            return _cache[(path, version)]
        dt = DeltaTable(uri(path), storage_options=SO, version=version)
        t = dt.to_pyarrow_table()
        _cache[(path, dt.version())] = t
        return t
    except TableNotFoundError:
        return None


def write_delta(path: str, table: pa.Table, mode: str) -> int:
    write_deltalake(uri(path), table, mode=mode, storage_options=SO,
                    schema_mode="overwrite" if mode == "overwrite" else None)
    ROWS.labels(path).set(table.num_rows if mode == "overwrite" else (read_delta(path) or table).num_rows)
    return delta_version(path)


def put_json(path: str, obj) -> None:
    with S3.open_output_stream(f"{BUCKET}/{path}") as f:
        f.write(json.dumps(obj, ensure_ascii=False, indent=1, default=str).encode())


def get_json(path: str):
    try:
        with S3.open_input_stream(f"{BUCKET}/{path}") as f:
            return json.loads(f.read())
    except (FileNotFoundError, OSError):
        return None


def rows_of(con, sql: str) -> list[dict]:
    cur = con.execute(sql)
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, r)) for r in cur.fetchall()]


# ---------------- lineage + khung chạy bước ----------------
class ContractViolation(Exception):
    def __init__(self, failed):
        super().__init__("contract violated")
        self.failed = failed


def lineage(step, run_id, event, inputs, outputs, rows=None, error=None):
    t = now()
    facets = {"airflow": {"_producer": "vin-day28/pipeline", "airflow_run_id": run_id}}
    if error:
        facets["errorMessage"] = {"_producer": "vin-day28/pipeline", "message": error[:500],
                                  "programmingLanguage": "python"}
    ev = {
        "eventType": event, "eventTime": t.isoformat(), "producer": "https://github.com/vin-day28/pipeline",
        "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json#/definitions/RunEvent",
        "run": {"runId": str(uuid.uuid5(uuid.NAMESPACE_URL, f"{run_id}:{step}")), "facets": facets},
        "job": {"namespace": "vin-day28", "name": f"pipeline.{step}"},
        "inputs": [{"namespace": f"s3://{BUCKET}", "name": i} for i in inputs],
        "outputs": [{"namespace": f"s3://{BUCKET}", "name": o,
                     **({"outputFacets": {"outputStatistics": {"_producer": "vin-day28/pipeline", "rowCount": rows}}}
                        if rows is not None and event == "COMPLETE" else {})} for o in outputs],
    }
    put_json(f"lineage/{t:%Y%m%d}/{t:%H%M%S%f}-{step}-{event}.json", ev)


def run_step(step, run_id, inputs, outputs, lock, fn):
    if not lock.acquire(timeout=120):
        raise HTTPException(409, f"bước {step} đang chạy ở lượt khác")
    try:
        lineage(step, run_id, "START", inputs, outputs)
        try:
            res = fn()
        except ContractViolation as e:
            lineage(step, run_id, "FAIL", inputs, outputs, error=json.dumps(e.failed, ensure_ascii=False))
            STEPS.labels(step, "contract_failed").inc()
            return JSONResponse(status_code=422, content={"message": f"contract vi phạm ở bước {step}",
                                                          "failed": e.failed, "changed": False})
        except HTTPException as e:
            lineage(step, run_id, "FAIL", inputs, outputs, error=str(e.detail))
            STEPS.labels(step, "refused").inc()
            raise
        except Exception as e:
            lineage(step, run_id, "FAIL", inputs, outputs, error=repr(e))
            STEPS.labels(step, "error").inc()
            raise
        lineage(step, run_id, "COMPLETE", inputs, outputs, rows=res.get("rows"))
        STEPS.labels(step, "ok").inc()
        LAST_OK.labels(step).set(time.time())
        return res
    finally:
        lock.release()


# ---------------- CDC steps ----------------
def step_bronze(replay: bool):
    done: dict[str, int] = {}
    for path in ("bronze/cdc", "quarantine/cdc"):
        t = read_delta(path)
        if t is not None and t.num_rows:
            for topic, mx in duckdb.sql("SELECT topic, max(offset_id) FROM t GROUP BY 1").fetchall():
                done[topic] = max(done.get(topic, -1), mx)

    consumer = Consumer({"bootstrap.servers": E["KAFKA_BOOTSTRAP"], "group.id": "pipeline-bronze",
                         "enable.auto.commit": False, "enable.partition.eof": False})
    good, bad, targets, assign = [], [], {}, []
    try:
        for topic in TOPICS:
            try:
                lo, hi = consumer.get_watermark_offsets(TopicPartition(topic, 0), timeout=10)
            except KafkaException:
                continue  # topic chưa có
            start = max(lo, 0 if replay else done.get(topic, -1) + 1)
            if start < hi:
                assign.append(TopicPartition(topic, 0, start))
                targets[topic] = hi
        consumer.assign(assign)
        reached: dict[str, int] = {}
        deadline = time.time() + 30
        while targets and any(reached.get(t, -1) < hi - 1 for t, hi in targets.items()) and time.time() < deadline:
            msg = consumer.poll(1.0)
            if msg is None or msg.error():
                continue
            topic, off = msg.topic(), msg.offset()
            reached[topic] = off
            if off <= done.get(topic, -1) or off >= targets[topic]:
                continue  # replay: đã có trong bronze -> bỏ qua, không trùng
            ts = now()
            raw_key, raw_val = msg.key(), msg.value()
            try:
                key_id = json.loads(raw_key)["id"] if raw_key else None
                prefix = TOPICS[topic][1]
                if not (isinstance(key_id, str) and re.fullmatch(rf"{prefix}-\d+", key_id)):
                    raise ValueError(f"key id sai dạng {prefix}-<số>: {key_id!r}")
                if raw_val is None:  # tombstone sau delete: giữ để đánh dấu offset, Silver bỏ qua
                    good.append((topic, off, key_id, "t", None, None, ts))
                    continue
                v = json.loads(raw_val)
                op, after = v.get("op"), v.get("after")
                if op not in ("c", "u", "d", "r"):
                    raise ValueError(f"op không hợp lệ: {op!r}")
                if op != "d" and (not isinstance(after, dict) or after.get("id") != key_id):
                    raise ValueError("after thiếu hoặc id không khớp key")
                good.append((topic, off, key_id, op,
                             json.dumps(after, ensure_ascii=False, sort_keys=True) if after else None,
                             (v.get("source") or {}).get("ts_ms"), ts))
            except (ValueError, KeyError, TypeError) as e:
                bad.append((topic, off, (raw_key or b"").decode(errors="replace")[:500],
                            (raw_val or b"").decode(errors="replace")[:2000], str(e), ts))
    finally:
        consumer.close()

    def table(rows, schema):
        return pa.Table.from_pylist([dict(zip(schema.names, r)) for r in rows], schema=schema)

    if good:
        write_delta("bronze/cdc", table(good, BRONZE_SCHEMA), "append")
        live = [r[5] for r in good if r[3] in ("c", "u", "d") and r[5]]
        if live:
            CDC_DELAY.set(max(0.0, time.time() - max(live) / 1000))
    if bad:
        write_delta("quarantine/cdc", table(bad, QUAR_SCHEMA), "append")
        QUARANTINED.labels("cdc_envelope").inc(len(bad))
    # Bronze đi trước phần đã publish (lượt trước lỗi giữa chừng hoặc contract rớt) -> chạy tiếp để thử lại,
    # tránh kẹt khi không còn sự kiện mới nào kích hoạt DAG
    behind = (get_json("state/cdc_published.json") or {}).get("bronze_version") != delta_version("bronze/cdc")
    return {"changed": bool(good) or behind, "rows": len(good), "quarantined": len(bad),
            "catching_up": behind and not good, "replay": replay,
            "bronze_rows": (read_delta("bronze/cdc") or pa.table({})).num_rows}


def step_silver():
    bv = delta_version("bronze/cdc")
    bronze = read_delta("bronze/cdc", bv)
    if bronze is None:
        raise HTTPException(409, "chưa có bronze/cdc")
    put_json("state/silver.json", {"bronze_version": bv})
    con = duckdb.connect()
    con.register("bronze", bronze)
    out, total = {}, 0
    for topic, (name, _) in TOPICS.items():
        latest = f"""FROM (SELECT *, row_number() OVER (PARTITION BY key_id ORDER BY offset_id DESC) rn
                          FROM bronze WHERE topic = '{topic}' AND op <> 't')
                     WHERE rn = 1 AND op IN ('c', 'u', 'r')"""
        t = con.sql(f"{SILVER[name]} {latest} ORDER BY id").to_arrow_table()
        out[name] = write_delta(f"silver/{name}", t, "overwrite")
        total += t.num_rows
    return {"changed": True, "rows": total, "silver_versions": out}


def run_contract(contract_file: str, tables: dict[str, str], report_name: str, run_id: str):
    spec = yaml.safe_load((CONTRACT_DIR / contract_file).read_text(encoding="utf-8"))
    con = duckdb.connect()
    versions = {}
    for name, path in tables.items():
        t = read_delta(path)
        if t is None:
            raise HTTPException(409, f"chưa có {path}")
        con.register(name, t)
        versions[name] = delta_version(path)
    checks, failed = [], []
    for ds in spec["schema"]:
        for q in ds["quality"]:
            rows = rows_of(con, q["query"])
            checks.append({"dataset": ds["name"], "check": q["name"], "violations": len(rows)})
            if len(rows) != q.get("mustBe", 0):
                failed.append({"dataset": ds["name"], "check": q["name"], "description": q.get("description"),
                               "violations": len(rows), "sample": rows[:20]})
                VIOLATIONS.labels(ds["name"], q["name"]).inc(len(rows))
    t = now()
    report = {"contract": spec["id"], "contract_version": spec["version"], "run_id": run_id,
              "checked_at": t.isoformat(), "silver_versions": versions, "ok": not failed,
              "checks": checks, "failed": failed}
    put_json(f"contracts/{t:%Y%m%d}/{t:%H%M%S%f}-{report_name}.json", report)
    put_json(f"contracts/{report_name}-latest.json" if report_name != "silver" else "contracts/latest.json", report)
    if failed:
        put_json(f"quarantine/{report_name}/{t:%Y%m%d}/{t:%H%M%S%f}.json",
                 {"run_id": run_id, "contract": spec["id"], "silver_versions": versions, "failed": failed})
        QUARANTINED.labels(f"{report_name}_contract").inc(sum(f["violations"] for f in failed))
        raise ContractViolation([{k: f[k] for k in ("dataset", "check", "violations")} for f in failed])
    return {"ok": True, "changed": True, "checks": len(checks), "rows": len(checks)}


def require_contract_ok(report_path: str, tables: dict[str, str]):
    rep = get_json(report_path)
    cur = {n: delta_version(p) for n, p in tables.items()}
    if not rep or not rep.get("ok") or rep.get("silver_versions") != cur:
        raise HTTPException(409, "contract chưa đạt cho phiên bản Silver hiện tại -> không ghi tiếp")


SILVER_TABLES = {n: f"silver/{n}" for n in ("accounts", "orders", "credit_requests")}


def step_gold():
    require_contract_ok("contracts/latest.json", SILVER_TABLES)
    con = duckdb.connect()
    for n, p in SILVER_TABLES.items():
        con.register(n, read_delta(p))
    # confirmed_total_vnd = tổng amount_vnd của đơn 'confirmed' + 'paid' (đơn đã thanh toán là đơn đã xác nhận)
    facts = con.sql("""
        SELECT a.id AS account_id, a.display_name, a.region, a.segment, a.status, a.credit_vnd,
               CAST(coalesce(o.n, 0) AS INTEGER) AS confirmed_orders,
               CAST(coalesce(o.total, 0) AS BIGINT) AS confirmed_total_vnd,
               CAST(coalesce(r.n, 0) AS INTEGER) AS open_requests
        FROM accounts a
        LEFT JOIN (SELECT account_id, count(*) n, sum(amount_vnd) total FROM orders
                   WHERE status IN ('confirmed', 'paid') GROUP BY 1) o ON o.account_id = a.id
        LEFT JOIN (SELECT account_id, count(*) n FROM credit_requests WHERE status = 'submitted' GROUP BY 1) r
               ON r.account_id = a.id
        ORDER BY a.id""").to_arrow_table()
    con.register("account_facts", facts)
    regions = con.sql("""
        SELECT region, CAST(count(*) AS INTEGER) AS accounts, CAST(sum(credit_vnd) AS BIGINT) AS total_credit_vnd,
               CAST(sum(confirmed_orders) AS INTEGER) AS confirmed_orders,
               CAST(sum(confirmed_total_vnd) AS BIGINT) AS confirmed_total_vnd,
               CAST(sum(open_requests) AS INTEGER) AS open_requests
        FROM account_facts GROUP BY region ORDER BY region""").to_arrow_table()
    changed = False
    for path, t in (("gold/account_facts", facts), ("gold/region_summary", regions)):
        old = read_delta(path)
        if old is None or not old.equals(t):  # dữ liệu y hệt -> không tạo version mới (replay không đổi Gold)
            write_delta(path, t, "overwrite")
            changed = True
    return {"changed": changed, "rows": facts.num_rows, "gold_version": delta_version("gold/account_facts")}


def step_publish(run_id: str):
    v, rv = delta_version("gold/account_facts"), delta_version("gold/region_summary")
    if v is None:
        raise HTTPException(409, "chưa có Gold")
    man = get_json("manifests/latest.json") or {}
    covered = get_json("state/silver.json") or {}  # version Bronze mà Silver/Gold hiện tại đã xử lý
    if man.get("gold_version") == v and man.get("region_summary_version") == rv:
        put_json("state/cdc_published.json", covered)
        return {"changed": False, "rows": 0, "gold_version": v}
    facts = read_delta("gold/account_facts", v).to_pylist()
    t = now()
    cols = ["account_id", "display_name", "region", "segment", "credit_vnd", "confirmed_orders",
            "confirmed_total_vnd", "open_requests"]
    with psycopg.connect(E["SERVING_DSN"]) as conn, conn.transaction():  # một transaction
        conn.cursor().executemany(
            f"""INSERT INTO serving.account_features ({', '.join(cols)}, gold_version, published_at)
                VALUES ({', '.join(['%s'] * len(cols))}, %s, %s)
                ON CONFLICT (account_id) DO UPDATE SET """ +
            ", ".join(f"{c} = EXCLUDED.{c}" for c in cols[1:] + ["gold_version", "published_at"]),
            [[r[c] for c in cols] + [v, t] for r in facts])
        conn.execute("DELETE FROM serving.account_features WHERE NOT (account_id = ANY(%s))",
                     ([r["account_id"] for r in facts],))
    man = {"gold_version": v, "region_summary_version": rv, "published_at": t.isoformat(),
           "cdc_delay_seconds": round(CDC_DELAY._value.get(), 3), "accounts": len(facts), "run_id": run_id,
           "silver_versions": (get_json("contracts/latest.json") or {}).get("silver_versions")}
    put_json("manifests/latest.json", man)
    put_json("state/cdc_published.json", covered)
    GOLD_VERSION.set(v)
    PUBLISHED.set(t.timestamp())
    return {"changed": True, "rows": len(facts), **man}


# ---------------- docs steps ----------------
def load_source_docs() -> list[dict]:
    docs = []
    for f in sorted(DOC_DIR.glob("*.json")):
        data = json.loads(f.read_text(encoding="utf-8"))
        docs.extend(data if isinstance(data, list) else [data])
    return docs


def latest_docs(bronze: pa.Table | None) -> dict[str, dict]:
    if bronze is None or not bronze.num_rows:
        return {}
    rows = duckdb.sql("""SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY doc_id ORDER BY seq DESC) rn
                         FROM bronze) WHERE rn = 1""").fetchall()
    cols = bronze.schema.names + ["rn"]
    return {r[1]: dict(zip(cols, r)) for r in rows}


def step_docs_bronze():
    bronze = read_delta("bronze/documents")
    latest = latest_docs(bronze)
    seq = max((d["seq"] for d in latest.values()), default=0)  # seq lớn nhất toàn bảng = lớn nhất trong các bản mới nhất
    src, rows, ts = load_source_docs(), [], now()
    seen = set()
    for d in src:
        doc_id = str(d.get("id"))
        seen.add(doc_id)
        body = json.dumps(d, ensure_ascii=False, sort_keys=True)
        rev = hashlib.sha256(body.encode()).hexdigest()[:16]
        cur = latest.get(doc_id)
        if not cur or cur["op"] == "d" or cur["revision"] != rev:
            seq += 1
            rows.append({"seq": seq, "doc_id": doc_id, "revision": rev, "op": "u", "doc_json": body, "ingested_at": ts})
    for doc_id, cur in latest.items():
        if doc_id not in seen and cur["op"] != "d":  # tài liệu bị gỡ khỏi nguồn -> bản ghi xóa
            seq += 1
            rows.append({"seq": seq, "doc_id": doc_id, "revision": cur["revision"], "op": "d", "doc_json": None,
                         "ingested_at": ts})
    if rows:
        write_delta("bronze/documents", pa.Table.from_pylist(rows, schema=DOCS_BRONZE_SCHEMA), "append")
    # Bronze tài liệu đi trước phần đã embed (lượt trước lỗi/contract rớt) -> chạy tiếp để thử lại
    behind = (get_json("state/docs_embedded.json") or {}).get("bronze_version") != delta_version("bronze/documents")
    return {"changed": bool(rows) or behind, "rows": len(rows), "source_docs": len(src),
            "catching_up": behind and not rows}


def step_docs_silver():
    bv = delta_version("bronze/documents")
    latest = latest_docs(read_delta("bronze/documents", bv))
    put_json("state/docs_silver.json", {"bronze_version": bv})
    out = []
    for doc_id, cur in sorted(latest.items()):
        if cur["op"] == "d":
            continue
        d = json.loads(cur["doc_json"])
        out.append({"id": doc_id, "title": d.get("title"), "category": d.get("category"),
                    "min_role": d.get("min_role"), "content": d.get("content"), "revision": cur["revision"]})
    schema = pa.schema([(c, pa.string()) for c in ("id", "title", "category", "min_role", "content", "revision")])
    v = write_delta("silver/documents", pa.Table.from_pylist(out, schema=schema), "overwrite")
    return {"changed": True, "rows": len(out), "silver_version": v}


def qdrant(method: str, path: str, **kw):
    r = httpx.request(method, f"{QDRANT}{path}", headers={"api-key": E["QDRANT_API_KEY"]}, timeout=30, **kw)
    return r


def point_id(doc_id: str) -> int:
    return int(hashlib.sha256(doc_id.encode()).hexdigest()[:15], 16)


def embed(texts: list[str]) -> list[list[float]]:
    out = []
    for i in range(0, len(texts), 16):  # theo lô 16
        r = httpx.post(f"{E['LITELLM_URL']}/v1/embeddings", timeout=60,
                       headers={"Authorization": f"Bearer {E['LITELLM_KEY_PIPELINE']}"},
                       json={"model": "embed", "input": texts[i:i + 16]})
        r.raise_for_status()
        vecs = [d["embedding"] for d in sorted(r.json()["data"], key=lambda d: d["index"])]
        if any(len(v) != 384 for v in vecs):
            raise RuntimeError(f"embedding sai số chiều: {[len(v) for v in vecs]}, cần 384")
        out.extend(vecs)
    return out


def step_docs_embed():
    require_contract_ok("contracts/documents-latest.json", {"documents": "silver/documents"})
    docs = read_delta("silver/documents").to_pylist()
    if qdrant("GET", f"/collections/{COLLECTION}").status_code == 404:
        qdrant("PUT", f"/collections/{COLLECTION}",
               json={"vectors": {"size": 384, "distance": "Cosine"}}).raise_for_status()
        for field in ("doc_id", "category", "min_role"):
            qdrant("PUT", f"/collections/{COLLECTION}/index",
                   json={"field_name": field, "field_schema": "keyword"}).raise_for_status()
    have = {}
    offset = None
    while True:  # các point hiện có: doc_id -> revision
        body = {"limit": 256, "with_payload": ["doc_id", "revision"], "with_vector": False}
        if offset is not None:
            body["offset"] = offset
        res = qdrant("POST", f"/collections/{COLLECTION}/points/scroll", json=body).json()["result"]
        have.update({p["payload"]["doc_id"]: p["payload"].get("revision") for p in res["points"]})
        offset = res.get("next_page_offset")
        if offset is None:
            break
    todo = [d for d in docs if have.get(d["id"]) != d["revision"]]
    if todo:
        vecs = embed([f"{d['title']}\n{d['content']}" for d in todo])
        points = [{"id": point_id(d["id"]), "vector": v,
                   "payload": {"doc_id": d["id"], **{k: d[k] for k in ("title", "category", "min_role", "content",
                                                                         "revision")},
                               "min_role_rank": ROLE_RANK[d["min_role"]]}} for d, v in zip(todo, vecs)]
        qdrant("PUT", f"/collections/{COLLECTION}/points?wait=true", json={"points": points}).raise_for_status()
    gone = [i for i in have if i not in {d["id"] for d in docs}]
    if gone:
        qdrant("POST", f"/collections/{COLLECTION}/points/delete?wait=true",
               json={"filter": {"must": [{"key": "doc_id", "match": {"any": gone}}]}}).raise_for_status()
    count = qdrant("POST", f"/collections/{COLLECTION}/points/count", json={"exact": True}).json()["result"]["count"]
    put_json("state/docs_embedded.json", get_json("state/docs_silver.json") or {})
    return {"changed": bool(todo or gone), "rows": count, "embedded": len(todo), "deleted": len(gone), "points": count}


# ---------------- API ----------------
app = FastAPI(title="vin-day28 pipeline")


def auth(authorization: str = Header(default="")):
    if not hmac.compare_digest(authorization, f"Bearer {E['PIPELINE_TOKEN']}"):
        raise HTTPException(401, "cần bearer PIPELINE_TOKEN")


STEP_DEFS = {
    "bronze": (CDC_LOCK, ["kafka:vin.*"], ["bronze/cdc", "quarantine/cdc"]),
    "silver": (CDC_LOCK, ["bronze/cdc"], [f"silver/{n}" for n in SILVER_TABLES]),
    "contract": (CDC_LOCK, [f"silver/{n}" for n in SILVER_TABLES], ["contracts", "quarantine/silver"]),
    "gold": (CDC_LOCK, [f"silver/{n}" for n in SILVER_TABLES], ["gold/account_facts", "gold/region_summary"]),
    "publish": (CDC_LOCK, ["gold/account_facts", "gold/region_summary"],
                ["manifests/latest.json", "postgres:serving.account_features"]),
    "docs_bronze": (DOCS_LOCK, ["file:documents/*.json"], ["bronze/documents"]),
    "docs_silver": (DOCS_LOCK, ["bronze/documents"], ["silver/documents"]),
    "docs_contract": (DOCS_LOCK, ["silver/documents"], ["contracts", "quarantine/documents"]),
    "docs_embed": (DOCS_LOCK, ["silver/documents"], ["qdrant:docs"]),
}


@app.post("/steps/{step}", dependencies=[Depends(auth)])
def steps(step: str, body: dict | None = None):
    if step not in STEP_DEFS:
        raise HTTPException(404, f"bước lạ: {step}")
    body = body or {}
    run_id = str(body.get("airflow_run_id") or f"manual__{now().isoformat()}")
    fns = {
        "bronze": lambda: step_bronze(bool(body.get("replay"))),
        "silver": step_silver,
        "contract": lambda: run_contract("silver.yaml", SILVER_TABLES, "silver", run_id),
        "gold": step_gold,
        "publish": lambda: step_publish(run_id),
        "docs_bronze": step_docs_bronze,
        "docs_silver": step_docs_silver,
        "docs_contract": lambda: run_contract("documents.yaml", {"documents": "silver/documents"}, "documents", run_id),
        "docs_embed": step_docs_embed,
    }
    lock, inputs, outputs = STEP_DEFS[step]
    return run_step(step, run_id, inputs, outputs, lock, fns[step])


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/metrics")
def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


def manifest():
    man = get_json("manifests/latest.json")
    if not man:
        raise HTTPException(404, "chưa có phiên bản Gold nào được công bố")
    return man


@app.get("/publication", dependencies=[Depends(auth)])
def publication():
    return manifest()


@app.get("/facts/{account_id}", dependencies=[Depends(auth)])
def facts(account_id: str):
    man = manifest()  # luôn đọc đúng phiên bản ĐÃ CÔNG BỐ, không phải bản mới nhất
    t = read_delta("gold/account_facts", man["gold_version"])
    rows = [r for r in t.to_pylist() if r["account_id"] == account_id]
    if not rows:
        raise HTTPException(404, f"không có {account_id} trong Gold v{man['gold_version']}")
    return {**rows[0], "gold_version": man["gold_version"], "published_at": man["published_at"]}


@app.get("/gold/region_summary", dependencies=[Depends(auth)])
def region_summary():
    man = manifest()
    return {"gold_version": man["gold_version"], "region_summary_version": man["region_summary_version"],
            "rows": read_delta("gold/region_summary", man["region_summary_version"]).to_pylist()}


@app.get("/tables", dependencies=[Depends(auth)])
def tables():
    out = {}
    for p in ["bronze/cdc", "quarantine/cdc", *SILVER_TABLES.values(), "gold/account_facts", "gold/region_summary",
              "bronze/documents", "silver/documents"]:
        v = delta_version(p)
        out[p] = {"version": v, "rows": read_delta(p, v).num_rows if v is not None else None}
    return out


@app.get("/lineage/events", dependencies=[Depends(auth)])
def lineage_events(limit: int = 50):
    try:
        infos = S3.get_file_info(pafs.FileSelector(f"{BUCKET}/lineage", recursive=True))
    except (FileNotFoundError, OSError):
        return []
    files = sorted((i.path for i in infos if i.type == pafs.FileType.File), reverse=True)[:max(1, min(limit, 500))]
    out = []
    for f in files:
        with S3.open_input_stream(f) as s:
            out.append(json.loads(s.read()))
    return out


@app.on_event("startup")
def restore_gauges():
    try:
        man = get_json("manifests/latest.json")
        if man:
            GOLD_VERSION.set(man["gold_version"])
            PUBLISHED.set(datetime.fromisoformat(man["published_at"]).timestamp())
    except Exception:  # khởi động không phụ thuộc MinIO đã sẵn sàng
        pass
