"""mcp-data: chỉ đọc. CRM/ERP đọc Postgres (user agent_app); Gold và lineage đọc qua API pipeline."""
import os
import re

import httpx
import psycopg
from mcp.server.fastmcp import Context
from psycopg.rows import dict_row

from auth import build_app, guard, new_server

S = "mcp-data"
PIPE, PTOK = os.environ["PIPELINE_URL"], os.environ["PIPELINE_TOKEN"]
mcp = new_server(S, "Dữ liệu khách hàng (CRM), đơn hàng và yêu cầu hạn mức (ERP), số liệu Gold đã công bố, lineage.")

DATASETS = {
    "crm.accounts": {"source": "Postgres CRM", "tool": "read_crm",
                     "columns": "id (C-<số>), display_name, region (8 vùng), segment (sme|mid|enterprise), "
                                "status (active|paused|pending), credit_vnd (hạn mức, VND), updated_at"},
    "erp.orders": {"source": "Postgres ERP", "tool": "read_erp(kind=orders)",
                   "columns": "id (O-<số>), account_id, amount_vnd, status (draft|confirmed|paid), updated_at"},
    "erp.credit_requests": {"source": "Postgres ERP", "tool": "read_erp(kind=credit_requests)",
                            "columns": "id (R-<số>), account_id, requested_vnd, reason, "
                                       "status (submitted|approved|rejected), idempotency_key, updated_at"},
    "gold.account_facts": {"source": "Delta Gold (đã công bố)", "tool": "query_gold(view=account_facts)",
                           "columns": "account_id, display_name, region, segment, status, credit_vnd, "
                                      "confirmed_orders, confirmed_total_vnd, open_requests, gold_version",
                           "definition": "confirmed_* tính trên đơn status confirmed hoặc paid; "
                                         "open_requests = yêu cầu status submitted"},
    "gold.region_summary": {"source": "Delta Gold (đã công bố)", "tool": "query_gold(view=region_summary)",
                            "columns": "region, accounts, total_credit_vnd, confirmed_orders, "
                                       "confirmed_total_vnd, open_requests"},
}


def sql(query: str, params: list) -> list[dict]:
    with psycopg.connect(os.environ["APP_DSN"], row_factory=dict_row) as conn:
        return conn.execute(query, params).fetchall()


def pipeline(path: str):
    r = httpx.get(f"{PIPE}{path}", headers={"Authorization": f"Bearer {PTOK}"}, timeout=30)
    if r.status_code == 404:
        raise ValueError(r.json().get("detail", "không tìm thấy"))
    r.raise_for_status()
    return r.json()


def check_account(account_id):
    if account_id is not None and not re.fullmatch(r"C-\d{1,9}", account_id):
        raise ValueError("account_id phải có dạng C-<số>, ví dụ C-1001")


def check_limit(limit: int) -> int:
    if not 1 <= limit <= 100:
        raise ValueError("limit phải trong khoảng 1..100")
    return limit


@mcp.tool()
def describe_dataset(ctx: Context, name: str | None = None) -> dict:
    """Mô tả các bộ dữ liệu có thể truy vấn (cột, nguồn, công cụ dùng để đọc) và phiên bản Gold đang công bố.
    Dùng khi cần biết dữ liệu nào có sẵn hoặc ý nghĩa một cột. name: một trong crm.accounts, erp.orders,
    erp.credit_requests, gold.account_facts, gold.region_summary; bỏ trống để liệt kê tất cả. Mọi vai trò."""
    guard(ctx, S, "describe_dataset")
    if name is not None and name not in DATASETS:
        raise ValueError(f"không có dataset {name}; chọn một trong {sorted(DATASETS)}")
    pub = pipeline("/publication")
    return {"datasets": {name: DATASETS[name]} if name else DATASETS,
            "gold_version": pub["gold_version"], "published_at": pub["published_at"]}


@mcp.tool()
def read_crm(ctx: Context, account_id: str | None = None, region: str | None = None,
             segment: str | None = None, limit: int = 20) -> dict:
    """Đọc thông tin khách hàng từ CRM: tên, vùng, phân khúc, trạng thái, hạn mức tín dụng hiện hành (credit_vnd).
    Dùng khi hỏi về hạn mức, thông tin hoặc danh sách khách hàng. Lọc theo account_id (C-<số>), region
    (vd 'Hà Nội'), segment (sme|mid|enterprise); limit 1..100. Vai trò: viewer, analyst, admin."""
    guard(ctx, S, "read_crm")
    check_account(account_id)
    if segment is not None and segment not in ("sme", "mid", "enterprise"):
        raise ValueError("segment phải là sme, mid hoặc enterprise")
    if region is not None and not 0 < len(region) <= 50:
        raise ValueError("region không hợp lệ")
    where, params = [], []
    for col, val in (("id", account_id), ("region", region), ("segment", segment)):
        if val is not None:
            where.append(f"{col} = %s")
            params.append(val)
    rows = sql("SELECT id, display_name, region, segment, status, credit_vnd, updated_at::text AS updated_at "
               f"FROM crm.accounts {'WHERE ' + ' AND '.join(where) if where else ''} ORDER BY id LIMIT %s",
               params + [check_limit(limit)])
    if account_id and not rows:
        raise ValueError(f"không có khách hàng {account_id} trong CRM")
    return {"source": "crm.accounts", "count": len(rows), "rows": rows}


@mcp.tool()
def read_erp(ctx: Context, account_id: str | None = None, kind: str = "orders", status: str | None = None,
             limit: int = 20) -> dict:
    """Đọc dữ liệu ERP: đơn hàng (kind=orders) hoặc yêu cầu nâng hạn mức (kind=credit_requests).
    Lọc theo account_id (C-<số>) và status (orders: draft|confirmed|paid; credit_requests:
    submitted|approved|rejected); limit 1..100. Vai trò: analyst, admin (viewer bị từ chối)."""
    guard(ctx, S, "read_erp")
    check_account(account_id)
    domains = {"orders": ("draft", "confirmed", "paid"), "credit_requests": ("submitted", "approved", "rejected")}
    if kind not in domains:
        raise ValueError("kind phải là orders hoặc credit_requests")
    if status is not None and status not in domains[kind]:
        raise ValueError(f"status của {kind} phải thuộc {domains[kind]}")
    cols = ("id, account_id, amount_vnd, status" if kind == "orders"
            else "id, account_id, requested_vnd, reason, status, idempotency_key, requested_by, approved_by")
    where, params = [], []
    for col, val in (("account_id", account_id), ("status", status)):
        if val is not None:
            where.append(f"{col} = %s")
            params.append(val)
    rows = sql(f"SELECT {cols}, updated_at::text AS updated_at FROM erp.{kind} "
               f"{'WHERE ' + ' AND '.join(where) if where else ''} ORDER BY updated_at DESC, id LIMIT %s",
               params + [check_limit(limit)])
    return {"source": f"erp.{kind}", "count": len(rows), "rows": rows}


@mcp.tool()
def query_gold(ctx: Context, view: str = "account_facts", account_id: str | None = None) -> dict:
    """Đọc số liệu Gold ĐÃ CÔNG BỐ (kèm gold_version phải nêu trong câu trả lời).
    view=account_facts (cần account_id): hạn mức, confirmed_orders, confirmed_total_vnd (doanh thu xác nhận =
    tổng đơn confirmed + paid), open_requests. view=region_summary: tổng hợp theo vùng.
    Vai trò: viewer, analyst, admin."""
    guard(ctx, S, "query_gold")
    check_account(account_id)
    if view == "account_facts":
        if account_id is None:
            raise ValueError("view=account_facts cần account_id (C-<số>)")
        return {"view": view, **pipeline(f"/facts/{account_id}")}
    if view == "region_summary":
        return {"view": view, **pipeline("/gold/region_summary")}
    raise ValueError("view phải là account_facts hoặc region_summary")


@mcp.tool()
def get_lineage(ctx: Context, limit: int = 20) -> dict:
    """Lấy các sự kiện lineage (OpenLineage) gần nhất của pipeline: bước nào chạy, START/COMPLETE/FAIL,
    số dòng đầu ra, kèm phiên bản Gold đang công bố. Dùng khi hỏi dữ liệu lấy từ đâu / phiên bản nào.
    limit 1..100. Vai trò: viewer, analyst, admin."""
    guard(ctx, S, "get_lineage")
    events = pipeline(f"/lineage/events?limit={check_limit(limit)}")
    pub = pipeline("/publication")
    return {"gold_version": pub["gold_version"], "published_at": pub["published_at"],
            "events": [{"time": e["eventTime"], "job": e["job"]["name"], "event": e["eventType"],
                        "run_id": e["run"]["runId"],
                        "outputs": [{"name": o["name"], "rowCount": o.get("outputFacets", {})
                                     .get("outputStatistics", {}).get("rowCount")} for o in e["outputs"]]}
                       for e in events]}


app = build_app(mcp)
