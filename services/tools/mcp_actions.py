"""mcp-actions: thao tác ghi có kiểm soát. Idempotent theo idempotency_key; user DB agent_app chỉ có INSERT."""
import hashlib
import os
import re

import psycopg
from mcp.server.fastmcp import Context
from prometheus_client import Counter
from psycopg.rows import dict_row

from auth import build_app, guard, new_server

S = "mcp-actions"
MAX_VND = 5_000_000_000
REQS = Counter("day28_actions_credit_requests_total", "Kết quả create_credit_request", ["outcome"])
mcp = new_server(S, "Thao tác ghi ERP có kiểm soát (chỉ gọi sau khi người có thẩm quyền đã duyệt).")


@mcp.tool()
def create_credit_request(ctx: Context, account_id: str, requested_vnd: int, reason: str,
                          idempotency_key: str) -> dict:
    """Ghi một yêu cầu nâng hạn mức tín dụng vào ERP (trạng thái submitted). CHỈ gọi sau khi người dùng
    analyst/admin đã duyệt đề xuất. account_id: C-<số> phải tồn tại; requested_vnd: hạn mức đề nghị,
    0 < requested_vnd <= 5.000.000.000 VND; reason: lý do (1..500 ký tự); idempotency_key: 8..80 ký tự.
    Idempotent: gọi lại cùng idempotency_key trả lại đúng mã R-<số> cũ, không tạo dòng mới.
    Trả {request_id, status, created, idempotent_replay}. Vai trò: analyst, admin."""
    claims = guard(ctx, S, "create_credit_request")
    try:
        if not re.fullmatch(r"C-\d{1,9}", account_id):
            raise ValueError("account_id phải có dạng C-<số>")
        if isinstance(requested_vnd, bool) or not 0 < requested_vnd <= MAX_VND:
            raise ValueError("requested_vnd phải > 0 và <= 5.000.000.000 VND")
        if not 0 < len(reason.strip()) <= 500:
            raise ValueError("reason phải dài 1..500 ký tự")
        if not 8 <= len(idempotency_key) <= 80:
            raise ValueError("idempotency_key phải dài 8..80 ký tự")
        # mã R-<số> suy ra xác định từ khóa: cùng khóa -> cùng mã, không phụ thuộc thứ tự gọi
        request_id = f"R-{int(hashlib.sha256(idempotency_key.encode()).hexdigest()[:12], 16) % 10**10}"
        with psycopg.connect(os.environ["APP_DSN"], row_factory=dict_row) as conn:
            created = conn.execute(
                """INSERT INTO erp.credit_requests (id, account_id, requested_vnd, reason, status, idempotency_key,
                                                    requested_by)
                   SELECT %s, %s, %s, %s, 'submitted', %s, %s WHERE EXISTS (SELECT 1 FROM crm.accounts WHERE id = %s)
                   ON CONFLICT DO NOTHING RETURNING id, status""",
                (request_id, account_id, requested_vnd, reason.strip(), idempotency_key, claims["sub"],
                 account_id)).fetchone()
            if created:
                REQS.labels("created").inc()
                return {"request_id": created["id"], "status": created["status"], "created": True,
                        "idempotent_replay": False}
            old = conn.execute("SELECT id, status, account_id, requested_vnd FROM erp.credit_requests "
                               "WHERE idempotency_key = %s", (idempotency_key,)).fetchone()
            if old:
                REQS.labels("replay").inc()
                return {"request_id": old["id"], "status": old["status"], "created": False,
                        "idempotent_replay": True,
                        "same_payload": (old["account_id"], old["requested_vnd"]) == (account_id, requested_vnd)}
            if not conn.execute("SELECT 1 FROM crm.accounts WHERE id = %s", (account_id,)).fetchone():
                raise ValueError(f"khách hàng {account_id} không tồn tại")
            raise ValueError("không tạo được yêu cầu (trùng mã với khóa khác), hãy dùng idempotency_key khác")
    except ValueError:
        REQS.labels("error").inc()
        raise


app = build_app(mcp)
