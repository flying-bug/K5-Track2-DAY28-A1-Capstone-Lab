"""JWT dùng chung (HS256, iss=vin-day28) + ma trận quyền công cụ + khung app MCP (health, metrics).

Mỗi MCP server tự verify JWT từ header Authorization của request MCP (không tin backend, không đọc từ tham số tool).
"""
import os
import time

import jwt
from mcp.server.fastmcp import Context, FastMCP
from mcp.server.transport_security import TransportSecuritySettings
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest
from starlette.responses import JSONResponse, Response
from starlette.routing import Route

ISS = "vin-day28"
ROLES = {"viewer", "analyst", "admin", "research"}
TOOL_ROLES = {  # docs/API-SPEC.md: ma trận quyền công cụ
    "describe_dataset": {"viewer", "analyst", "admin", "research"},
    "read_crm": {"viewer", "analyst", "admin"},
    "read_erp": {"analyst", "admin"},
    "query_gold": {"viewer", "analyst", "admin"},
    "get_lineage": {"viewer", "analyst", "admin"},
    "search_documents": {"viewer", "analyst", "admin", "research"},
    "get_document": {"viewer", "analyst", "admin", "research"},
    "create_credit_request": {"analyst", "admin"},
    "run_python": {"viewer", "analyst", "admin"},
    "ask_research_agent": {"analyst", "admin"},
}
# tài liệu người gọi được thấy: min_role <= vai trò (viewer < analyst < admin); research chỉ thấy tài liệu chung
DOC_ROLES = {"viewer": ["viewer"], "research": ["viewer"], "analyst": ["viewer", "analyst"],
             "admin": ["viewer", "analyst", "admin"]}

CALLS = Counter("day28_mcp_tool_calls_total", "Số lời gọi công cụ MCP", ["server", "tool", "outcome"])
DENIED = Counter("day28_mcp_tool_denied_total", "Số lời gọi bị từ chối quyền", ["server", "tool", "role"])


def issue(sub: str, role: str, ttl: int = 3600) -> str:
    now = int(time.time())
    return jwt.encode({"iss": ISS, "sub": sub, "role": role, "iat": now, "exp": now + ttl},
                      os.environ["JWT_SECRET"], algorithm="HS256")


def verify(token: str) -> dict:
    # thuật toán cố định HS256 (không nhận "none"), đúng issuer, bắt buộc exp/iat/sub/role
    claims = jwt.decode(token, os.environ["JWT_SECRET"], algorithms=["HS256"], issuer=ISS,
                        options={"require": ["exp", "iat", "sub", "role"]})
    if claims["role"] not in ROLES:
        raise jwt.InvalidTokenError(f"vai trò lạ: {claims['role']}")
    return claims


def guard(ctx: Context, server: str, tool: str) -> dict:
    """Xác thực JWT của request MCP hiện tại và kiểm quyền tool. Lỗi -> exception (MCP trả isError)."""
    req = ctx.request_context.request
    header = req.headers.get("authorization", "") if req is not None else ""
    if not header.startswith("Bearer "):
        CALLS.labels(server, tool, "unauthenticated").inc()
        raise PermissionError("401 Unauthorized: thiếu JWT người dùng (Authorization: Bearer ...)")
    try:
        claims = verify(header[7:])
    except jwt.PyJWTError as e:
        CALLS.labels(server, tool, "unauthenticated").inc()
        raise PermissionError(f"401 Unauthorized: JWT không hợp lệ ({type(e).__name__})") from None
    if claims["role"] not in TOOL_ROLES[tool]:
        DENIED.labels(server, tool, claims["role"]).inc()
        CALLS.labels(server, tool, "denied").inc()
        raise PermissionError(f"403 Forbidden: vai trò '{claims['role']}' không được dùng công cụ {tool}")
    CALLS.labels(server, tool, "ok").inc()
    return claims


def new_server(name: str, instructions: str) -> FastMCP:
    # stateless + JSON: mỗi request độc lập, dễ đi qua gateway LiteLLM.
    # Tắt chống DNS rebinding: server chỉ nằm trong mạng compose, gọi bằng tên service (Host != localhost).
    return FastMCP(name, instructions=instructions, stateless_http=True, json_response=True,
                   transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False))


def build_app(mcp: FastMCP):
    app = mcp.streamable_http_app()  # endpoint /mcp
    app.router.routes += [
        Route("/health", lambda _: JSONResponse({"status": "ok"})),
        Route("/metrics", lambda _: Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)),
    ]
    return app
