"""sandbox-runner: chạy Python không tin cậy trong container tạm, cứng hóa. Người gọi chỉ gửi `code`:
không chọn được image, mount, mạng. Runtime runsc (gVisor) nếu Docker host có, nếu không runc + đủ cờ.

shortcut: mount docker.sock (ai chiếm runner là điều khiển được Docker host) — chỉ hợp lab một người; ghi trong báo cáo.
"""
import hmac
import os
import platform
import time

import docker
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest
from pydantic import BaseModel, Field
from requests.exceptions import RequestException

IMAGE = os.environ["SANDBOX_IMAGE"]  # cố định trong compose (ghim digest)
TIMEOUT = 10
RUNS = Counter("day28_sandbox_runs_total", "Số lần chạy sandbox", ["outcome"])

client = docker.from_env()
RUNTIME = "runsc" if "runsc" in client.info().get("Runtimes", {}) else "runc"
try:
    client.images.get(IMAGE)
except docker.errors.ImageNotFound:
    client.images.pull(IMAGE)

app = FastAPI(title="sandbox-runner")


class RunReq(BaseModel):
    code: str = Field(min_length=1, max_length=8000)


def check_token(req: Request) -> None:
    if not hmac.compare_digest(req.headers.get("authorization", ""), f"Bearer {os.environ['SANDBOX_TOKEN']}"):
        raise HTTPException(401, "401 Unauthorized: cần bearer SANDBOX_TOKEN")


def execute(code: str) -> dict:
    t0 = time.monotonic()
    c = client.containers.create(
        IMAGE, ["python", "-I", "-c", code], detach=True,
        network_mode="none", read_only=True, cap_drop=["ALL"], security_opt=["no-new-privileges"],
        user="65534:65534", pids_limit=64, mem_limit="128m", memswap_limit="128m", nano_cpus=500_000_000,
        tmpfs={"/tmp": "rw,noexec,nosuid,nodev,size=16m"}, working_dir="/tmp", environment={"HOME": "/tmp"},
        runtime=RUNTIME, labels={"vin-day28.sandbox": "1"})
    try:
        c.start()
        try:
            exit_code, timed_out = c.wait(timeout=TIMEOUT)["StatusCode"], False
        except RequestException:  # quá hạn
            c.kill()
            exit_code, timed_out = 137, True
        stdout = c.logs(stdout=True, stderr=False).decode(errors="replace")[:4000]
        stderr = c.logs(stdout=False, stderr=True).decode(errors="replace")[:2000]
        c.reload()
        oom = bool(c.attrs["State"].get("OOMKilled"))
        runtime = c.attrs["HostConfig"].get("Runtime") or RUNTIME
    finally:
        c.remove(force=True)  # luôn xóa
    outcome = "timeout" if timed_out else ("ok" if exit_code == 0 else "error")
    RUNS.labels(outcome).inc()
    return {"exit_code": exit_code, "timed_out": timed_out, "stdout": stdout, "stderr": stderr,
            "oom_killed": oom, "runtime": runtime, "seconds": round(time.monotonic() - t0, 2)}


@app.post("/run")
def run(body: RunReq, request: Request):
    check_token(request)
    return execute(body.code)


@app.get("/probe")
def probe(request: Request):
    check_token(request)
    r = execute("import platform; print(platform.release())")
    return {"kernel": r["stdout"].strip(), "runtime": r["runtime"], "host_kernel": platform.release(),
            "image": IMAGE}


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/metrics")
def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)
