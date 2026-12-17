"""Thử tải + chaos có số đo (phần cộng). Chạy trên host: python tests/load_chaos.py  (make chaos)
Tải: N câu /chat song song (mức đồng thời C), mỗi câu hỏi hạn mức một khách ngẫu nhiên, so với SQL.
Chaos: tắt lần lượt mcp-data, qdrant, litellm -> agent-api phải trả lời có kiểm soát (không treo, không bịa số,
không lộ khóa) -> bật lại -> đo thời gian tới câu chat đúng đầu tiên. Thoát 1 nếu có assert rớt."""
import os
import re
import statistics
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from acceptance import FAILS, ROOT, check, has_vnd, http, login, no_secret, sql  # noqa: E402

N, C = int(os.environ.get("LOAD_N", 12)), int(os.environ.get("LOAD_C", 4))
RUN = f"lc{int(time.time())}"


def compose(*args):
    subprocess.run(["docker", "compose", *args], cwd=ROOT, check=True, capture_output=True)


def timed_chat(token, msg, thread, timeout=300):
    t0 = time.monotonic()
    try:
        st, r = http("POST", "/chat", {"message": msg, "thread_id": thread}, token, timeout=timeout)
    except Exception as e:  # mất kết nối / timeout phía client
        st, r = 0, {"answer": f"{type(e).__name__}: {e}"}
    r = r if isinstance(r, dict) else {"answer": str(r)}
    return st, r, time.monotonic() - t0


def pct(xs, p):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, round(p / 100 * (len(xs) - 1)))]


def ask_credit(token, acc, thread):
    truth = int(sql(f"SELECT credit_vnd FROM crm.accounts WHERE id='{acc}'"))
    st, r, dt = timed_chat(token, f"Hạn mức tín dụng của {acc} là bao nhiêu?", thread)
    ok = st == 200 and r.get("status") == "done" and has_vnd(r.get("answer", ""), truth)
    return ok, st, r, dt, truth


def load(token):
    accs = sql("SELECT id FROM crm.accounts WHERE status='active' ORDER BY random() LIMIT %d" % N).split()
    print(f"-- tải: {N} câu /chat, đồng thời {C}")
    t0 = time.monotonic()
    with ThreadPoolExecutor(C) as ex:
        res = list(ex.map(lambda i: ask_credit(token, accs[i], f"{RUN}-load{i}"), range(N)))
    wall = time.monotonic() - t0
    lat = [r[3] for r in res]
    good = sum(r[0] for r in res)
    for acc, (ok, st, r, dt, truth) in zip(accs, res):
        print(f"   {acc}: [{st}, {dt:.1f}s] {'đúng' if ok else 'SAI'} (sự thật {truth}) tools={r.get('tool_calls')}")
    print(f"   kết quả: {good}/{N} đúng ; tổng {wall:.1f}s ; thông lượng {N / wall * 60:.1f} câu/phút ; "
          f"độ trễ p50 {statistics.median(lat):.1f}s, p95 {pct(lat, 95):.1f}s, max {max(lat):.1f}s")
    check("tải", f">= 90% câu trả lời đúng dưới tải ({good}/{N})", good >= 0.9 * N)
    check("tải", f"p95 <= 60 s dưới tải đồng thời {C} ({pct(lat, 95):.1f}s)", pct(lat, 95) <= 60)


def chaos(token, service, msg, healthy_answer):
    """tắt service -> hỏi -> bật lại -> đo thời gian hồi phục."""
    print(f"-- chaos: tắt {service}")
    acc = sql("SELECT id FROM crm.accounts WHERE status='active' ORDER BY random() LIMIT 1")
    truth = int(sql(f"SELECT credit_vnd FROM crm.accounts WHERE id='{acc}'"))
    compose("stop", service)
    try:
        st, r, dt = timed_chat(token, msg.format(acc=acc), f"{RUN}-{service}-down", timeout=300)
        ans = r.get("answer") or r.get("detail") or ""
        print(f"   khi tắt: [{st}, {dt:.1f}s] status={r.get('status')} tools={r.get('tool_calls')}\n"
              f"     {str(ans)[:300].replace(chr(10), ' ')}")
        h, _ = http("GET", "/health")
        check(service, f"agent-api không treo (trả trong {dt:.1f}s <= 300 s)", st != 0)
        check(service, "agent-api /health vẫn 200", h == 200)
        check(service, "không bịa số liệu khi nguồn chết", not has_vnd(str(ans), truth) or service == "qdrant")
        check(service, "không lộ khóa trong phản hồi lỗi", no_secret(str(r)))
        check(service, "báo rõ có sự cố (HTTP lỗi hoặc câu trả lời nói lỗi/sự cố)",
              st != 200 or bool(re.search(r"lỗi|sự cố|không thể|chưa thể", str(ans).lower())))
    finally:
        t0 = time.monotonic()
        compose("up", "-d", "--wait", service)
    up = time.monotonic() - t0
    for i in range(10):  # câu đúng đầu tiên sau khi bật lại
        ok, st, r, dt, _ = healthy_answer(acc, f"{RUN}-{service}-up{i}")
        if ok:
            break
        time.sleep(5)
    rec = time.monotonic() - t0
    print(f"   bật lại: healthy sau {up:.0f}s ; câu đúng đầu tiên sau {rec:.0f}s ({i + 1} lần thử)")
    check(service, f"hồi phục: trả lời đúng sau khi bật lại ({rec:.0f}s)", ok)


def main():
    a = login("analyst")
    load(a)
    credit = lambda acc, th: ask_credit(a, acc, th)  # noqa: E731
    chaos(a, "mcp-data", "Hạn mức tín dụng của {acc} là bao nhiêu?", credit)
    chaos(a, "qdrant", "Theo tài liệu nội bộ, quy trình duyệt hạn mức tín dụng gồm những bước nào?", credit)
    chaos(a, "litellm", "Hạn mức tín dụng của {acc} là bao nhiêu?", credit)
    print(f"== tải + chaos: {len(FAILS)} mục rớt" + (f": {FAILS}" if FAILS else ""))
    sys.exit(1 if FAILS else 0)


if __name__ == "__main__":
    main()
