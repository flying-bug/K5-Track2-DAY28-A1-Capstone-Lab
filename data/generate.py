"""Bộ sinh dữ liệu xác định cho CRM/ERP: cùng seed -> cùng bytes SQL (kiểm bằng sha256).

  python generate.py --seed 28                 # in SQL ra stdout
  python generate.py --seed 28 --load          # nạp vào Postgres nếu crm.accounts đang rỗng
  python generate.py --seed 28 --load --reset  # DELETE dữ liệu cũ (sinh sự kiện xóa CDC) rồi nạp lại
"""
import argparse
import hashlib
import os
import random
import sys
from datetime import datetime, timedelta, timezone

N_ACCOUNTS, N_ORDERS, N_REQUESTS = 200, 2000, 300
M = 1_000_000
CAP = {"sme": 400 * M, "mid": 2_000 * M, "enterprise": 10_000 * M}  # trần hạn mức theo phân khúc (DATA-SPEC)
REGIONS = ["Hà Nội", "TP. Hồ Chí Minh", "Đà Nẵng", "Hải Phòng", "Cần Thơ", "Bình Dương", "Đồng Nai", "Khánh Hòa"]
TYPES = ["Công ty TNHH", "Công ty Cổ phần", "Doanh nghiệp Tư nhân"]
FIELDS = ["Thương mại", "Thiết bị Văn phòng", "Giải pháp Văn phòng", "Phân phối", "Dịch vụ", "Công nghệ",
          "Xây dựng", "Logistics", "Bán lẻ", "Dược phẩm", "Giáo dục", "In ấn", "Nội thất", "Văn phòng phẩm"]
SYLLABLES = ["An", "Bình", "Minh", "Phát", "Hưng", "Thịnh", "Long", "Việt", "Tân", "Đức", "Hòa", "Phúc",
             "Thành", "Nam", "Hải", "Sơn", "Gia", "Bảo", "Khang", "Lộc", "Trường", "Quang", "Đông", "Kim"]
REASONS = ["Doanh số tăng ổn định 3 quý liên tiếp", "Mở thêm chi nhánh, cần nhập hàng số lượng lớn",
           "Trúng thầu dự án trang bị văn phòng", "Lịch sử thanh toán đúng hạn 12 tháng",
           "Chuẩn bị mùa cao điểm cuối năm", "Mở rộng kênh bán lẻ trực tuyến",
           "Ký hợp đồng khung với khách hàng doanh nghiệp", "Tăng tần suất đặt hàng hàng tháng"]
ANALYSTS = ["analyst.lan", "analyst.minh", "analyst.huong"]
APPROVERS = ["manager.tuan", "manager.thao"]
BASE = datetime(2026, 1, 1, 8, 0, tzinfo=timezone(timedelta(hours=7)))


def q(s: str) -> str:
    return "'" + s.replace("'", "''") + "'"


def ts(rng: random.Random) -> str:
    return q((BASE + timedelta(minutes=rng.randrange(0, 300 * 24 * 60))).isoformat())


def money(rng: random.Random, lo: int, hi: int, step: int) -> int:
    return rng.randrange(lo // step, hi // step + 1) * step


def generate(seed: int) -> str:
    rng = random.Random(seed)
    out = ["BEGIN;"]

    names, accounts = set(), []
    for i in range(N_ACCOUNTS):
        while True:
            a, b = rng.sample(SYLLABLES, 2)
            name = f"{rng.choice(TYPES)} {rng.choice(FIELDS)} {a} {b}"
            if name not in names:
                names.add(name)
                break
        seg = rng.choices(["sme", "mid", "enterprise"], weights=[55, 30, 15])[0]
        credit = {"sme": money(rng, 50 * M, CAP["sme"], 10 * M),
                  "mid": money(rng, 400 * M, CAP["mid"], 50 * M),
                  "enterprise": money(rng, 2_000 * M, CAP["enterprise"], 100 * M)}[seg]
        status = rng.choices(["active", "paused", "pending"], weights=[80, 10, 10])[0]
        acc = (f"C-{1001 + i}", name, rng.choice(REGIONS), seg, status, credit)
        accounts.append(acc)
        out.append("INSERT INTO crm.accounts (id, display_name, region, segment, status, credit_vnd, updated_at) "
                   f"VALUES ({q(acc[0])}, {q(name)}, {q(acc[2])}, {q(seg)}, {q(status)}, {credit}, {ts(rng)});")

    order_range = {"sme": (2 * M, 80 * M), "mid": (10 * M, 300 * M), "enterprise": (50 * M, 2_000 * M)}
    for i in range(N_ORDERS):
        acc = rng.choice(accounts)
        lo, hi = order_range[acc[3]]
        status = rng.choices(["draft", "confirmed", "paid"], weights=[15, 45, 40])[0]
        out.append("INSERT INTO erp.orders (id, account_id, amount_vnd, status, updated_at) "
                   f"VALUES ({q(f'O-{100001 + i}')}, {q(acc[0])}, {money(rng, lo, hi, M)}, {q(status)}, {ts(rng)});")

    for i in range(N_REQUESTS):
        acc = rng.choice(accounts)
        cap, credit = CAP[acc[3]], acc[5]
        # yêu cầu hạn mức mới: trên mức hiện tại, không vượt trần phân khúc
        requested = money(rng, min(credit + 10 * M, cap), cap, 10 * M)
        status = rng.choices(["submitted", "approved", "rejected"], weights=[30, 50, 20])[0]
        approver = "NULL" if status == "submitted" else q(rng.choice(APPROVERS))
        out.append("INSERT INTO erp.credit_requests (id, account_id, requested_vnd, reason, status, idempotency_key, "
                   "requested_by, approved_by, updated_at) "
                   f"VALUES ({q(f'R-{i + 1}')}, {q(acc[0])}, {requested}, {q(rng.choice(REASONS))}, {q(status)}, "
                   f"{q(f'seed-{seed}-{i + 1}')}, {q(rng.choice(ANALYSTS))}, {approver}, {ts(rng)});")

    out.append(f"SELECT setval('erp.credit_request_seq', {N_REQUESTS});")
    out.append("COMMIT;")
    return "\n".join(out) + "\n"


def load(sql: str, seed: int, reset: bool) -> None:
    import psycopg  # chỉ cần khi nạp; phần sinh dùng thư viện chuẩn

    digest = hashlib.sha256(sql.encode()).hexdigest()
    with psycopg.connect(os.environ["DATABASE_URL"], autocommit=True) as conn:
        conn.execute("CREATE TABLE IF NOT EXISTS public.seed_meta "
                     "(seed int, sha256 text, loaded_at timestamptz DEFAULT now())")
        n = conn.execute("SELECT count(*) FROM crm.accounts").fetchone()[0]
        if n and not reset:
            print(f"seed: crm.accounts đã có {n} dòng -> bỏ qua (dùng --reset để nạp lại)")
            return
        if reset:  # DELETE (không TRUNCATE) để Debezium phát sự kiện xóa xuống Bronze/Silver
            conn.execute("DELETE FROM erp.credit_requests; DELETE FROM erp.orders; DELETE FROM crm.accounts")
        conn.execute(sql)
        conn.execute("INSERT INTO public.seed_meta (seed, sha256) VALUES (%s, %s)", (seed, digest))
    print(f"seed: đã nạp seed={seed} sha256={digest} "
          f"({N_ACCOUNTS} khách, {N_ORDERS} đơn, {N_REQUESTS} yêu cầu)")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--seed", type=int, default=int(os.environ.get("DATA_SEED", "28")))
    p.add_argument("--load", action="store_true")
    p.add_argument("--reset", action="store_true")
    args = p.parse_args()
    sql = generate(args.seed)
    if args.load:
        load(sql, args.seed, args.reset)
    else:
        sys.stdout.buffer.write(sql.encode())
