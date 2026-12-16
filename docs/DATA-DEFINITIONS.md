# Định nghĩa số liệu (của nhóm)

Áp dụng **nhất quán** cho Gold (`gold/account_facts`), `serving.account_features` và câu trả lời của agent.

| Chỉ số | Định nghĩa |
|---|---|
| `confirmed_orders` | số đơn của khách có `status IN ('confirmed', 'paid')` |
| `confirmed_total_vnd` | tổng `amount_vnd` của các đơn có `status IN ('confirmed', 'paid')` (đơn đã thanh toán là đơn đã xác nhận); đơn `draft` không tính |
| `open_requests` | số yêu cầu hạn mức có `status = 'submitted'` |
| `credit_vnd` | hạn mức hiện hành từ CRM (Silver `accounts`) |
| `gold_version` | version Delta của `gold/account_facts` **đã công bố** (ghi trong `s3://lake/manifests/latest.json`); `GET /facts/{id}` luôn đọc đúng version này |

SQL đối chiếu trên Silver (bộ chấp nhận dùng để so với `query_gold`):

```sql
SELECT count(*) AS confirmed_orders, coalesce(sum(amount_vnd), 0) AS confirmed_total_vnd
FROM silver_orders WHERE account_id = :id AND status IN ('confirmed', 'paid');
```

## Bất biến pipeline

- Bronze lưu `(topic, offset_id)`; bước bronze đọc từ offset lớn nhất đã có (+1); `replay=true` đọc lại từ 0 nhưng bỏ offset đã có -> không trùng.
- Gold chỉ ghi version mới khi dữ liệu thực sự khác (so sánh bảng Arrow) -> replay không đổi Gold.
- Bước `gold` và `docs_embed` tự kiểm báo cáo contract mới nhất khớp đúng version Silver hiện tại (409 nếu không) -> gọi tay cũng không vượt contract được.
- Bước `publish` ghi `state/cdc_published.json` = version Bronze mà Gold đã công bố đã xử lý tới. Bước `bronze` trả `changed=true` khi có sự kiện mới **hoặc** Bronze đi trước phần đã công bố (lượt trước lỗi giữa chừng, hoặc contract rớt) -> DAG tự thử lại mỗi phút, không bị kẹt khi không còn sự kiện mới. Nhánh tài liệu dùng `state/docs_embedded.json` tương tự.
