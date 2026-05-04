# Architecture Brief — LLM Observability Lakehouse ở quy mô 1B requests/ngày

## 1. Problem Statement

Một foundation-model API team cần log toàn bộ request/response từ hệ thống LLM serving.
Scale: **1B requests/ngày × ~5 KB/request = 5 TB raw data/ngày**.

Constraints cứng:
- Dashboard cost & latency theo tenant, refresh mỗi **5 phút**
- Prompt/response đầy đủ giữ **7 ngày** cho incident review, sau đó chỉ giữ aggregates **1 năm**
- **PII phải được redact** trước khi bất kỳ analyst nào đọc
- Tổng chi phí storage ≤ **$5,000/tháng**

Tại sao khó: volume 5 TB/ngày vừa phải xử lý near-realtime (5-phút refresh) vừa phải tuân thủ PII và FinOps cap cứng. Không thể giữ raw data mãi mãi, nhưng cũng không thể mất khả năng debug incident trong 7 ngày.

---

## 2. Architecture Diagram

```
                        INGESTION
  LLM API servers
  (1B req/day)
       │
       ▼
  Kafka / Kinesis
  (buffer 1-2 min)
       │
       ▼
┌─────────────────────────────────────────────────────┐
│  BRONZE LAYER  (S3 Standard, partition by hour)     │
│                                                     │
│  llm_calls_raw/                                     │
│  ├── date=2026-04-01/hour=00/*.parquet              │
│  ├── date=2026-04-01/hour=01/*.parquet              │
│  └── ...                                            │
│                                                     │
│  Schema: request_id, ts, tenant_id,                 │
│          raw_json (PII tokenized at write)          │
│  Retention: 7 ngày → auto-delete                    │
└─────────────────────────────────────────────────────┘
       │  micro-batch every 5 min (Spark Structured Streaming)
       ▼
┌─────────────────────────────────────────────────────┐
│  SILVER LAYER  (S3 Standard-IA, partition by date)  │
│                                                     │
│  llm_calls/                                         │
│  ├── date=2026-04-01/*.parquet                      │
│  └── ...                                            │
│                                                     │
│  Schema: request_id, ts, date, tenant_id, model,   │
│          prompt_tokens, completion_tokens,          │
│          latency_ms, status                         │
│  Dedup by request_id, drop malformed rows           │
│  Retention: 90 ngày → move to cold                 │
└─────────────────────────────────────────────────────┘
       │  hourly batch aggregation
       ▼
┌─────────────────────────────────────────────────────┐
│  GOLD LAYER  (S3 Standard, Z-ORDER by tenant_id)    │
│                                                     │
│  llm_daily_metrics/                                 │
│  ├── date=2026-04-01/*.parquet                      │
│  └── ...                                            │
│                                                     │
│  Schema: date, tenant_id, model,                   │
│          p50/p95_latency_ms, cost_usd, error_rate  │
│  Retention: 1 năm                                  │
│  OPTIMIZE + Z-ORDER by tenant_id mỗi giờ           │
└─────────────────────────────────────────────────────┘
       │
       ▼
  BI Dashboard (Grafana / Superset)
  query Gold via DuckDB / Trino
```

---

## 3. Các Quyết Định Chính

### Quyết định 1 — Table format: Delta Lake

Tôi chọn **Delta Lake**.
Tôi loại **Apache Iceberg** vì team đang dùng Spark + Databricks, Delta tích hợp native không cần cấu hình thêm; Iceberg cần catalog riêng (Nessie/Hive) làm tăng operational overhead.
Tôi loại **Apache Hudi** vì Hudi tối ưu cho CDC upsert pattern, còn use case này chủ yếu là append-only streaming — Delta phù hợp hơn.

### Quyết định 2 — PII tokenization tại Bronze (không phải Silver)

Tôi chọn **tokenize PII ngay khi ghi vào Bronze**.
Tôi loại phương án **redact tại Silver** vì raw PII sẽ tồn tại trong Bronze 7 ngày — nếu có breach trong thời gian đó, toàn bộ prompt/response của user bị lộ. Tokenize tại Bronze đảm bảo PII không bao giờ chạm disk dưới dạng plaintext.
Tôi loại phương án **không lưu raw prompt** vì mất khả năng incident review — khi model trả lời sai, cần xem lại prompt gốc để debug.

### Quyết định 3 — Partition strategy: theo `date/hour` ở Bronze, `date` ở Silver/Gold

Tôi chọn **partition by date+hour ở Bronze, date ở Silver/Gold**.
Tôi loại **partition by tenant_id** ở Bronze vì có hàng nghìn tenant, tạo ra quá nhiều partition nhỏ (small-file problem nghiêm trọng hơn).
Tôi loại **không partition** vì với 5 TB/ngày, full scan mỗi query là không chấp nhận được.
Z-ORDER by tenant_id ở Gold bù đắp cho việc không partition theo tenant — file skipping đủ nhanh cho dashboard query.

### Quyết định 4 — Retention: lifecycle tự động thay vì xóa thủ công

Tôi chọn **S3 Lifecycle Policy** tự động chuyển tier và xóa.
Tôi loại **xóa thủ công bằng script** vì dễ quên, không audit được, và không scale khi có nhiều bảng.
Tôi loại **giữ tất cả mãi mãi** vì với 5 TB/ngày × 365 ngày = ~1.8 PB/năm, chi phí vượt $5K/tháng ngay từ tháng đầu.

### Quyết định 5 — Ingestion: micro-batch 5 phút thay vì true streaming

Tôi chọn **Spark Structured Streaming với trigger interval 5 phút**.
Tôi loại **Flink true streaming** vì latency 5 phút là đủ cho dashboard requirement, Flink tăng complexity vận hành đáng kể mà không mang lại lợi ích rõ ràng.
Tôi loại **batch hàng giờ** vì không đáp ứng được SLA refresh 5 phút.

### Quyết định 6 — OPTIMIZE schedule: mỗi giờ ở Gold, mỗi ngày ở Silver

Tôi chọn **OPTIMIZE Gold mỗi giờ, Silver mỗi ngày**.
Gold được query liên tục bởi dashboard nên cần file count thấp và Z-ORDER tươi. Silver ít được query trực tiếp hơn, optimize hàng ngày là đủ và tiết kiệm compute.

---

## 4. Failure Modes

### Failure 1 — Bronze partition bị flood small files (3 giờ sáng)

Tình huống: Kafka consumer lag tăng đột biến, khi recover nó flush hàng nghìn micro-batch nhỏ trong vài phút → Bronze có 10,000+ file nhỏ trong 1 partition.

Detection: alert khi `numFiles` trong 1 partition vượt ngưỡng 500 (query `_delta_log`).

Rollback: chạy `OPTIMIZE` emergency trên partition bị ảnh hưởng. Không cần time travel vì dữ liệu vẫn đúng, chỉ bị phân mảnh.

### Failure 2 — PII tokenization service down, raw PII ghi vào Bronze

Tình huống: tokenization sidecar crash, pipeline fallback ghi raw JSON có chứa user prompt vào Bronze.

Detection: schema validation tại write time — Bronze schema không có field `prompt_text`; nếu raw_json chứa PII pattern (regex phone/email), alert ngay.

Rollback: dùng Delta time travel `RESTORE` Bronze về version trước khi PII leak. Xóa các file parquet chứa PII bằng `VACUUM` sau khi restore. Đây là lý do Bronze phải có time travel enabled.

### Failure 3 — Gold aggregation sai do Silver dedup bị lỗi

Tình huống: bug trong dedup logic khiến Silver giữ lại duplicate request_id → Gold double-count cost_usd và inflated error_rate → tenant bị charge sai.

Detection: Gold pipeline tự kiểm tra `silver_count < bronze_count` sau mỗi run. Nếu không thỏa, pipeline fail và alert.

Rollback: fix dedup logic, dùng `RESTORE` Silver về version sạch, rerun Gold pipeline. Toàn bộ audit trail trong `_delta_log` cho phép trace chính xác version nào bị ảnh hưởng.

---

## 5. Ước Tính Chi Phí

**Storage:**

| Layer | Volume | Tier | Giá | Chi phí/tháng |
|---|---|---|---|---|
| Bronze | 5 TB/ngày × 7 ngày = 35 TB | S3 Standard | $0.023/GB | ~$800 |
| Silver | 35 TB × 0.4 (dedup+project) = 14 TB × 3 tháng = 42 TB | S3 Standard-IA | $0.0125/GB | ~$525 |
| Gold | ~50 GB (aggregates) × 12 tháng = 600 GB | S3 Standard | $0.023/GB | ~$14 |
| **Total storage** | | | | **~$1,340/tháng** |

**Compute (Spark micro-batch):**

- 5 phút/batch × 288 batch/ngày × 30 ngày = 8,640 batch/tháng
- Mỗi batch xử lý ~17 GB Bronze → ~$0.20/batch (2 executor × 30 min)
- Tổng compute: ~$1,700/tháng

**Tổng: ~$3,040/tháng** — dưới cap $5,000/tháng, còn buffer ~$2,000 cho query compute và monitoring.

---

## 6. MVP 1 Tuần

Slice nhỏ nhất chứng minh kiến trúc work:

1. **Ngày 1-2:** Bronze ingestion pipeline — đọc từ Kafka, tokenize PII (mock tokenizer), ghi Delta table partition by date/hour. Verify `_delta_log` và schema enforcement hoạt động.

2. **Ngày 3-4:** Silver transformation — dedup by request_id, parse JSON, ghi partition by date. Verify Silver < Bronze row count.

3. **Ngày 5:** Gold aggregation — p50/p95 latency, cost_usd, error_rate theo tenant+date. Verify query latency < 2 giây trên 7 ngày data.

4. **Ngày 6-7:** OPTIMIZE schedule + S3 lifecycle policy cho Bronze 7-ngày retention. Verify file count giảm sau OPTIMIZE.

Không build dashboard, không build Kafka cluster thật — dùng file generator thay Kafka, dùng DuckDB thay Trino. Đủ để validate data flow và schema end-to-end.
