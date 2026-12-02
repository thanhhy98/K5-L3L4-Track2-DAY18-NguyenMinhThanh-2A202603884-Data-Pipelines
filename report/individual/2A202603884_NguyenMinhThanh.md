# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- Họ và tên: Nguyễn Minh Thành
- MSSV: 2A202603884
- Lớp:
- Repo bài nộp: https://github.com/thanhhy98/K5-L3L4-Track2-DAY18-NguyenMinhThanh-2A202603884-Data-Pipelines
- Commit được nộp: 8563a0acb5abbd37d96dfb57c7a0c8e2b2aa6f3
- Python, hệ điều hành và dependency thực tế: Python 3.14.4; Linux 7.0.0-44-generic x86_64; pytest 8.4.2

## 2. Tóm tắt cách làm

Em đã hoàn thành luồng mô phỏng CDC -> Outbox -> Sink trên engine SQLite/Kafka/WAL cục bộ.

- CP1 tạo replication slot trước khi nạp seed, chạy update và delete, sau đó đối chiếu batch với CDC.
- CP2 ghi nghiệp vụ và outbox trong cùng một transaction SQLite, đồng thời định tuyến event theo aggregateid.
- CP3 chạy merge và append qua các lượt không crash, có crash, và replay; sink ghi trước khi commit offset.
- CP4 tạm dừng slot, tạo WAL noise, đo lag, phục hồi bằng heartbeat và drop slot.
- CP5 đăng ký schema và kiểm tra quy tắc BACKWARD đơn giản bằng default và type.

Phần mô phỏng chỉ mô phỏng PostgreSQL, Kafka và Schema Registry bằng SQLite/stdlib; không phản ánh đầy đủ hành vi production.

## 3. Kết quả và bằng chứng

Code chính: [lab/src/template.py](../../lab/src/template.py).

Log core: [pytest-core.txt](../../lab/results/pytest-core.txt).

Log edge/frozen: [pytest-edge.txt](../../lab/results/pytest-edge.txt).

### M1 - Delete Visibility

Chạy: `python lab/tools/test_lab.py lab/tests/autograder -k m1 -q`

Kết quả: 2 tests passed.

Batch không chứa `LX-DEL-001` và không nhìn thấy trạng thái `DELIVERY_FAILED` của `LX-HOP-001`; CDC nhận được delete event `op="d"`, một tombstone `value=None`, và trạng thái cuối `COD_COLLECTED`.

### M2 - Transactional Outbox

Chạy: `python lab/tools/test_lab.py lab/tests/autograder -k m2 -q`

Kết quả: 3 tests passed.

Ghi thành công tạo được shipment và outbox record. Gặp lỗi mô phỏng sau shipment thì transaction rollback cả hai bảng. Topic router là `logix.outbox.event.Shipment`, key là `aggregateid`, headers chứa `event_id` và `event_type`.

### M3 - Crash-and-Replay Proof

Chạy: `python lab/tools/test_lab.py lab/tests/autograder -k m3 -q`

Kết quả: 2 tests passed.

Bốn lượt đối chứng đã chạy:

- Merge không crash: 5 dòng, tổng COD 2.650.000 VND.
- Merge có crash/replay: 5 dòng, tổng COD 2.650.000 VND và SHA-256 trùng golden.
- Append không crash: 12 dòng, tổng COD 7.850.000 VND.
- Append có crash/replay: 16 dòng, tổng COD 10.900.000 VND; replay thêm 4 dòng.

Merge ổn định vì upsert dùng shipment ID và LSN; append bị nhân đôi các bản ghi replay.

### M4 - Replication Slot Hygiene

Chạy: `python lab/tools/test_lab.py lab/tests/autograder -k m4 -q`

Kết quả: 1 test passed.

Khi connector tạm dừng và 12 lượt ghi noise được tạo, lag là 50.918 byte, vượt ngưỡng 32.768 byte. Resume và heartbeat đưa lag về 0. Drop slot và reclaim WAL đưa retained WAL về 0.

### M5 - Schema Evolution BACKWARD

Chạy: `python lab/tools/test_lab.py lab/tests/autograder -k m5 -q`

Kết quả: 2 tests passed.

- v1 được đăng ký: version 1.
- v2 thêm `cod_fee_vnd` có default 0: version 2.
- v3 thêm `customs_clearance_code` bắt buộc không default: bị từ chối.
- v4 đổi `cod_amount_vnd` từ `int` sang `string`: bị từ chối.

## 4. Quyết định kỹ thuật

Quyết định quan trọng nhất là ghi sink trước khi commit Kafka offset. Đầu vào là batch CDC có thể bị replay; đầu ra là sink giữ merge idempotent hoặc append ghi lặp nếu replay. Đây là mô phỏng at-least-once: crash có thể làm sink đã nhận event nhưng offset chưa commit.

Trong production, merge cần khóa nghiệp vụ và monotonic sequence; append cần deduplication hoặc unique event ID. Engine cục bộ dùng SQLite/LSN để diễn giải, không thay thế Kafka offset thật và PostgreSQL WAL.

## 5. Khó khăn và cách xử lý

Khi triển khai CP3, cần tránh commit offset trong `finally` vì crash phải giữ offset cũ để replay. Em đưa commit vào sau vòng xử lý chỉ khi không xảy ra crash.

Khi tích hợp CP1, tombstone có `value=None`; em kiểm tra loại dict trước khi truy cập payload để tránh lỗi.

Để kiểm tra CP4, em theo đúng thứ tự pause connector, ghi noise, đo lag, resume, heartbeat, drop slot và reclaim.

## 6. Tự đánh giá và sử dụng AI

- CP1: đạt M1.
- CP2: đạt M2.
- CP3: đạt M3 đủ merge replay và append replay.
- CP4: đạt M4.
- CP5: đạt M5.

Em đã dùng Copilot AI để hỗ trợ phân tích TODO, sửa code và kiểm tra kết quả; em đã tự chạy smoke và toàn bộ pytest để xác nhận kết quả. Không sửa engine, test, raw-data hoặc frozen manifest.

## 7. Tài liệu tham khảo

- Hướng dẫn và checkpoint trong `docs/student_guide.md`, `docs/CHECKPOINTS.md`.
- Rubric và quy định nộp trong `docs/RUBRIC.md`, `docs/SUBMISSION.md`, `docs/RULES.md`.
- Không sử dụng nguồn ngoài lab.
- Phần Docker/dbt tham khảo: chưa chạy stretch và không ghi là cộng điểm.
