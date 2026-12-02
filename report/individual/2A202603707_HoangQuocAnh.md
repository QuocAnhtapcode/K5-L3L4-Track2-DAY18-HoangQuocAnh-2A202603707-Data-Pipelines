# Báo cáo cá nhân — Lab 18

Bản dự thảo kỹ thuật có hỗ trợ Codex, dựa trên kết quả chạy cục bộ. Mục 6 ghi rõ phạm vi hỗ trợ.

## 1. Thông tin

| Thông tin | Giá trị |
|---|---|
| Họ và tên | Hoàng Quốc Anh |
| MSSV | `2A202603707` |
| Khóa và track | K5 · L3/L4 · Track2 |
| Mã lớp | K5 · L3/L4 · Track2 |
| Repo bài nộp | https://github.com/QuocAnhtapcode/K5-L3L4-Track2-DAY18-HoangQuocAnh-2A202603707-Data-Pipelines.git |
| SHA-256 của `lab/src/template.py` dùng để chạy test | `02fb108e42a83056a49e9531132f2765615a2449bb4e2c9cedc0266785e186e7` |
| Môi trường | Python 3.13.4, Windows (build 26300), pytest 8.4.2 trong `.venv` |

## 2. Tóm tắt cách làm

M1 đọc cùng một bộ thay đổi vận đơn theo hai cách. Batch truy vấn trạng thái hiện tại của bảng và CDC đọc WAL theo LSN. M2 ghi thay đổi nghiệp vụ và bản ghi outbox trong cùng một giao dịch. Router đọc bản ghi outbox, chọn topic theo loại aggregate và đặt key theo mã vận đơn.

M3 nạp luồng CDC của bảng vận đơn từ JSONL vào broker mô phỏng. Consumer ghi vào sink trước khi commit offset. Bốn lượt đối chứng giữ nguyên dữ liệu đầu vào và thay đổi hai yếu tố là kiểu sink và việc crash rồi replay. M4 đo lag khi slot chậm tiến vị trí xác nhận. M5 kiểm tra schema mới dựa vào phiên bản mới nhất đã đăng ký cho cùng subject. [Mã nguồn](../../lab/src/template.py)

Engine dùng SQLite trong RAM và mô phỏng WAL, replication slot, Kafka và Schema Registry. Crash được tiêm tại một vị trí xác định trong cùng tiến trình. Kết quả đánh giá hành vi của mô phỏng đối với bộ dữ liệu đi kèm Lab 18. [Phạm vi mô phỏng](../../docs/references/README.md)

## 3. Kết quả và bằng chứng

Smoke chạy hết năm milestone. Checker FROZEN xác nhận **17/17 file khớp**. Hai lệnh kiểm thử dưới đây trả về mã thoát `0`. Các lệnh dùng Python trong `.venv`. [Log core](../../lab/results/pytest-core.txt) · [Log edge/FROZEN](../../lab/results/pytest-edge.txt)

```powershell
.\.venv\Scripts\python.exe lab/tools/check_frozen.py
.\.venv\Scripts\python.exe lab/src/template.py
.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -q
.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -q
```

### M1 — Delete Visibility

Nạp 10 vận đơn, cập nhật `LX-HOP-001` qua ba trạng thái và xóa cứng `LX-DEL-001`. Batch trả về **9 vận đơn** và chỉ thấy trạng thái cuối `COD_COLLECTED` của `LX-HOP-001`. Hai cờ `batch_saw_delete` và `batch_saw_intermediate_failed` đều là `False`.

CDC ghi chuỗi `CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED` của `LX-HOP-001`. Với `LX-DEL-001`, CDC trả về một envelope `op="d"` ở LSN 14, có ảnh trước khi xóa trong `before` và `after=null`. Bản ghi tiếp theo là tombstone cùng key và `value=null`. Consumer CDC phải kiểm tra giá trị null trước khi đọc envelope. Kiểm thử M1 với bộ lọc `-k m1` đạt **2/2**. [Log M1](../../lab/results/pytest-m1.txt)

### M2 — Transactional Outbox

Trong ca thành công, `cod_shipments` và `outbox_events` mỗi bảng có **1 dòng**. Khi tiêm `RuntimeError` sau khi ghi vận đơn, cả hai bảng có **0 dòng** và slot đọc ra **0 sự kiện CDC**. Thử thêm ca trùng `event_id` sau một lần commit thành công. SQLite rollback vận đơn mới và WAL của giao dịch thất bại, đồng thời giữ hai dòng đã commit trước đó.

Kiểm tra routing từ bản ghi thực trong outbox cho vận đơn `LX-CP2`. Topic là `logix.outbox.event.Shipment`, key là `LX-CP2`, payload được parse thành đối tượng JSON, hai headers là `event_id=evt-cp2` và `event_type=ShipmentCreated`. Gửi thêm sự kiện cho cùng vận đơn cho kết quả cùng partition **4** và hai offset liên tiếp **0, 1**. Kết quả này minh họa cách giữ thứ tự các sự kiện cùng key trong partition. Kiểm thử M2 với bộ lọc `-k m2` đạt **3/3**. [Log M2](../../lab/results/pytest-m2.txt)

### M3 — Crash-and-Replay Proof

Bốn lượt bắt đầu với broker và sink mới. Trong hai lượt có crash, lần xử lý thứ hai dùng lại broker, consumer group và sink của lượt đó. Điểm tiêm lỗi đặt sau thông điệp thứ tư đã được xử lý và trước khi commit offset.

| Lượt đối chứng | Số dòng | Tổng COD (đồng) | SHA-256 |
|---|---:|---:|---|
| Merge không crash (golden) | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Merge crash rồi replay | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Append không crash | 12 | 7.850.000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| Append crash rồi replay | 16 | 10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

Merge sau replay khớp golden cả số dòng, tổng COD và hash. Merge upsert theo `shipment_id`, giữ trạng thái có LSN mới nhất và dùng dấu xóa để chặn việc khôi phục một vận đơn từ sự kiện cũ. Append giữ một dòng cho mỗi sự kiện ghi dữ liệu, nên ngay cả lượt không crash đã có 12 dòng. So giữa hai lượt append, replay tăng thêm **4 dòng** và **3.050.000 đồng**. [Số liệu bốn lượt](../../lab/results/m3-crash-replay.json)

Kiểm tra trực tiếp ngay sau crash cho thấy append sink đã có 4 dòng và offset của cả 6 partition vẫn giữ ở 0. Replay xong, không còn thông điệp chờ xử lý ở consumer group đó. Bộ kiểm thử cũng xác nhận merge khớp golden khi đổi điểm crash sang 2 hoặc 8 và batch chỉ có tombstone vẫn commit offset. Kiểm thử M3 với bộ lọc `-k m3` đạt **2/2**. [Log M3](../../lab/results/pytest-m3.txt) · [Log edge/FROZEN](../../lab/results/pytest-edge.txt)

### M4 — Replication Slot Hygiene

Tạm dừng connector rồi tạo 12 lượt ghi ở bảng ngoài publication. Lag đo được **50.918 byte**, vượt ngưỡng **32.768 byte** nên cảnh báo bật. Khi đặt ngưỡng bằng đúng 50.918 byte, cảnh báo tắt theo điều kiện so sánh nghiêm ngặt `>`.

Khi connector hoạt động trở lại, heartbeat đưa vị trí xác nhận của slot tiến lên và **lag về 0 byte**. Khi kết thúc việc sử dụng slot, drop slot rồi reclaim giải phóng WAL đang giữ trong mô phỏng, đưa **retained WAL về 0 byte**. Lag đo phần WAL sau vị trí slot đã xác nhận. Retained WAL đo lượng WAL còn lưu. M4 đạt **1/1** trong autograder. [Số đo M4](../../lab/results/m4-m5-observations.json) · [Log core](../../lab/results/pytest-core.txt)

### M5 — Schema Evolution BACKWARD

Kiểm thử bốn schema theo thứ tự trên subject `logix.public.cod_shipments-value`. BACKWARD ở đây kiểm tra khả năng reader mới đọc dữ liệu do writer cũ tạo, theo tập quy tắc giản lược của lab.

| Schema thử | Kết quả | Lý do | Số version trong registry |
|---|---|---|---:|
| v1 | Đăng ký version 1 | Subject chưa có schema | 1 |
| v2 | Đăng ký version 2 | Thêm `cod_fee_vnd` với default `0` | 2 |
| v3 | Từ chối | `customs_clearance_code` bắt buộc và thiếu default | 2 |
| v4 | Từ chối | `cod_amount_vnd` đổi từ `int` sang `string` | 2 |

Hai schema bị từ chối trả về `registered_version=None` cùng tên trường và lý do trong `breaking_fields` và `reasons`. Registry vẫn giữ v2 là bản mới nhất sau hai lần từ chối. M5 đạt **2/2** trong autograder. [Kết quả M5](../../lab/results/m4-m5-observations.json) · [Log core](../../lab/results/pytest-core.txt)

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

- Docker Compose cấu hình Kafka KRaft với vai trò `broker,controller`. Postgres 18 dùng `wal_level=logical` và `max_slot_wal_keep_size=2GB`. Publication chọn các bảng cần phát thay đổi, còn replication slot theo dõi vị trí mà connector đã xác nhận. [Docker Compose](../../docs/references/docker/docker-compose.yml)
- Cấu hình Debezium dùng `topic.prefix=logix`, `plugin.name=pgoutput`, publication `logix_pub`, slot `logix_cod_slot` và `tombstones.on.delete=true`. `heartbeat.action.query` cập nhật bảng heartbeat, còn `signal.data.collection` trỏ đến `public.debezium_signal`. Predicate giới hạn Event Router ở topic outbox. Router lấy key từ `aggregateid` và định tuyến theo `aggregatetype`. [Cấu hình Debezium](../../docs/references/docker/debezium-postgres-connector.json)
- Model dbt dùng `append_new_columns` để bổ sung cột mới vào bảng incremental khi schema của model thêm cột. Bộ lọc `op is not null` loại tombstone trước khi xếp hạng nhưng vẫn giữ sự kiện delete `op='d'`. `row_number()` chọn sự kiện mới nhất theo LSN và timestamp cho mỗi vận đơn trước khi merge, với delete được biểu diễn qua `is_deleted`. [Model dbt](../../docs/references/docker/dbt_fct_cod_settlement.sql)

Phần S1 là đối chiếu cấu hình tham khảo có sẵn. Các phép đo trong báo cáo đến từ engine Python cục bộ. [Phạm vi tham khảo](../../docs/references/README.md)

## 4. Quyết định kỹ thuật

Consumer chỉ commit offset sau khi ghi thành công cả batch. Với mỗi partition đã đọc, offset tiếp theo được tính từ offset lớn nhất cộng một, vì thứ tự xử lý theo LSN có thể khác thứ tự offset. Quyết định này cho phép làm lại cả batch sau crash, kể cả những thông điệp đã ghi vào sink.

Đánh đổi là sink phải chịu được ghi lại. Trong engine, merge dùng khóa vận đơn, LSN và dấu xóa để giữ đúng trạng thái sau replay. Append giữ lịch sử ghi nhưng tạo thêm dòng khi gặp lại cùng sự kiện. Muốn dùng append làm nguồn tính đối soát, cần có bước xử lý trùng và suy ra trạng thái hiện hành trước khi tính tổng.

## 5. Khó khăn và cách xử lý

- Khi cài dependency lần đầu, pip báo lỗi phân giải tên miền `getaddrinfo failed`. Chạy lại cài đặt với quyền truy cập mạng đã cài đúng `pytest==8.4.2` vào `.venv`. `pip check` xác nhận các dependency tương thích.
- Kiểm tra consumer từ offset đã commit khác 0. Hai sự kiện cùng partition được đưa vào broker với thứ tự LSN ngược thứ tự offset. Sau crash, offset đã commit giữ ở 1, sau replay tiến đúng lên 3 và sink giữ sự kiện có LSN lớn hơn. Ca kiểm tra này xác nhận việc lấy offset lớn nhất cho mỗi partition.

## 6. Tự đánh giá và sử dụng AI

| Tiêu chí | Trọng số | Tự kiểm cục bộ |
|---|---:|---|
| M1 | 15 | Đạt ca batch và CDC, có delete, tombstone và lịch sử trạng thái |
| M2 | 20 | Đạt commit, rollback và routing, đã kiểm tra riêng hai headers |
| M3 | 35 | Đạt cả hai tiêu chí, merge khớp golden và append tăng 4 dòng do replay |
| M4 | 15 | Đạt cảnh báo, heartbeat và reclaim |
| M5 | 15 | Đạt hai ca chấp nhận và hai ca từ chối, registry giữ đúng version |

Autograder đạt **10/10**, bộ edge/FROZEN đạt **18/18**. Kết quả tự kiểm được đối chiếu theo tiêu chí kỹ thuật của rubric. Điểm chính thức do TA đối chiếu code, bằng chứng và vấn đáp. Phần thông tin lớp và liên kết bài nộp cần được học viên xác nhận. [Rubric](../../docs/RUBRIC.md) · [Yêu cầu nộp bài](../../docs/SUBMISSION.md)

**Sử dụng AI.** Codex hỗ trợ phân tích đề, triển khai các hàm, chạy lệnh kiểm thử và soạn bản dự thảo kỹ thuật này. Log và số liệu được xuất từ các lần chạy thực tế. Học viên cần đối chiếu lại bằng chứng và trình bày phần báo cáo cá nhân bằng lời của mình trước khi nộp.

## 7. Tài liệu tham khảo

- [Đề Lab 18](../../README.md)
- [Hướng dẫn thực hành](../../docs/student_guide.md) và [các checkpoint](../../docs/CHECKPOINTS.md)
- [Dữ liệu CDC LogiX-VN](../../lab/raw-data/logix_cod_events.jsonl) và [các phiên bản schema](../../lab/raw-data/schema_versions.json)
- [Engine mô phỏng](../../lab/src/pipeline_engine.py) và [phạm vi tài liệu tham khảo](../../docs/references/README.md)
