# Báo cáo cá nhân — Lab 18

Các số liệu dưới đây lấy từ chương trình và log kiểm thử. Người làm bài đã đối chiếu với kết quả ghi tay và xác nhận trùng khớp.

## 1. Thông tin

- Họ và tên: Đồng Ngọc Phúc
- MSSV: 2A202603399
- Lớp: L3A / Track 2
- Repo bài nộp: https://github.com/dnphuc04/K5-L3L4-Track2-DAY18-DongNgocPhuc-2A202603399-Data-Pipelines
- Commit được nộp: Chưa chốt phiên bản nộp.
- Môi trường kiểm tra: Windows, Python 3.14.6, pytest 9.1.1.

## 2. Tóm tắt cách làm

Lab kiểm tra từng phần của pipeline qua năm bài mô phỏng. M1 so sánh trạng thái hiện tại với lịch sử CDC. M2 ghi vận đơn cùng sự kiện outbox trong một transaction rồi định tuyến theo mã vận đơn. M3 đưa sự kiện mẫu vào broker cục bộ và chạy bốn lượt để đo tác động của kiểu sink và replay. M4 theo dõi WAL khi connector tạm dừng. M5 kiểm tra khả năng schema mới đọc dữ liệu cũ. Các phép thử dùng engine cục bộ với SQLite và broker mô phỏng. Kết quả chỉ xác nhận hành vi trong phạm vi mô phỏng của lab.

## 3. Kết quả và bằng chứng

- [Code M1–M5](../../lab/src/template.py)
- [Log kiểm thử chính](../../lab/results/pytest-core.txt) ghi 10 test qua. [Log kiểm thử biên và FROZEN](../../lab/results/pytest-edge.txt) ghi 18 test qua.
- `python lab/tools/check_frozen.py` xác nhận 17/17 file được bảo vệ khớp manifest.

### M1 — Delete Visibility

Batch không chứa vận đơn `LX-DEL-001` và không thấy trạng thái `DELIVERY_FAILED` của `LX-HOP-001`. Luồng CDC có một sự kiện xóa và một tombstone cho `LX-DEL-001`. Các trạng thái của `LX-HOP-001` theo thứ tự là `CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED`.

### M2 — Transactional Outbox

Lượt ghi thành công tạo một dòng trong `cod_shipments` và một dòng trong `outbox_events`. Khi tiêm lỗi giữa hai lần ghi, cả hai bảng đều còn 0 dòng. Lượt kiểm tra trực tiếp phát sự kiện lên `logix.outbox.event.Shipment` với key `CHECK-1`, header `event_id=check` và `event_type=ShipmentCreated`. Autograder xác nhận các sự kiện chung `aggregateid` vào cùng partition.

### M3 — Crash-and-Replay Proof

Thử nghiệm mô phỏng crash sau khi xử lý 4 thông điệp, trước khi commit offset.

| Lượt chạy | Số dòng | Tổng COD (đồng) | SHA-256 |
|---|---:|---:|---|
| Merge không crash (golden) | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Merge crash rồi replay | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Append không crash | 12 | 7.850.000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| Append crash rồi replay | 16 | 10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

Merge sau replay khớp golden ở cả ba chỉ số. So với golden, append không crash có thêm 7 dòng và 5.200.000 đồng. So với append không crash, replay làm tăng thêm 4 dòng và 3.050.000 đồng.

### M4 — Replication Slot Hygiene

Khi connector tạm dừng, WAL lag là 50.918 byte, vượt ngưỡng 32.768 byte. Sau khi mở lại connector và phát heartbeat, lag về 0 byte. Sau khi xóa slot và thu hồi WAL, lượng WAL giữ lại về 0 byte.

### M5 — Schema Evolution BACKWARD

- v1 được đăng ký ở version 1. v2 thêm trường có mặc định và được đăng ký ở version 2.
- v3 bị từ chối vì `customs_clearance_code` là trường bắt buộc mới và thiếu mặc định.
- v4 bị từ chối vì `cod_amount_vnd` đổi kiểu từ `int` sang `string`.
- v3 và v4 đều không được cấp version mới.

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

Bằng chứng trong báo cáo này bao gồm M1–M5. Phần tham khảo Docker/dbt không nằm trong lượt chạy kiểm thử.

## 4. Quyết định kỹ thuật

Consumer áp dụng batch sự kiện CDC vào sink rồi mới commit offset kế tiếp của từng partition. Cách này cho phép đọc lại batch nếu consumer dừng sau khi ghi sink. Sink merge cập nhật theo mã vận đơn và dùng LSN để ngăn sự kiện cũ ghi đè trạng thái mới hoặc khôi phục dòng đã xóa. Sink append thêm một dòng cho mỗi lần áp dụng sự kiện tạo hoặc cập nhật, nên replay làm tăng số dòng. Đổi lại, merge phải giữ thông tin LSN bên cạnh trạng thái vận đơn để có thể xử lý việc đọc lại an toàn. Phép thử đo hành vi at-least-once trong engine cục bộ.

## 5. Khó khăn và cách xử lý

Trong lần chạy kiểm thử, Windows từ chối truy cập thư mục tạm mặc định của pytest. Chạy lại test biên và FROZEN bằng `--basetemp` với một thư mục tạm mới cho kết quả 18 test qua.

## 6. Tự đánh giá và sử dụng AI

Codex hỗ trợ triển khai các TODO M1–M5, chạy test và điền số liệu đối chiếu.

Người làm bài xác nhận số liệu trong báo cáo khớp với kết quả ghi tay. Đối chiếu [rubric](../../docs/RUBRIC.md), bằng chứng cục bộ đã bao phủ cả năm checkpoint. CP1 có delete, tombstone và trạng thái trung gian. CP2 có commit, rollback và định tuyến. CP3 đạt cả đối chứng merge và append. CP4 có số đo WAL trước và sau phục hồi. CP5 có kết quả đăng ký và từ chối theo từng schema. Điểm chính thức còn phụ thuộc vào việc TA kiểm tra code, bằng chứng và phần giải thích.

## 7. Tài liệu tham khảo

- [Đề bài](../../docs/exercises.md) và [rubric](../../docs/RUBRIC.md) của Lab 18.
- [Hướng dẫn học viên](../../docs/student_guide.md) và [engine mô phỏng](../../lab/src/pipeline_engine.py).
