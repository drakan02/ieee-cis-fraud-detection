# Đối chiếu nguồn ngày 15/12/2026

Các đường dẫn trong bảng tính từ thư mục `article/`. [Danh sách ban đầu](original.txt) bảo toàn SHA-256 được ghi trước khi kiểm tra. [Manifest quan sát được](observed-manifest.json) giữ bản mô tả cục bộ trước khi cập nhật. [Bảng thay đổi](changes.json) ghi đủ SHA-256 ban đầu, lúc đọc và sau khi sửa. Danh mục hiện hành chỉ bao gồm bộ tài liệu tham chiếu, không tự băm thư mục lưu chứng cứ này.

| Đường dẫn | Bản đang dùng | Xử lý |
|---|---|---|
| README.md | Hướng dẫn cục bộ về thư viện, có liên kết tới hai phần FraudSquad | Giữ nội dung, cập nhật mã kiểm tra |
| doi-chieu-nghien-cuu.md | Bản tổng hợp nghiên cứu và đối chiếu các pha | Giữ nội dung, cập nhật mã kiểm tra |
| kaggle/FraudSquad-top1.md | Ghi chú cục bộ về kết quả và nguồn cuộc thi | Giữ nội dung, cập nhật mã kiểm tra |
| manifest.json | Bản mô tả hiện có trên máy | Đồng bộ byte và SHA-256 với các tài liệu, giữ bản quan sát được riêng |

Không tìm thấy nội dung ban đầu ứng với bốn hash cũ của thư viện. Việc đồng bộ xác nhận tính nhất quán của bộ tệp trên máy. Không thể suy ra toàn bộ khác biệt về câu chữ từ các hash.

## Khóa chương trình đánh giá P2

- Đã lấy [mã gốc](finalize.p2-001.py.txt) từ `/app/p3/finalize.py` trong image có sẵn `p3-s1-scorer:capacity-history-v2` (ID rút gọn `21d684541853`). Ba image `recall-tested`, `pre-recall` và `p3-s3-scorer:local` cũng trả về đúng hash lịch sử.
- SHA-256 gốc `5c6e594cb77a289e9d0f6163984437975d1884f6cc20d9b9f6b8e5d6057afa54` khớp khóa trong `bundles/p2-001/report-lock.json`. Bản đang làm việc và image `p3-s1-scorer:local` có SHA-256 `390bc706b9ffe9c2222f5e3be74e079fc8d80d3253b36ca1b7991a491e7cb6c7`.
- Khác biệt duy nhất ở dòng 429 là tiêu đề model card. Giữ nguyên mã đang làm việc và điều kiện kiểm tra hash của P2. Chạy `.venv/bin/python -B -m p3.evidence_registry --export-reference runs/reference-new` từ gốc dự án để kiểm tra và trích các tệp khớp khóa, phiên bản phụ thuộc cùng hash bộ dữ liệu, split và bundle. Công cụ dừng nếu thiếu bản trùng khớp. Không chạy lại thao tác mở nhãn báo cáo.
