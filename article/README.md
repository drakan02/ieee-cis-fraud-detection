# Tài liệu tham khảo dự án IEEE-CIS

Kho này đi cùng [SOP dự án IEEE-CIS](../SOP_IEEE_CIS_Fraud_Detection.md). [Ma trận đối chiếu](doi-chieu-nghien-cuu.md) ghi thông số, kết quả và điều kiện so sánh. [Manifest](manifest.json) ghi đường dẫn gốc, phiên bản hoặc commit, tình trạng bản lưu, số byte và SHA-256. Kiểm tra tệp khi cần bằng `sha256sum -c SHA256SUMS` từ thư mục `article/`.

## Lời giải hạng nhất Kaggle

Đọc [hồ sơ FraudSquad](kaggle/FraudSquad-top1.md) để xem hai URL Part 1/2, mốc **0,945884 private ROC-AUC**, các bài giải thích UID và nguồn công khai của Deotte/Yakovlev. Có thể đọc trực tiếp [bài đồng tác giả Deotte lưu từ NVIDIA](kaggle/NVIDIA-Deotte-winning-fraud-solution.html) và [công bố đội thắng từ IEEE CIS](kaggle/IEEE-CIS-newsletter-84.pdf).

[Tải notebook Deotte RAPIDS](kaggle/Deotte-RAPIDS.ipynb) hoặc đọc [bản export mã](kaggle/Deotte-RAPIDS-source.txt). [Bản phản hồi Kaggle API](kaggle/Deotte-RAPIDS-api-response.json) giữ nguồn gốc notebook. Toàn văn Part 1/2, một số notebook của Yakovlev và PDF chứa ảnh leaderboard lịch sử có liên kết trong hồ sơ. Các bản thử tải của các tài liệu đó chưa trả về nội dung hoặc file hợp lệ.

## Bài báo và bản bổ sung

| Bản lưu | Phần đọc cho dự án IEEE-CIS |
|---|---|
| [SCARFF](papers/SCARFF-arXiv-2017.pdf) | Mục 4 và 5 về xử lý lịch sử, hai nguồn nhãn, rolling learner, benchmark và CP@100 |
| [Dal Pozzolo và cộng sự](papers/Dal-Pozzolo-Realistic-Modeling-IEEE-TNNLS.pdf) | Giao thức học từ nhãn trễ và phản hồi điều tra |
| [Hyphatia workshop 2024](papers/Hyphatia-LXAI-2024.pdf) · [Hyphatia journal 2025](papers/Hyphatia-IEEE-OJCS-2025.pdf) | Lọc và gộp dữ liệu, cấu hình SubTab, công thức (3) và Bảng 3 ở journal |
| [SubTab](papers/SubTab-NeurIPS-2021.pdf) · [Phụ lục](papers/SubTab-NeurIPS-2021-supplement.pdf) | Encoder dùng chung, subset, losses và suy luận qua embedding |
| [Nguyen CatBoost–DNN, preprint](papers/Nguyen-CatBoost-DNN-2022-preprint.pdf) · [Journal IEEE Access](https://ieeexplore.ieee.org/document/9882043/) · [Bản đọc do tác giả đăng](https://www.researchgate.net/publication/363689850_A_Proposed_Model_for_Card_Fraud_Detection_Based_on_CatBoost_and_Deep_Neural_Network) | Target cấp thẻ/tài khoản, tập người dùng cũ/mới, bảng train và ROC-AUC từng nhánh. Local PDF là preprint. |
| [Fraud Dataset Benchmark](papers/Fraud-Dataset-Benchmark-arXiv-v3.pdf) | Tập IEEE-CIS trong FDB, splits và Bảng 3 |
| [OpenFE](papers/OpenFE-ICML-2023.pdf) | Mục 5.5 và Bảng 5 đối chiếu feature engineering trên cùng Kaggle |
| [BRIGHT](papers/BRIGHT-CIKM-2022-arXiv-v2.pdf) | Đồ thị chỉ truyền thông tin từ quá khứ và tách tính embedding khỏi inference |

## Repo tác giả

Các bản `.tar.gz` là tài liệu mã nguồn ở commit ghi trong tên file và manifest. Xem danh sách bằng `tar -tzf`. Repo chưa được chạy để tái lập kết quả.

- [SCARFF](repos/SCARFF-edb38c69.tar.gz) · [Entry point Scala](repos/SCARFF.scala) · [StreamingTools](repos/SCARFF-StreamingTools.scala).
- [SubTab](repos/SubTab-aa3ab1b9.tar.gz).
- [Fraud Dataset Benchmark](repos/Fraud-Dataset-Benchmark-f100cb82.tar.gz).
- [OpenFE](repos/OpenFE-3e3bdf9f.tar.gz) · [Repo tái lập OpenFE](repos/OpenFE-reproduce-40c28ec3.tar.gz).
- [Fraud Detection Handbook](repos/Fraud-Detection-Handbook-81cf7d17.tar.gz) · [Validation Strategies](docs/Handbook-validation.html) · [Model Selection](docs/Handbook-model-selection.html).

## Tài liệu hệ thống và dữ liệu

- Flink 1.20 · [Kafka](docs/Flink-1.20-Kafka.html) · [Async I/O](docs/Flink-1.20-Async-IO.html) · [Managed state](docs/Flink-1.20-State.html) · [Checkpointing](docs/Flink-1.20-Checkpointing.html).
- [ClickHouse ReplacingMergeTree](docs/ClickHouse-ReplacingMergeTree.html) · [Docker Compose readiness](docs/Docker-Compose-Startup-Order.html) · [Average Precision của scikit-learn](docs/scikit-learn-average-precision.html).
- [Manifest IEEE-CIS gốc](../data/raw/ieee_cis/acquisition.json).

## Hồ sơ Project 2

- [Báo cáo Project 2](project-history/Project-2.pdf) · [SOP trước đây](project-history/SOP_IEEE_CIS_Flink_Docker.md) · [Data card lịch sử](project-history/IEEE-CIS-data-card.md) · [Ghi chú đọc FraudSquad trước đây](project-history/FraudSquad-reading-notes.md).
- [Ranh giới holdout P2](ranh-gioi-project-2.json) · [Manifest chia tập lịch sử](project-history/ieee-split-manifest.json) · [Báo cáo chốt đánh giá mô hình Project 2](project-history/ieee-model-selection-closure-001.md).

