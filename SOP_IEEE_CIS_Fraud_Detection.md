# SOP IEEE-CIS Fraud Detection Pipeline

Phiên bản 1.2 · 01/12/2026 · Thiết kế triển khai và nghiệm thu

Dự án xây mô hình phát hiện gian lận thẻ cho từng giao dịch IEEE-CIS, rồi đưa mô hình đã khóa phiên bản vào một luồng phát lại gần thời gian thực. Mục tiêu chất lượng là một mô hình tiên tiến có phần cải tiến đo được, vượt điểm private của FraudSquad trên chính benchmark IEEE-CIS và vượt các đối chứng paper trong phép so phù hợp. Kết quả nghiên cứu đo khả năng xếp hạng và chọn giao dịch để điều tra. Kết quả hệ thống đo chất lượng đầu ra, độ trễ quan sát được và khả năng phục hồi trên Docker Compose một máy. IEEE-CIS chứa giao dịch thương mại điện tử thật đã ẩn danh. Thời điểm xuất hiện của từng trường và lịch xác nhận nhãn là giả định của thí nghiệm. [Dữ liệu IEEE-CIS chính thức](https://www.kaggle.com/competitions/ieee-fraud-detection/data)

> **Phạm vi mặc định trên máy cá nhân.** Bản triển khai chạy Kafka, Flink Session Cluster, scorer HTTP dùng bundle có lịch sử, consumer dashboard, SQLite và Cassandra. Producer phát lại CSV test theo khoảng cách timestamp; Flink kiểm tra, chống trùng, tính History A và ghi kết quả cùng diagnostics. Các cấu hình S1, S2 và S3 còn lại phục vụ đối chiếu parity, kiểm tra lưu trữ và benchmark. [Hướng dẫn chạy pipeline](README.md#chạy-pipeline)

## 1. Thứ tự triển khai và cổng bàn giao

| Pha | Công việc | Bằng chứng để qua pha |
|---|---|---|
| M0 | Kiểm chứng dữ liệu gốc và khóa các protocol | Manifest dữ liệu, kiểm tra khóa và join, ranh giới thời gian, chính sách nhãn và danh sách metric |
| M1 | Viết đặc trưng tham chiếu bằng Python và chạy baseline | Feature contract, fixture chống leakage, dự báo theo fold và báo cáo baseline |
| M2 | Xây ứng viên causal và competition, dựng đối chứng từ paper | Ablation cùng ID, OOF theo thời gian, dự báo official test và thí nghiệm nhãn SCARFF offline |
| M3 | Chốt mô hình, calibration, chính sách điều tra và bộ đóng gói | Bundle tái lập được, golden predictions, đánh giá đọc lại bundle và hồ sơ chốt ứng viên |
| S1 | Xây scorer và đường phát lại tối thiểu | So điểm batch với API, đối soát giao dịch đầu vào và quyết định đầu ra |
| S2 | Thêm trạng thái lịch sử, checkpoint, review và vòng phản hồi | Parity Python–Flink, đối soát Kafka–ClickHouse, kiểm tra phục hồi và hai kênh hình thành nhãn |
| S3 | Đo tải và thử lỗi trước khi chốt báo cáo | Kết quả theo từng mức tải, từng kịch bản lỗi, thời gian phục hồi và hướng dẫn replay/rollback |

**Điều kiện bắt đầu S1.** Pha M3 đã khóa một bundle dùng được, một đặc tả feature và quyết định về ý nghĩa của score. Có thể dùng baseline đã xác minh để kiểm tra kỹ thuật nếu ứng viên chưa qua cổng cải tiến. Cổng G-ADV, G-TOP1 và G-PAPER vẫn được ghi theo kết quả thực tế. Giai đoạn M0–M3 chạy bằng Python trên file cục bộ. Contract đặc trưng được định nghĩa trong giai đoạn này để có thể kiểm tra triển khai Flink sau đó.

**Điều kiện kết thúc.** Một người khác có thể dựng lại feature, train và nạp đúng bundle từ cấu hình đã khóa, rồi phát lại workload và kiểm tra ID, score, độ trễ và checkpoint. Kết luận so sánh nghiên cứu chỉ áp dụng cho protocol đã thực hiện. SLO và khả năng phục hồi chỉ áp dụng cho cấu hình và kịch bản đã đo.

### Cổng nghiên cứu và nghiệm thu

| Cổng | Điều kiện đạt | Khi thiếu bằng chứng hoặc không vượt mốc |
|---|---|---|
| G-MODEL | M3 xuất một bundle causal có thể triển khai, có Golden prediction, lineage theo thời gian và score semantics rõ. | Sửa pipeline model trước khi dựng luồng. |
| G-ADV | Ứng viên P2 có ít nhất một cải tiến đã chứng minh bằng ablation, đồng thời vượt baseline mạnh đã khóa. Cận dưới CI 95% của paired AP delta phải lớn hơn 0. ROC-AUC và Recall@1% không giảm, giữ coverage và guardrail ở mục 6. | Giữ bundle đối chứng làm mốc kỹ thuật. Ghi mục tiêu cải tiến chưa đạt. |
| G-TOP1 | ROC-AUC của **bundle causal chọn cho luồng** trên **official private test** phải **lớn hơn 0,945884** ở độ chính xác sáu chữ số theo leaderboard lịch sử. Nếu kết quả mới chỉ hiển thị bốn chữ số, cần ít nhất 0,9460 để xác nhận lớn hơn mốc. Hồ sơ chứa submission ID/hash, run hash, thời điểm chấm và điểm private của cả hai. | Điểm ngang hoặc thấp hơn là `FAIL`. Chưa chấm được private hoặc thiếu bằng chứng định danh nguồn điểm là `BLOCKED`. Điểm public, CV, vượt một thành phần XGBoost và điểm của ứng viên batch có feature transductive là kết quả riêng. Nếu ứng viên batch vượt, ghi thêm `TOP1_BATCH_PASS` cùng hash riêng. |
| G-PAPER | Mỗi paper mục tiêu có trạng thái và contrast riêng. Trên P2, so với các bản thích nghi bắt buộc ở mục 6 bằng cùng cohort và nguồn thông tin. Muốn ghi vượt **kết quả bài gốc**, phải qua P1 cùng tập chấm, cùng target, tập đầu vào, ngân sách và metric, hoặc có kết quả vượt trực tiếp trên official benchmark tương ứng. | Bản thích nghi đạt thì ghi đúng tên baseline. Thiếu cohort, code hoặc phép đo để làm phép so trực tiếp thì trạng thái của phép so gốc là `BLOCKED`. |
| G-FLINK | Luồng qua parity, coverage, checkpoint/restore, SLO và vòng review–labels–retrain ở mục 7–8. | Báo cổng hệ thống độc lập với cổng chất lượng model. |

Dự án đặt mục tiêu đạt cả cải tiến mô hình, vượt mốc Kaggle và vượt các đối chứng paper phù hợp. Kết thúc bản demo và hoàn thành mục tiêu nghiên cứu là hai quyết định nghiệm thu; báo trạng thái từng cổng. Cổng nghiên cứu chỉ đạt khi có số đo, cùng điều kiện đánh giá và provenance. Phép so P2 trên tập đã biết thuộc đánh giá hồi cứu.

### Bằng chứng để đóng từng cổng

| Cổng | Hồ sơ kiểm tra |
|---|---|
| G-MODEL | Hash của code, dữ liệu, fold, feature spec và bundle. Dự báo golden từ tiến trình train, từ tiến trình nạp lại và qua CLI đối soát. Test can thiệp nhãn và feature tương lai. |
| G-ADV | Cùng ID và cùng ngân sách cho baseline mạnh, finalist và từng ablation. Lưu score ghép theo ID, AP/ROC-AUC/Recall@1%, CI theo block, coverage và p95 serving offline. |
| G-TOP1 | Hash **bundle causal**, lịch warm-up và replay official test, file submission 506.691 dòng, bằng chứng Kaggle chấm **private**, mốc 0,945884 và chênh lệch ở độ chính xác khả dụng. |
| G-PAPER | Một verdict cho mỗi nguồn, gắn phiên bản paper/mã, split, target, feature, metric và lý do nguồn hoặc kết quả chưa đủ. Mỗi bản tái dựng có bảng sai khác và paired score khi chạy được. |
| G-FLINK | Replay cùng bundle đã khóa, đối soát theo ID và offset, feature/score parity, timestamp và phiên bản của checkpoint khôi phục, SLO và đối soát review, feedback, nhãn trễ tại đúng cutoff. |

Mỗi hồ sơ liên kết tới `source_id` hoặc đường dẫn trong [kho tài liệu](article/README.md), tới config hoặc manifest của run và tới output đo thực tế. Trạng thái của cổng gồm `NOT_RUN`, `PASS`, `FAIL` và `BLOCKED`. Một cổng có thể có nhiều phép so con, ví dụ kết quả private của bundle luồng và kết quả riêng của bản batch.

## 2. Cơ sở nghiên cứu và giả thuyết

| Nguồn | Phần áp dụng cho pipeline | Bằng chứng phải thu |
|---|---|---|
| FraudSquad, Deotte và Yakovlev | Thử đa dạng họ cây, proxy từ thẻ/địa chỉ/D1, thống kê theo thực thể và kiểm tra nhóm đã thấy/chưa thấy. Notebook RAPIDS ghép train/test cho một số thống kê. Bài thi dùng thêm hậu xử lý lấy điểm trung bình theo UID. | Tách bản chạy trên batch cuộc thi khỏi bản chỉ dùng lịch sử đã thấy. Đo riêng đóng góp của proxy, thống kê, blend và hậu xử lý. |
| SCARFF và Dal Pozzolo | Dùng lịch sử giao dịch, kiểm tra label maturity, đo drift, tách feedback điều tra khỏi nhãn đến muộn. Mã SCARFF công khai chạy Spark/Kafka/Cassandra trên demo nhân tạo. | Thử độ nhạy theo độ trễ nhãn. Dùng fixture và replay để chứng minh không dùng nhãn sớm. Khóa ngân sách, nguyên tắc lựa chọn và độ trễ mô phỏng để dựng vòng feedback bắt buộc. |
| Hyphatia và SubTab | Kiểm tra representation learning sau khi có baseline tabular mạnh. Dùng repo AstraZeneca để kiểm chứng cách tạo subset, encoder dùng chung và gộp embedding. | So trên cùng giao dịch và feature profile. Khóa metric chuẩn vì công thức AUROC của Hyphatia tương ứng macro recall và bài dùng quần thể đã lọc/gộp. |
| Nguyen và cộng sự | Kiểm tra giả thuyết cold-start bằng hai nhánh cho proxy đã thấy/chưa thấy. | Router chỉ dùng lịch sử đã quan sát và cả hai nhánh dự báo `isFraud` theo giao dịch. Phương pháp gốc dùng nhãn cấp tài khoản. |
| Fraud Dataset Benchmark và Fraud Detection Handbook | Dùng loader FDB, benchmark theo thời gian, nhãn trễ và metric theo ngân sách. | Khóa đối chứng theo FDB và chạy bản thích nghi trên cùng ID P2. |
| OpenFE và BRIGHT | Đối chứng feature tự động trên IEEE-CIS và tham khảo cách tính đặc trưng quan hệ chỉ từ quá khứ. | Kiểm tra phép tính theo batch trong P0, availability và prefix-invariance trong P2. |

Kaggle ghi nhận FraudSquad hạng nhất. Bản chụp leaderboard lịch sử ghi điểm private của đội thắng là **0,945884 ROC-AUC**. Deotte công bố mốc làm tròn 0,9459. Điểm 0,944795 thuộc bản trộn đều dự phòng. Đã có mã công khai của một số thành phần, gồm notebook XGBoost của Deotte. Toàn văn hai write-up Part 1/2, bộ cấu hình thắng cuộc đầy đủ và trọng số của bài nộp cuối còn thiếu trong hồ sơ nguồn. Giữ những trường đó ở trạng thái chưa xác minh khi lập ma trận tái hiện. [Bản chụp private leaderboard lịch sử](https://people.cs.ksu.edu/~okerinde/research_presentation/ieee_fraud_detection.pdf#page=4) · [FraudSquad trên Kaggle](https://www.kaggle.com/solution-write-up-documentation) · [Bài của Yakovlev](https://www.kaggle.com/c/ieee-fraud-detection/discussion/111257) · [Bài đồng tác giả Deotte](https://developer.nvidia.com/blog/leveraging-machine-learning-to-detect-fraud-tips-to-developing-a-winning-kaggle-solution/) · [Notebook RAPIDS của Deotte trên Kaggle](https://www.kaggle.com/code/cdeotte/rapids-feature-engineering-fraud-0-96)

Các cấu hình, kết quả công bố và giới hạn tái lập nằm trong [ma trận đối chiếu](article/doi-chieu-nghien-cuu.md). [Danh mục nguồn](article/manifest.json) ghi bản PDF, notebook, repo, đường dẫn gốc, commit và SHA-256. Dùng đúng bản có hash ghi trong manifest khi lập recipe. Trường chỉ biết từ preprint, bản demo hoặc bài trích dẫn phải mang provenance của bản đó.

Đăng ký trước năm giả thuyết chính. Mỗi thí nghiệm cần một thay đổi nhận diện được và một baseline cùng protocol.

1. **H1.** Feature lịch sử quan sát được làm tăng AP và recall theo ngân sách review.
2. **H2.** Blend hoặc stack theo thời gian cải thiện xếp hạng đủ để bù chi phí serving. Kiểm tra cả mô hình đơn đã tune và blend đều.
3. **H3.** Proxy lạnh và proxy đã thấy có mức độ khó khác nhau. Router hoặc phương pháp tự giám sát chỉ được mở rộng khi pilot cho thấy tín hiệu trên các nhóm đã định.
4. **H4.** Ứng viên đã khóa có thể vượt các đối chứng public và điểm private FraudSquad theo đúng giao thức chấm. Kiểm tra riêng bản causal dự kiến chạy Flink và bản batch dành cho competition.
5. **H5.** Cùng giao dịch và thứ tự đến, đặc trưng và điểm offline được tái lập qua Kafka/Flink. Sau lỗi đã đăng ký, luồng vẫn đối soát được quyết định và trạng thái.

## 3. Dữ liệu, nhập liệu và phân quyền đọc

Dữ liệu nguồn được lưu cục bộ trong `data/raw/ieee_cis/`. Tệp `acquisition.json` trong cùng thư mục ghi SHA-256, kích thước và nguồn của 5 tệp CSV và tệp ZIP. Đây là đối chiếu với lần thu nhận đã lưu.

| File | Số dòng dữ liệu dự kiến | Vai trò |
|---|---:|---|
| `train_transaction.csv` | 590.540 | Giao dịch có nhãn `isFraud`, 20.663 dương tính |
| `train_identity.csv` | 144.233 | Identity thưa, khóa `TransactionID` |
| `test_transaction.csv` | 506.691 | Đầu vào bài thi, nhãn chính thức dùng để chấm trên Kaggle |
| `test_identity.csv` | 141.907 | Identity thưa của test |
| `sample_submission.csv` | 506.691 | Schema và thứ tự ID khi xuất submission |

### M0.1 Chuẩn bị dữ liệu

1. Xác minh SHA-256 và số byte của từng file trước khi nhập. Đọc header với schema tường minh. Kiểm tra kiểu dữ liệu, giá trị hữu hạn, số dòng, khóa duy nhất, ID mồ côi, xung đột tên cột và phân tập nguồn.
2. Chuẩn hóa tên `id-NN` thành `id_NN` theo mapping. Left join identity vào transaction với độ bội `1:0..1`. Kiểm tra số dòng và tập ID giữ nguyên. Giữ `identity_present` và quy ước missing theo kiểu. Lỗi schema hoặc ID không giải quyết được phải dừng với báo cáo.
3. Xuất Parquet theo đường dẫn mới. Tách bảng labels và bảng feature event theo `source_split, transaction_id`. Event ID là tên nguồn, split và ID giao dịch. Không dùng nhãn hoặc feature làm thành phần định danh.
4. Với bản nghiên cứu chính, loại các hàng thuộc holdout cũ trước khi ghi kho nhãn làm việc. Phân luồng khi đọc CSV để đảm bảo trainer, metadata EDA, cache và báo cáo nhận đúng phân vùng. Ghi riêng số hàng loại và hash của quy tắc. Bản thô vẫn là bộ Kaggle nguyên gốc.
5. Ghi đơn vị và phạm vi của mọi cột dùng trong model. `TransactionDT` là số giây tương đối. `TransactionID` dùng làm khóa và tie-break. Các trường `card*`, địa chỉ, email, device và UID ghép chỉ đại diện cho thực thể. Không suy ra mã thẻ, danh tính hoặc ngày lịch ngoài dữ liệu.
6. Kiểm tra phân phối theo ngày tương đối và số lượng missing trên vùng được phép. Tách thao tác chuẩn bị dữ liệu khỏi thao tác đọc nhãn. Kaggle test đi vào protocol cuộc thi hoặc replay kỹ thuật không nhãn có mục đích riêng. P0, P1 và P2 có thư mục, quyền đọc, caches, models và manifests riêng.

Đầu ra gồm `dataset_manifest.json`, `schema.json`, `quality.json`, tập giao dịch, tập nhãn có kiểm soát và các hash ID. Unit test dùng fixture độc lập để kiểm tra left join, tên cột va chạm, dòng invalid, nhãn thay đổi và ID/timestamp trùng.

### M0.2 Bảo toàn ranh giới nghiên cứu cũ

Hồ sơ Project 2 đã dùng một lần holdout IEEE-CIS gồm **118.108 giao dịch**. Theo manifest lịch sử, đó là các hàng của `train_transaction.csv` có `TransactionDT >= 12192900`. Trong P2, dùng cutoff này để loại khỏi train, tuning, calibration, chọn ngưỡng và đánh giá chất lượng. Xác nhận số dòng loại khớp bằng ID/thời gian. Lưu quy tắc loại trừ cùng hash dữ liệu gốc, không dựa vào tên thư mục của Project 2. Phần còn lại của labeled train có 472.432 hàng theo số liệu thu nhận và cutoff cũ. Các fold dựng lại từ phần này được gọi là hồi cứu vì đã có nghiên cứu trên cùng dữ liệu nguồn. [Tham chiếu ranh giới Project 2](article/ranh-gioi-project-2.json)

Ở P0 competition chính thức, dùng toàn bộ 590.540 dòng labeled train để tái dựng thành phần theo recipe nguồn đã khóa hoặc refit artifact thi batch, nếu giao thức Kaggle cho phép. Đó là train chính thức của một benchmark có test tách biệt. Artifact P0, feature batch và kết quả Kaggle không đi vào chọn hoặc chấm P2. P1 chỉ đọc tập của bài gốc khi cần tái lập, với khóa protocol riêng và ghi rõ nếu có hàng từng xuất hiện trong đánh giá Project 2.

Kết luận độc lập P2 cần một tập giao dịch có nhãn mới với provenance, cơ chế nhãn và cutoff được khóa trước khi mở. Nếu chưa có tập đó, báo cáo kết quả nghiên cứu là hồi cứu. Điểm chấm chính thức trên Kaggle, nếu lấy được, chỉ hỗ trợ kết luận theo protocol cuộc thi. Không mở một lát cắt mới của dữ liệu đã xem rồi gọi nó là tập xác nhận độc lập.

## 4. Protocol, chia thời gian và kiểm soát leakage

| Protocol | Tập dữ liệu và cách đánh giá | Kết luận có thể báo cáo |
|---|---|---|
| P2 Causal offline | Nhãn gốc `isFraud` theo giao dịch, tập lịch sử được phép, expanding-window. Feature dùng thông tin đã quan sát, preprocessing fit trong fold. | So sánh nội bộ cùng ID và chính sách feature. |
| P0 Competition | Official train/test và luật Kaggle. Ghi rõ artifact causal dùng cho luồng và artifact thi batch, feature availability, phạm vi fit và cách dùng leaderboard. | So private ROC-AUC với FraudSquad cho từng artifact được Kaggle chấm. |
| P1 Paper reproduction | Dùng đúng hàng, target, feature, split, window, metric và thuật toán trong nguồn xác định. | So với bài gốc ở phần tái hiện đủ điều kiện. Bản thích nghi dùng cùng protocol causal để so. |
| P3 Streaming replay | Dùng model, feature, policy đã khóa và danh sách replay có ID/arrival order cố định. | Offline/online parity, coverage, latency, throughput, recovery và reconciliation. |

### M0.3 Chốt cohort và điều kiện chạy

Khóa ba thứ trước khi đọc điểm validation lần đầu. Nguồn dữ liệu và phiên bản gắn với tập ID, điều kiện feature point-in-time, và cấu hình đối chứng cùng metric. P2 chọn một cửa sổ báo cáo có đủ ngày tương đối và đủ fraud cho paired comparison. Ghi độ dài block, số block tương đương có thể quan sát và quy tắc xử lý segment ít mẫu. Nếu cửa sổ dự kiến không đủ cho khoảng tin cậy có ý nghĩa, nới cửa sổ hoặc xác định dữ liệu xác nhận trước khi chấm. Kết quả mô tả vẫn có thể báo, với trạng thái chưa đủ bằng chứng ở G-ADV.

Trong P0, xác minh ở M0 khả năng Kaggle trả điểm private cho late submission và giữ lại bằng chứng truy cập. Chuẩn bị candidate theo M2–M3 kể cả khi điều kiện chấm chưa có. File submission và hash vẫn là đầu ra. Trạng thái G-TOP1 chờ đúng bằng chứng chấm; người thực hiện chỉ được nộp khi có quyền trên Kaggle.

### M0.4 Khóa temporal folds

- Sắp xếp theo `(TransactionDT, TransactionID)`. Chọn mốc theo thời gian/quantile trên tập đủ điều kiện. Mỗi timestamp chỉ xuất hiện một phía của cutoff và khoảng thời gian dùng dạng `[start, end)`.
- Kế hoạch ban đầu trên vùng đủ điều kiện là khoảng 70% development, 10% calibration, 10% policy và 10% cửa sổ báo cáo hồi cứu khóa trước khi train. Tạo tối thiểu ba outer folds mở rộng trong development. Mỗi fold có inner train và inner validation theo thời gian để tune, early stop và chọn feature. Khóa trước tiêu chí tối thiểu có cả hai lớp và đủ giao dịch fraud theo nhóm cần báo cáo. Điều chỉnh số fold hoặc mở rộng khoảng trước khi chạy nếu thiếu hỗ trợ.
- Tại cutoff mô phỏng `T`, training phải thỏa `event_dt < T` và `label_available_dt <= T`. Độ trễ chính là `7 × 86400` giây, độ nhạy 0/1/7/14 ngày chạy trên development. Khi giả lập `delay=0`, quy tắc `event_dt < T` vẫn giữ. Nhãn chưa chín là pending và không tham gia supervised fit.
- Giữa các phần chọn mô hình, calibration, policy và chấm báo cáo, chỉ sử dụng nhãn đã chín tại thời điểm quyết định. Dùng khoảng đệm hoặc lọc theo thời điểm khả dụng, rồi ghi số hàng và số dương tính thực tế. Nhãn của outer validation chỉ phục vụ đánh giá fold sau khi store giải phóng theo snapshot tham chiếu. Inner validation quyết định tham số và số vòng, sau đó refit vùng train hợp lệ với số vòng đã khóa trước khi tạo dự đoán outer.
- Preprocessing, category vocabulary, imputer, scaler, PCA nếu có, target encoder, supervised feature selection và resampling đều fit trên dữ liệu được phép của từng fold. Thống kê lịch sử cập nhật được từ event không nhãn đã đến, gồm cả giao dịch trước đó của cửa sổ validation đang phát lại. Cache có khóa dataset, spec, fold, cutoff và lịch đến. Refit sau khi khóa recipe giữ cùng nguyên tắc eligibility.
- Lưu `split_manifest.json`, ID/hash từng phần, thứ tự replay, cutoff, số nhãn hợp lệ, cỡ mẫu, số fraud, seed và phiên bản. Trước khi score cửa sổ báo cáo, khóa cohort, family/recipe, policy, metric và bootstrap. Ghi lại mọi lần mở điểm. Kết quả nhìn rồi điều chỉnh được xếp là exploratory.

## 5. Đặc trưng bằng Python trước

### M1.1 Các profile và nhóm ablation

| Nhóm | Biến và cách tính |
|---|---|
| Core | Amount, ProductCD, categorical thẻ/địa chỉ/email/device đã định kiểu, identity flag, missingness theo cột/nhóm đã khai báo và thời gian tương đối. Public identity được prejoin với giả định có sẵn tại lúc score. |
| Snapshot | Thêm trường C/D/M/V và identity trong hàng Kaggle, có đánh dấu nguồn và khả dụng chưa được quan sát. Chạy Core song song làm đối chứng quan trọng. |
| History A | Một proxy `card1 + addr1`. Count, sum/mean amount, độ lệch, gap và missingness history theo cửa sổ 1 giờ, 24 giờ và 7 ngày. |
| History B | Đo thêm candidate proxy dùng `floor(day − D1)` và các khóa card–email/card–device. Định nghĩa riêng từng khóa, thống kê coverage và collision bằng proxy diagnostics. |
| Encodings | So train-only frequency/unknown với past-only count theo event. D normalization chỉ từ trường của hàng hiện tại và quy tắc đã khóa. Hậu xử lý trên toàn bộ tập chấm chỉ thuộc protocol Competition. |

Snapshot là một giả định về availability, cần báo kết quả Core để định lượng phụ thuộc vào các trường ẩn danh. Mỗi đặc trưng có `name`, `dtype`, `source_columns`, `availability`, `window`, `missing_policy`, `encoding_fit_scope`, `spec_version` và `state_version`. Ghi thứ tự vector và hash. Chọn biểu diễn số và quy tắc làm tròn ổn định giữa Python và Java. Ghi rõ sample/population standard deviation, đơn vị, điều kiện missing và giới hạn sai số trước khi so parity.

### M1.2 Quy tắc point-in-time

Với giao dịch `e`, cửa sổ độ dài `W` dùng các bản ghi cùng proxy đã đến trước `e`, có thứ tự `(dt, id) < (e.dt, e.id)` và `dt >= e.dt − W`. Cận trái được tính vào cửa sổ. Cùng timestamp chỉ nhận ID nhỏ hơn nếu event đó đã đến. Tính đặc trưng rồi mới cập nhật state của `e`. Khi proxy thiếu, trả về history missing thay vì đưa các giao dịch thiếu khóa vào cùng một state. Duplicate hợp lệ chỉ cập nhật một lần. Cùng event ID nhưng payload nghiệp vụ khác phải được báo xung đột.

Chạy Python reference theo hai thứ tự. Replay chuẩn sắp theo `(TransactionDT, TransactionID)`. Replay lệch thứ tự đọc một arrival schedule có seed, source offset và mốc watermark mô phỏng đã khai báo. Trên cửa sổ báo cáo, warm-up dùng các event nguồn đủ điều kiện và quan sát được từ trước cutoff. Feature hiện tại phải được tính lại đúng khi sửa lịch đến. Event đến sau quá hạn phát `DEFER_TOO_LATE` và không sửa state history đã dùng cho các quyết định trước.

Bộ fixture tối thiểu bao phủ cùng timestamp khác ID, đúng và sát mép cửa sổ, bản ghi tương lai đến sớm, bản sao đến muộn, cùng ID khác payload, missing proxy, null/NaN, cold-start và warm-up. Thêm hoặc đổi event tương lai không làm đổi prefix đã chấm. Đổi hoặc bỏ nhãn không làm đổi ID, feature hoặc score của bundle đã đóng băng. Golden fixtures lưu cả expected feature, mask và case làm thay đổi trạng thái. Lúc này chỉ cần Python, Parquet và đầu ra chuẩn, không cần Flink hay Docker.

## 6. Baseline, thí nghiệm và tiêu chí chọn mô hình

### M1.3 Baseline bắt buộc

- **B0.** Tỷ lệ lớp dương chỉ tính trên train fold và logistic regression có preprocessing chuẩn để kiểm tra pipeline và hiệu quả của mô hình đơn giản.
- **B1.** XGBoost, LightGBM và CatBoost snapshot, trên cùng outer ID, feature policy và mục tiêu AP. Encoder tùy family được fit lại theo fold. Chạy tối thiểu một đối chứng Core đầy đủ.
- **B2.** Mô hình đơn mạnh nhất trên development từ B1 theo recipe đã khóa. Dùng B2 làm control cho feature và ensemble sau khi đo.
- **B3.** Winner-inspired causal. Dùng cùng họ cây, nhưng history/UID transition tuân thủ mục 5. So cùng family với và không có từng nhóm feature trước khi blend.

### M2.1 Thứ tự thử

1. Với từng family, chạy cấu hình cố định có giới hạn tài nguyên rồi tune có ngân sách ngang bằng được báo cáo. Ngân sách khởi đầu là tối đa 20 trials mỗi family, 2 thread mỗi fit, seed chính 42. Chạy lại tối đa ba finalist với seed 42, 2026 và 3407 nếu ngân sách cho phép. Ghi elapsed time, peak RSS, số cây, số trial hợp lệ, version thư viện và hash config. Nếu reducer phải dừng sớm do tài nguyên, lưu kết quả như một phần ngân sách đo được và giữ so sánh trên tập ID chung.
2. Chạy ablation ở cùng recipe control B2. Đo snapshot với từng nhóm thêm vào, dùng full profile làm đối chứng khi bỏ một nhóm đã chọn. Ghi AP, ROC-AUC, recall/precision theo ngân sách và tài nguyên, kể cả kết quả âm.
3. So equal-weight blend, blend trọng số không âm tổng bằng 1, sau đó logistic stack. Mọi meta-feature là score ngoài fold từ base model được fit trước thời điểm dự báo. Đánh giá stack trên fold muộn dùng meta-model fit từ các fold trước và nhãn đủ tuổi. Ghi fit lineage từng hàng, thứ tự thành phần và hash. Warm-up cho fold stack đầu tiên được ghi là chưa có đủ OOF quá khứ.
4. Dựng các bản thích nghi bắt buộc ở mục M2.5 sau baseline mạnh. Chạy một fixture hoặc fold để xác minh triển khai, sau đó chạy các baseline đủ điều kiện trên toàn các fold/ID so sánh. Chỉ mở rộng các biến thể challenger từ một pilot có paired delta dương và đủ coverage/chi phí.
5. So code Kaggle trên CPU/GPU theo tài nguyên và môi trường khóa riêng. Lưu source/notebook version, phụ thuộc và lý do từng khác biệt. Dùng một pipeline riêng cho các ablation UID toàn cục, GroupKFold theo tháng và hậu xử lý UID. Báo thành phần tái hiện được, điểm official nếu chấm được và các thông số còn thiếu. Chọn finalist bằng kiểm định local đã khóa, sau đó chỉ dùng điểm private để đối chiếu mục tiêu G-TOP1.

Ranh giới default của thử nghiệm là dữ liệu đủ điều kiện tại mục 3. Chi phí được đo cả thời gian train và score, dung lượng bundle, thời gian cold load, latency batch=1 và batch nhỏ, RAM và mức song song. Dùng kết quả chi phí để chọn mô hình nằm trong cổng vận hành dự kiến trước khi đưa sang S1.

### M2.2 Metric và báo cáo

- **Primary** là `average_precision_score` trên điểm liên tục chuẩn cùng ID. Báo AP toàn vùng OOF và từng fold. Trình bày ROC-AUC song song, cùng số fraud và coverage. Phân biệt AP với diện tích PR tính bằng nội suy hình thang. [Định nghĩa AP của scikit-learn](https://scikit-learn.org/stable/modules/generated/sklearn.metrics.average_precision_score.html)
- **Khả năng điều tra** đo Recall@1% và Precision@1% mỗi ngày tương đối là mốc chính. Báo thêm 0,5% và 2%. Xếp giảm dần theo score, tie-break theo ID, chọn `floor(budget × số giao dịch hợp lệ trong ngày)`. Báo chỉ số gộp theo tổng cơ hội review/positives và theo ngày. Đây là phép xếp hạng hồi cứu sau khi đã thấy cả ngày. Chính sách streaming dùng ngưỡng đã khóa từ trước và báo lượng review thực tế.
- **Calibration và policy** xuất Brier, log loss, reliability bins, precision, recall, FPR và confusion matrix ở ngưỡng đã chọn. Báo tỷ lệ pending và deferred riêng, với mẫu số toàn bộ hoặc đã có nhãn được nêu rõ. Deferred không được thay bằng score bằng 0 hoặc nhãn âm.
- **Segments** gồm proxy đã thấy/chưa thấy theo history, thiếu proxy, có/thiếu identity, ProductCD, nhóm amount và khối thời gian. Khóa ngưỡng hỗ trợ mẫu trước khi đo. Với nhóm không đủ hai lớp, ghi số dòng/số dương tính và lý do AUC/AP không đủ điều kiện diễn giải.
- **Bất định** dùng paired moving-block bootstrap theo ngày tương đối với cùng resample cho hai arm. Mốc khởi đầu 7 ngày và 2.000 resamples, khóa dựa trên development. Báo số block hiệu dụng, paired delta và 95% CI. Chọn một contrast primary trước cửa sổ báo cáo, đánh dấu các contrast còn lại là thăm dò nếu không điều chỉnh multiplicity.

### M2.3 Thí nghiệm vượt FraudSquad trên Kaggle

1. **Khóa mốc của bài thi trước khi fit.** Dùng đúng competition IEEE-CIS, ROC-AUC, private split và lịch sử leaderboard. Xác minh đường late submission và khả năng nhận điểm private ở thời điểm chạy. Lưu độ chính xác thực tế của mốc thắng. Phân biệt thành tích so điểm với thứ hạng chính thức của cuộc thi đã kết thúc.
2. **Xây thang đối chứng.** Chạy notebook XGBoost của Deotte theo recipe xác minh được, các arm public CatBoost/LightGBM khi đủ đầu vào, trộn đều và tái dựng stack theo mô tả công khai. Ghi phần suy luận ở từng arm. Thêm XGBoost+OpenFE từ bài ICML 2023. Dùng ∆ROC-AUC trên cùng local validation để chọn nâng cấp, rồi đưa ra phép so trên Kaggle sau khi đã khóa. [Thông số và độ phủ mã nguồn](article/doi-chieu-nghien-cuu.md).
3. **Xây ứng viên competition tiên tiến.** Kết hợp feature winner đã kiểm chứng với hai nhóm cần ablate: đặc trưng quan hệ theo thực thể và tự động tạo feature theo OpenFE, rồi học blend/stack có kiểm soát. So fold/seed ensemble, feature set bổ sung, rank blend với score blend, và có/không có hậu xử lý UID. Đo cả người dùng proxy mới và proxy đã thấy. Các phép dùng toàn batch test không nhãn chỉ chạy nếu điều kiện cuộc thi cho phép. Tách thời điểm tạo feature và tách fold khi diễn giải điểm local.
4. **Khóa trước khi chấm.** Chọn finalist bằng các split tiến theo thời gian, có ít nhất train 4 tháng, cách 1 tháng, chấm 1 tháng, và train 2 tháng, cách 2 tháng, chấm 2 tháng nếu cohort đủ. Đối chiếu thêm GroupKFold tháng cho bản tái dựng. Đăng ký trước artifact baseline và một finalist chính, ID/hash feature và submission. Dự đoán đủ 506.691 giao dịch, đúng thứ tự/ID và schema mẫu, giá trị hữu hạn trong [0,1]. Chuẩn bị file để chủ dự án nộp theo quyền Kaggle. Mọi lần chấm bổ sung sau khi nhìn private được ghi riêng với lý do.
5. **Ghi kết luận.** Báo điểm private của finalist thi batch theo cùng mốc lịch sử. So với từng đối chứng có điểm private truy xuất được ở cùng benchmark. Nộp một submission riêng cho đúng bundle causal đã khóa ở M3 để kiểm tra G-TOP1. Tạo score official test bằng replay tiến theo thời gian trong Python, giữ đúng tính khả dụng và hash của bundle dự kiến đưa lên Flink. Khóa lịch warm-up, nguồn giao dịch được phép, toàn bộ thứ tự replay và phép chuyển score sang miền [0,1]. Nếu cần ánh xạ cho ranking score, chọn hàm đơn điệu đã khóa trên development để giữ thứ tự. Lưu artifact thi batch ở một kết quả riêng. Mọi refit cho riêng competition là một artifact mới và mang kết quả riêng.

### M2.4 Ứng viên causal có lịch sử đa quan hệ và trọng số theo ngữ cảnh

- **Nhánh giao dịch.** CatBoost hoặc family mạnh nhất dùng snapshot và trạng thái missing/quality; giữ vai trò đối chứng cho cold-start. **Nhánh lịch sử.** GBDT dùng nhiều proxy và cửa sổ 1 giờ, 24 giờ và 7 ngày. Tạo velocity, recency, độ lệch amount, số thiết bị đã quan sát trên proxy thẻ và số proxy thẻ cùng gặp trên thiết bị có tín hiệu đủ cụ thể. Bỏ cạnh thiếu và quy định trần đối với khóa chung quá rộng như email domain phổ biến. Chỉ tính từ cạnh đã đến, có event-order nhỏ hơn event đích. So trước hết thống kê quan hệ có trạng thái hữu hạn. Nếu mở pilot neural, cache embedding theo cutoff và kiểm tra prefix-invariance như feature thường.
- **Kết hợp có học.** Dùng trọng số softmax theo ngữ cảnh từ độ phủ history, mức missing và quality đã quan sát; lắp trên OOF tiến theo thời gian, có regularization và fallback về nhánh giao dịch khi thiếu dữ liệu. Tối ưu log loss cho tầng kết hợp và chọn bằng AP của fold validation hợp lệ. Đối chiếu mô hình đơn, blend đều, blend trọng số cố định, logistic stack, cổng cứng seen/cold và trọng số động. Cùng một tập ID cho mọi arm, kể cả cold/unknown.
- **Ablation bắt buộc.** Đo snapshot → một proxy → nhiều proxy → thống kê quan hệ → kết hợp theo ngữ cảnh. Sau khi có finalist, bỏ lần lượt từng khối và so cùng feature profile, budget, folds và số lần huấn luyện. Thử SubTab/MLP ở mục riêng để phân biệt lợi ích biểu diễn với lợi ích do có thêm feature. Không đưa artifact nặng vào luồng nếu quality delta không đủ, parity không qua hoặc SLO không đạt.
- **Tham số khởi đầu do nhóm nghiên cứu đặt.** Baseline tree thử depth XGB/CatBoost thuộc 4–10, LightGBM 31–127 lá, LR 0,02–0,10, regularization và early stopping theo inner fold. Pilot history so một proxy và tối đa ba loại proxy, cùng giới hạn lịch sử. Pilot kết hợp dùng các ô regularization đã khóa trên inner/earlier folds, với cùng số lần thử cho các cách blend. Ghi CPU/GPU giờ, wall-clock, memory và latency. Tách số tác giả công bố từ [ma trận nguồn](article/doi-chieu-nghien-cuu.md) khỏi không gian tune của dự án.

### M2.5 Đối chứng bắt buộc từ các bài báo

| Bài nguồn | Phép so trực tiếp P1/P0 khi đủ điều kiện | Đối chứng P2 trên cùng giao dịch |
|---|---|---|
| Hyphatia/SubTab | Tái dựng đúng hàng gộp/train/test và cách chọn threshold. Tính metric của paper bằng công thức (3) và công bố ROC-AUC chuẩn riêng. Muốn vượt kết quả công bố cần vượt 67,44% theo metric nguyên gốc trên cohort tương ứng. | SubTab+MLP theo cấu hình biết được, MLP không pretrain và XGBoost mạnh cùng feature profile. Khóa một đối chứng SubTab tốt nhất bằng development. |
| Nguyen | Tái dựng nhãn cấp tài khoản và tập seen/unseen, với cùng phép tạo UID và split. So từng nhánh đúng cohort với ROC-AUC 0,974 và 0,84. | CatBoost/DNN router causal với nhãn giao dịch. So AP toàn cohort và kiểm tra seen/unseen cùng tiêu chí. |
| FDB | Dùng loader đúng phiên bản, khóa đúng tập test và 67 feature của FDB. Kiểm tra các baseline mở và đặt mốc công bố cao nhất 0,940 ROC-AUC trên đúng giao thức FDB. | Đưa feature/recipe khả thi và các baseline mở vào expanding-window chung. |
| OpenFE | Đối chiếu trên official private split với XGBoost+OpenFE khoảng 0,936 ROC-AUC. Lưu code và precision của điểm thực tế. | So XGBoost có và không có tập feature được OpenFE chọn trong inner fold. Mỗi phép biến đổi phải có point-in-time semantics. |
| SCARFF và Dal Pozzolo | CP@100, throughput và latency của paper chỉ so trực tiếp khi có cùng điều kiện, bao gồm dữ liệu gốc và đối tượng là thẻ. | Delayed-only, feedback-only và blend RF/BRF ở mục 7. So với finalist bằng cùng lịch nhãn, ngân sách và metrics AP/Recall@1%, thêm `ProxyPrecision@K` cho thí nghiệm review. |

Đăng ký contrast chính của P2 với baseline mạnh nhất trên development và báo từng baseline bắt buộc trên cùng cửa sổ. Muốn kết luận vượt từng baseline P2, kiểm định paired theo block với hiệu chỉnh Holm cho họ contrast đã khóa, giữ guardrail và coverage. Paper dùng dữ liệu ngoài IEEE-CIS như BRIGHT định hướng kỹ thuật và kiểm tra leakage. Nếu mốc công bố làm tròn, điểm bằng độ chính xác đã công bố chỉ cho phép kết luận ngang theo độ chính xác đó.

Dùng một lock riêng cho P1 tái lập đúng benchmark dù hàng có thể trùng dữ liệu từng đánh giá ở Project 2. Ghi reuse và giữ chấm một lần cho recipe đăng ký. Baseline nào thiếu input bắt buộc thì xuất ma trận trường chưa xác minh và kết quả bản thích nghi. Mục tiêu so trực tiếp với bài gốc vẫn `BLOCKED` cho nguồn đó.

### M2.6 Ma trận ablation và thứ tự chạy

| Thứ tự | Phép thử | Điều kiện quyết định |
|---|---|---|
| A0 | Snapshot và Core với từng family cây. Các baseline paper chạy cùng cohort, gồm pipeline tái dựng thích hợp với P2. | Chọn control mạnh nhất bằng OOF P2 trên cùng ID. Khóa feature profile và ngân sách trước A1. |
| A1 | Thêm lịch sử một proxy rồi đa proxy, giữ cố định recipe family và các feature snapshot. | Báo paired AP, Recall@1% và mức missing/cold. Chạy đối chứng cùng family và cùng số trial để thấy riêng ảnh hưởng của history. |
| A2 | Thêm quan hệ thẻ–thiết bị/địa chỉ với dữ liệu trước thời điểm chấm. Thử thêm một biến thể giữ nguyên feature nhưng bỏ cạnh quá phổ biến. | Gain cần xuất hiện cùng kiểm tra prefix-invariance, giới hạn state và hiệu năng của nhóm đủ lịch sử. Lưu thất bại và lý do dừng. |
| A3 | Blend đều, blend tĩnh, router cứng và soft gate trên cùng base OOF scores. | So phần thêm do gate bằng cách giữ nguyên base bundle. Kiểm tra fallback cho thiếu history và so chi phí inference. |
| A4 | Chốt finalist, bỏ từng nhóm đã chọn và chạy sensitivity với label delay, seed và replay order đã đăng ký. | Một contrast chính trên cohort khóa. Mọi kết luận so với paper và top 1 dẫn riêng tới G-PAPER/G-TOP1. |

Mỗi bước lưu cấu hình và score ngoài fold. P2 chỉ dùng OOF train từ trước thời điểm cần score. Cache của P0, P1, P2 có namespace khác nhau. Artifact được phép đưa sang S1 là bundle M3 có thể tính mọi feature theo input đã có tại thời điểm quyết định.

### M3.1 Chốt bundle và chính sách

1. Chọn baseline mạnh nhất trên development theo AP. Khóa challenger bằng cùng protocol và kiểm tra guardrail. Mốc ban đầu để nhận challenger là AP, ROC-AUC và Recall@1% không giảm về point estimate trên cửa sổ báo cáo, coverage đầy đủ và mức giảm recall ở nhóm đủ hỗ trợ không quá 2 điểm phần trăm. Muốn báo cải thiện có bằng chứng thì cận dưới 95% CI của primary AP delta phải lớn hơn 0 trên cohort đã đăng ký. Trên cohort hồi cứu, kết luận vẫn giới hạn ở cohort đó. Nếu cổng không qua, dùng baseline đã được kiểm tra để làm mốc kỹ thuật và giữ G-ADV ở trạng thái chưa đạt.
2. Fit lại mô hình hoặc meta-model chỉ bằng công thức refit đã khóa và dữ liệu đủ tuổi trước calibration. Giữ base cùng một phiên bản khi chấm calibration, policy và báo cáo. Fit sigmoid hoặc isotonic bằng score ngoài quá trình fit base, so với phương án raw trên phần kiểm tra tách thời gian đã khai báo. Chỉ dùng ước lượng xác suất khi phương án calibration qua Brier/log loss đã đăng ký và sai khác ranking đạt guardrail. Với raw ranking score, tách trường score và probability.
3. Chọn threshold trên cửa sổ policy đã định và báo recall, precision, FPR, review rate. Chọn quy tắc rõ khi score bằng ngưỡng và khi không có score. Target review 1% là ngân sách mong muốn. Một ngưỡng một giao dịch không bảo đảm mỗi ngày đúng 1%. Nếu cần quota cứng, thiết kế policy có trạng thái và benchmark riêng.
4. Freeze bundle kèm artifact model/preprocessor/calibrator, feature spec và ordered schema, vocab, contract score, policy reference, dataset/split hashes, seed, commit, dependency lock và SHA-256. Lưu đầu ra golden có đủ missing và category lạ. Dùng định danh bundle bất biến. Đọc lại artifact trong tiến trình sạch và so từng score với runner gốc. Khi champion chưa đáp ứng calibration, dùng bản score-only/shadow hoặc baseline có policy hợp lệ đã chốt.
5. Đóng pha M3 bằng báo cáo lựa chọn, model card, ma trận protocol và lệnh tái lập từ đầu. Chỉ xuất data và artifact cho phép theo điều kiện sử dụng. Dataset thô và fitted artifacts giữ cục bộ.

Đề xuất giao diện CLI để triển khai trong repo này. Các lệnh là hợp đồng đầu ra của từng pha.

~~~text
p3 data verify   --raw data/raw/ieee_cis
p3 data prepare  --config configs/data.yaml --out runs/prepared-001
p3 data split    --config configs/protocol-causal.yaml --out runs/split-001
p3 features make --config configs/features-core.yaml --out runs/features-001
p3 model run     --config configs/experiments/xgb-baseline.yaml --out runs/xgb-001
p3 model compare --config configs/comparisons/causal-001.yaml --out runs/comparison-001
p3 bundle verify --bundle bundles/model-001 --fixtures tests/fixtures/golden-score.json
~~~


## 7. Dựng luồng sau khi chốt mô hình

Đường chính gồm một job Java/Flink sở hữu đặc trưng và quyết định, một dịch vụ score Python nạp bundle bất biến và một consumer analytics. Dùng Kafka KRaft, Flink, scorer và ClickHouse trong Docker Compose. Một job Flink giữ cả feature và decision ở giai đoạn đầu để giảm một chặng Kafka phải đợi commit. Event đặc trưng có thể được xuất theo cấu hình cho parity. Chỉ tách feature và decision thành job riêng khi có nhu cầu scale, chia quyền sở hữu hoặc replay từng chặng đã đo.

~~~mermaid
flowchart LR
    A["Replay từ snapshot IEEE-CIS"] --> B["Kafka transactions"]
    B --> C["Flink validate, dedup và history"]
    C --> D["Flink gọi scorer và áp dụng policy"]
    D <--> E["Scorer Python và bundle khóa phiên bản"]
    D --> F["Kafka decisions"]
    F --> G["Analytics consumer"]
    G --> H["ClickHouse raw và canonical"]
    C --> I["Kafka diagnostics"]
    D --> I
    F --> R["Flink lập danh sách review theo ngày"]
    R --> Q["Điều tra hoặc mô phỏng feedback"]
    Q --> J["Kafka review feedback"]
    L["Nguồn nhãn trễ mô phỏng"] --> N["Kafka delayed labels"]
    J --> K["Evaluator và trainer theo cutoff"]
    N --> K
    H --> K
    K --> T["Candidate bundles và kiểm tra trước activate"]
    T --> E
~~~

### S1.1 Contract và định danh

| Đối tượng | Nội dung bắt buộc |
|---|---|
| Transaction `p3.transaction.v1` | `dataset_id`, `run_id`, `event_id`, `source_split`, `transaction_id`, `transaction_dt`, timestamp event-time kỹ thuật, source sequence, identity flag, attributes đã whitelist. Payload inference chỉ chứa feature nguồn. |
| Feature `p3.feature.v1` | Envelope, `feature_spec_hash`, `feature_order_hash`, `state_version`, history policy, proxy và warm-up status, vector và missing mask. |
| Decision `p3.decision.v1` | `decision_id` ổn định theo dataset/run/event/model/policy, revision, model/bundle/feature/policy version, source coordinates, score semantics, score và probability nullable, action, status, reason codes, attempts và các timestamp vận hành. |
| Label `p3.label.v1` | Dataset/run/event key, nhãn, thời điểm khả dụng, nguồn, revision. Evaluator có quyền đọc và sử dụng snapshot nhãn đã khai báo. |
| Diagnostic `p3.diagnostic.v1` | Tọa độ Kafka, run, event ID nếu có, reason code, stage và payload hash. DLQ lưu thông tin đủ để xử lý lại trong kênh hạn chế truy cập. |

Dùng namespace Kafka riêng cho từng deployment/test khi cần cô lập và khóa topic/partition count vào run manifest. Raw key là `event_id` để lặp cùng ID về cùng partition. Sau validate/dedup, Flink repartition theo `(run_id, entity_proxy)` cho history. Đầu vào qua nhiều partition có lịch đến thực tế riêng. Với kiểm thử parity, ghi thứ tự tại cửa vào operator history hoặc dùng nguồn một partition cho fixture. Với replay chuẩn nhiều partition cần chứng minh ordering theo proxy, hoặc đối chiếu bằng đúng arrival trace đã quan sát ở job. Giữ timestamp event-time kỹ thuật tách khỏi mốc wall-clock dùng đo độ trễ.

### S1.2 Model service và async decision

1. Scorer cung cấp `GET /health/live`, `GET /health/ready`, `GET /v1/models/{version}/metadata` và `POST /v1/predict`. Readiness chỉ qua sau khi load đúng bundle, đối chiếu hash, kiểm tra version và chạy golden self-test. Request chỉ định model version, event ID, feature hash và dữ liệu đúng schema. Response tách `score`, `fraud_probability` và `score_semantics`, có model/bundle ID thực dùng.
2. Scorer là hàm thuần theo bundle đã khóa. Kiểm tra sai hash/dtype/thứ tự vector, category lạ, null, NaN/Inf và miền hợp lệ của xác suất. Cùng input và bundle cho cùng score trong tolerance. HTTP path không có quyền ghi ClickHouse hay đọc nhãn.
3. Async call có deadline tổng dự kiến 1.500 ms, tối đa hai lần gọi tính cả lần đầu, queue hữu hạn và retry giới hạn bởi thời gian còn lại. Retry lỗi mạng thoáng qua, 429, 502, 503 hoặc 504 nếu còn budget. Lỗi contract/config phân loại riêng. Giữ nguyên version giữa các attempt. Bắt mọi race timeout/callback bằng một cơ chế complete-once và ghi số attempt. Chặn kết quả trả về sau deadline ghi đè decision.
4. `SCORED` có score hợp lệ. Với probability và policy đã khóa, action có thể là `PASS` hoặc `REVIEW` theo ngưỡng. Với ranking score ở shadow, phát score, probability null và action `SHADOW`. Lỗi scorer, feature contract hoặc late event sinh terminal decision `DEFER` với status/reason riêng và score null. Payload hỏng trước khi xác định giao dịch hợp lệ có terminal diagnostic theo source occurrence.
5. Target scoring batch đồng nhất với API trong tolerance đã khóa, mặc định `atol=1e-7` và `rtol=1e-6` cho float trước khi xem kết quả. Action, null, loại score, ID, status và version phải khớp tuyệt đối. Bắt đầu batch=1. Có thể thử microbatch hữu hạn sau khi đo queue time và p95/p99.
6. Đầu tiên chạy một fixture có cả thành công và defer qua Kafka → Flink → API → Kafka, dùng model đã chốt. Tiếp theo chạy đoạn nhỏ IEEE-CIS, đối chiếu score/API/batch theo ID. Chỉ mở S2 sau khi hợp đồng và coverage S1 qua.

### S2.1 History state, event time và dedup

- Dùng cùng công thức đã khóa ở Python. Flink đọc state theo proxy và chỉ truy vấn history đủ điều kiện của giao dịch. Gắn stable operator UID, state schema version và max parallelism. Lưu quan sát hoặc bucket chính xác với mép cửa sổ khớp Python. Khoảng ban đầu `Wmax=7 ngày`, bounded out-of-orderness `1 giờ`. Event có timestamp không lớn hơn watermark hiện tại bị defer theo spec. Event hợp lệ lệch thứ tự vẫn loại mọi history có tuple lớn hơn hoặc bằng tuple của nó.
- Dọn history theo event time khi watermark đã vượt hết cửa sổ mà dữ liệu cũ còn có thể ảnh hưởng. Một mốc cleanup bảo thủ là high-water theo key cộng `Wmax` và allowance. Quản lý idle partition và terminal drain cho input hữu hạn. Theo dõi state bytes, số key, số event trên key và timer backlog. Nếu dùng giới hạn theo key/approximation, tăng version và phát cờ rõ.
- V1 giữ dedup theo event ID và fingerprint nghiệp vụ trong toàn bộ run đã đăng ký, gồm mọi restart từ checkpoint. Cấu hình phải dự trù state theo cardinality. Bản lặp y hệt chỉ tạo diagnostic. Cùng ID khác fingerprint được ghi conflict theo source occurrence, giữ quyết định ban đầu. Chủ động version hóa nếu triển khai retention ngắn hơn hoặc kho dedup bền vững ở quy mô khác.
- Chọn cách resume từ checkpoint dựa trên state tương thích, source offsets và model/feature version khớp. Replay khởi tạo lại dùng `run_id` mới, feature state rỗng hoặc bootstrap manifest đã khóa. Savepoint có mục đích riêng khi đổi parallelism hoặc triển khai phiên bản mới.
- Chạy fixture arrival trace, replay IEEE-CIS theo ID, rồi thử lỗi có warm state. Categorical, integer, null/mask và quyết định phải đúng tuyệt đối. Với thống kê số thực, tolerance mặc định `atol=1e-6` và `rtol=1e-6` hoặc thông số đã khóa theo dtype. So cả history values trước và sau restore, kèm source coordinates. Tránh dùng chỉ count tổng hoặc hash vector khi cần khoanh sai khác.

### S2.2 Kafka, checkpoint và ClickHouse

- Kafka decisions dùng transactional sink với checkpoint và transaction prefix riêng cho mỗi deployment chạy đồng thời. Consumer đọc `read_committed`. Timeout transaction phù hợp thời gian checkpoint và khôi phục dự kiến, có đối chiếu broker limit. Dùng file store bền đủ cho bài thử một host hoặc object storage nếu phạm vi yêu cầu. Broker đơn và volume cục bộ giới hạn phạm vi kết luận.
- Score HTTP có thể bị gọi lại sau restore. Analytics ghi at-least-once và commit Kafka offsets sau khi ClickHouse xác nhận batch hoặc DLQ xác nhận record lỗi. Commit theo prefix liên tục của từng partition. Mất kết nối giữa insert và commit có thể tạo raw insert lặp.
- Lưu decision raw append-only, lấy tuple cùng một hàng theo khóa `dataset_id/run_id/decision_id` và revision. Retry cùng revision giữ nguyên fingerprint nghiệp vụ. Cùng khóa/revision mà có hai payload phải hiện conflict. Canonical chỉ cung cấp phiên bản hợp lệ theo quy tắc đã đóng băng. Định nghĩa fingerprint từ dữ liệu nghiệp vụ. Tách các mốc quan sát và thông số retry khỏi fingerprint để redelivery không tự sinh conflict. Dùng dấu thời gian kỹ thuật riêng để đo từng lần thực thi. Báo cáo và dashboard đọc canonical, đồng thời báo số conflict và label pending.
- Đối soát theo Kafka offsets và ID cùng run. Mỗi source occurrence được phân vào logical event hợp lệ ban đầu, duplicate hoặc invalid/conflict occurrence. Mỗi unique valid event phải có một canonical decision sau drain. Tổng scored, deferred và rejected có terminal decision bằng số unique valid. Diagnostic bổ sung không được cộng lần thứ hai vào terminal count. Kết quả bất đồng được xuất theo ID, version và reason.

[Flink Kafka connector](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/datastream/kafka/) · [Flink Async I/O](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/asyncio/) · [ClickHouse và khử trùng lặp](https://clickhouse.com/docs/concepts/features/operations/update/replacing-merge-tree)

### S2.3 Compose và khởi động

Khóa bộ Java/Flink/Kafka connector tương thích bằng build và fixture restore, pin image digest và Python dependencies. Tách profile core, analytics và tools/benchmark theo nhu cầu. Compose init tạo topic/schema idempotent. Gắn raw data và bundle read-only. Volume checkpoint, Kafka và ClickHouse có tên theo project. Service readiness cần chứng minh được bundle, schema và topic trước khi phát giao dịch. Khi có checkpoint, đợi toàn bộ vertices và source assignment sẵn sàng và một checkpoint đầu tiên hoàn tất. Runner lưu resource preflight, image IDs, partition/parallelism, config và readiness evidence.

Thử ở CPU trước. Khai báo memory/CPU budget cho toàn run và từng service, dung lượng đĩa cho dataset, checkpoint và log. Dùng một TaskManager cho smoke. Recovery có hai TaskManager là cấu hình xác nhận riêng. Lấy mẫu tại baseline, sau khi build, sau khi cluster và job sẵn sàng và trong tải. Khóa ngưỡng tài nguyên theo máy đo sau pilot, cùng điều kiện abort và lưu state/evidence. [Docker Compose startup order](https://docs.docker.com/compose/how-tos/startup-order/)

### S2.4 Vòng điều tra và nhãn trễ theo SCARFF

| Cơ chế SCARFF | Pipeline trên Flink |
|---|---|
| Kafka nhận giao dịch, Spark Streaming làm feature theo lịch sử và chấm điểm | Kafka nhận event label-free. Flink dùng event time và keyed state để cập nhật lịch sử, gọi scorer bất đồng bộ và ghi decision có model version. |
| Cassandra lưu giao dịch và danh sách rủi ro | Flink checkpoint lưu state cần thiết để phục hồi. Kafka giữ decision log và ClickHouse lưu lịch sử truy vấn, ứng viên review và canonical decisions. |
| Chọn danh sách rủi ro cho điều tra viên | Operator/job review đọc committed decisions, lấy điểm cao nhất mỗi proxy cho mỗi ngày tương đối, tie-break theo event ID, rồi chọn tối đa K proxy. Chốt sau watermark/mốc allowed lateness đã khóa. Đầu ra review có key `run/day/proxy/policy`. Score-only cho shadow giữ path tách biệt, có policy review mô phỏng đã khóa khi chạy chế độ thí nghiệm. |
| Feedback nhanh cho số ít trường hợp và nhãn xác minh đến trễ | Hai luồng `review-feedback` và `delayed-labels` tách quyền truy cập. Mỗi record có source, availability time, revision, selection policy và ID. Pending không được xem là negative. Evaluator và trainer join theo khóa nguồn đã xác minh. |
| Học lại định kỳ, giữ lịch sử recent feedback và delayed learner | Trainer độc lập khỏi scoring, snapshot đúng ngày/cutoff và xuất candidate bundle mới. Học lỗi hoặc thiếu nhãn thì phục vụ tiếp bundle hiện tại. Job ghi model version thực tế, có log promote/rollback và test shadow. |

Mô phỏng offline hai đường nhãn từ pha M2, rồi nối luồng feedback cùng Flink sau M3. IEEE-CIS cung cấp kết quả gian lận cho giao dịch đã gắn nhãn, thiếu lịch sử review thật. Một vòng tham chiếu khóa trước chọn tối đa 100 proxy/ngày từ score của policy tham chiếu, có thể chọn 10% suất ngẫu nhiên trong tập đủ điều kiện, hoàn tất feedback sau 1 ngày tương đối. Seed, thứ tự lựa chọn, xác suất nếu xác định được, độ trễ, quy tắc quy về nhãn giao dịch và thời điểm phát nhãn phải nằm trong manifest. Tất cả arm nhận cùng log feedback tham chiếu để so tác động learner. Nếu chạy thêm closed-loop dùng chính score của từng arm, công bố kết quả theo từng policy vì tập được xem nhãn thay đổi.

Đối chứng theo SCARFF chạy feedback RF với cửa sổ 14 ngày, delayed ensemble gồm balanced trees fit theo từng ngày trên cửa sổ label-mature 13 ngày, và blend 0,5/0,5. Với delay chính 7 ngày, ở cutoff đầu ngày `t` cửa sổ delayed dùng các ngày giao dịch `t−20 … t−8` đầy đủ và vẫn áp dụng điều kiện label-availability. Nhãn review chỉ đi vào kênh feedback cho tới khi đường delayed độc lập đến hạn. Đo riêng thời gian warm-up, số lớp hỗ trợ, số lượt review và độ nhạy delay 0/1/7/14 ngày trên development. Định nghĩa `ProxyPrecision@K` là tỷ lệ proxy được review có ít nhất một giao dịch dương tính trong tập giao dịch đủ điều kiện của ngày, có chính sách snapshot nhãn rõ. Đặt tên metric này riêng với Card Precision trên danh tính thật.

Nghiệm thu vòng lặp với một replay có nhiều ngày mô phỏng: mỗi review có key duy nhất và logic hết ngày, feedback đến trước/đúng/sau cutoff được đưa vào snapshot đúng lúc, số lượt review khớp ngân sách và replay cùng seed cho cùng lựa chọn. Tạo ít nhất hai snapshot train liên tiếp và một candidate có lineage kiểm tra được. Thử phát lại feedback, trainer lỗi và rollback, xác nhận scoring tiếp tục và decision lịch sử giữ nguyên version. Chạy benchmark SLO trên bundle cố định. Nếu thử cập nhật live, đăng ký riêng mốc activate, scope state và quy tắc gắn version xác định theo epoch. Khóa lịch tách theo ngày của review, feedback và delayed availability bằng fixture trước khi ghép với model thực. Dùng baseline Python cùng nguồn replay để đối chiếu feature, score và review. Đối chiếu hiệu năng Spark với Flink chỉ khi đo trên workload, giới hạn tài nguyên, model và cơ chế commit tương đương.

## 8. Tải, lỗi, rollback và tiêu chí nghiệm thu

### S3.1 Contract và kịch bản lỗi

| Kịch bản | Điều kiện đạt và bằng chứng |
|---|---|
| Schema, causality và offline/online | Golden fixtures khớp ID, feature/mask và score. Đổi nhãn hoặc thêm hàng tương lai không đổi prefix, và đến trễ có reason đúng. |
| Service score timeout hoặc 503 rồi phục hồi | Ghi retry đúng phân loại, deadline, một decision cuối cho mỗi ID. Đạt policy cho lời gọi thành công, defer khi hết budget. Không có score muộn ghi đè. |
| TaskManager mất trước/sau checkpoint | Có checkpoint hoàn tất, state proxy đã warm, chứng minh TaskManager bị dừng thật, xác định checkpoint Flink chọn restore, state/offset được phục hồi và exact reconciliation sau drain. |
| Kafka gián đoạn | Ghi lag/backpressure và cách phục hồi. Đối chiếu offset, checkpoint và committed canonical decisions đến hết input. |
| ClickHouse gián đoạn hoặc chết sau insert trước commit offset | Quan sát backlog, consumer resume, raw retry có thể lặp, canonical khớp từng ID/payload và báo conflict khi cùng revision lệch dữ liệu. |
| Feedback và retry trainer | Review theo ngày khớp replay. Nhãn trước và sau cutoff tách đúng. Retry không nhân số label/review. Trainer lỗi vẫn có scorer và bundle hiện hành phục vụ. |
| Rollback bundle | Chuyển về bundle trước đã xác minh. Cùng feature contract thì so golden score sau rollback. Nếu state schema đổi, kiểm tra rollback toàn deployment và state tương thích hoặc replay run mới. |
| Kết thúc replay | Drain input, flush async/transaction/analytics, ghi checkpoint và reconcile. Nguồn hữu hạn phải báo hàng cuối và time bounds đã quan sát. |

Với fault TaskManager, chụp observed checkpoints, source offsets và feature witness đã commit. Hoàn tất capture trước khi xác nhận checkpoint pre-fault cuối, rồi ghi timestamp fault và toàn bộ checkpoint timeline đến khi job phục hồi. Nếu checkpoint mới hoàn tất trước khi fault hoặc dữ liệu quan sát không đủ để xác nhận thứ tự, đánh dấu lần chạy chưa chứng minh được checkpoint đã đăng ký. Báo cả kết quả restore thực tế và lý do khoảng đo chưa đủ. Sau fault kiểm chứng cửa sổ lịch sử trên giao dịch thực sự dùng state trước restart.

### S3.2 Định nghĩa và mốc đo

| Metric | Mốc nghiệm thu thiết kế ban đầu |
|---|---|
| Normal load | 50 offered events/s trong 60 phút sau warm-up, dùng ID khác nhau và không có fault |
| Coverage không lỗi | Ít nhất 99,9% valid event có score, 100% có canonical terminal decision sau drain |
| Scoring RPC | p95 ≤ 200 ms, deadline tổng dự kiến 1.500 ms và chạy ở concurrency đã khóa |
| Decision-visible | Producer ack → Kafka `read_committed`, p95 ≤ 5 s và p99 ≤ 10 s |
| Analytics-visible | Producer ack → ClickHouse canonical thấy được, p95 ≤ 8 s và p99 ≤ 15 s |
| Recovery | Trong các kịch bản đã đăng ký, RTO ≤ 120 s từ thời điểm xác nhận fault đến lúc quay lại mức tiến độ/lag đăng ký trong một cửa sổ quan sát liên tục. Sau drain không thiếu canonical ID. |

Đây là mốc thiết kế. Khóa ngưỡng, test profile, observer poll interval và cửa sổ hội tụ trước lần nghiệm thu. Đo RPC queue/compute riêng. Đo thời gian Kafka checkpoint commit và độ trễ truy vấn ClickHouse trong hai metric visible. Khi đồng hồ hoặc sampling ảnh hưởng đo, báo cách đồng bộ và độ phân giải quan sát.

Phát tải open-loop 50 → 100 → 200 events/s trong các đoạn thăm dò. Tăng thêm nếu máy và runner đủ nguồn lực. Phát warm-up tối thiểu 5 phút hoặc tới khi ổn định theo điều kiện đã khóa. Bậc dùng để chốt giới hạn chạy ít nhất 15 phút trong thăm dò. Lần nghiệm thu mục tiêu chạy đủ 60 phút và lặp tối thiểu ba lần để chứng minh độ ổn định. Với 50/s trong 60 phút cần 180.000 ID cho phần đo, cộng tập warm-up. Ghi offered/accepted/scored/visible TPS, p50/p95/p99/max, lag, checkpoint size/duration, CPU/RSS/GC, disk và số retry/defer. Nếu workload ngắn hơn hoặc có sự kiện bị bỏ, ghi phạm vi đã đạt và rescope nếu cần sau khi bảo toàn kết quả đã đo.

Tách benchmark bình thường, fault test và saturation. Không gộp event phát trước khi job ready với rate nghiệm thu. Sau mỗi lần dừng phát, drain và đối soát theo offsets/ID. So SCARFF về workload, dữ liệu, tài nguyên, ngân sách review và metric chỉ khi đã có baseline cùng điều kiện. Nếu thiếu baseline đó, so các cơ chế và tính chất đã kiểm chứng.

### S3.3 Vận hành và hướng dẫn phục hồi

- Model unavailable. Kiểm tra health, bundle hash và nguyên nhân defer. Dừng phát khi backlog vượt phạm vi đã khóa. Khởi động lại cùng bundle hoặc rollback theo manifest. Rescore chỉ chạy theo revision/policy riêng có log.
- Flink/Kafka gián đoạn. Bảo toàn checkpoint và source offsets. Restore với phiên bản và namespace khớp. Nếu checkpoint không dùng được, tạo replay namespace mới từ data manifest và chạy reconcile sau drain.
- ClickHouse unavailable. Consumer giữ offset chưa commit cho phần chưa insert. Sau phục hồi đối chiếu raw/retry và canonical từ decision log, gồm conflict. Alert vận hành hiển thị đầy đủ pending, deferred và lag ngay cả khi thiếu score.
- Phát hiện leakage hoặc lệch feature contract. Đánh dấu kết quả không hợp lệ, đóng băng bundle ảnh hưởng, lưu cả phản ví dụ và phạm vi. Tạo version mới với feature spec, state schema và cohort dùng được theo protocol.

## 9. Hồ sơ phải bàn giao

1. **Dữ liệu và tính tái lập.** Data card, raw/split hashes, feature spec, bộ fixture, lệnh chuẩn bị dữ liệu và lock môi trường.
2. **Mô hình.** Ma trận nguồn/tái hiện, protocol lock, báo cáo baseline và ablation, score ngoài fold, bảng paired comparisons, model/policy card và bundle đã xác minh. Nộp bằng chứng G-TOP1 gồm hash và kết quả chấm của từng artifact, cùng trạng thái G-PAPER cho từng nguồn. Đánh dấu cohort hồi cứu và cohort độc lập nếu có.
3. **Hệ thống.** Compose và các lệnh replay, trace một giao dịch, đối soát ID, giới hạn delivery, checkpoint/restore evidence, SLO/capacity và rollback. Bổ sung review/feedback/delayed labels, lịch hai snapshot train và candidate lineage.
4. **Báo cáo dự án.** Nêu rõ kết quả nghiên cứu và kết quả hệ thống theo từng cổng. Kết quả AP trên tập giao dịch hồi cứu, ROC-AUC Kaggle, metric của paper và TPS của hệ thống được gắn với protocol và điều kiện đo tương ứng.

Mỗi run lưu tối thiểu `run_id`, code revision, data/feature/model/policy versions, config hash, seed, môi trường, lệnh thực thi, logs, số lượng đầu vào/đầu ra và trạng thái cổng. Bảng tổng hợp dùng kết quả đã lưu, kể cả `FAIL`, `BLOCKED` và giới hạn của các lần chạy. Chỉ báo hoàn thành cổng khi đã có artifact kiểm chứng.

## 10. Tài liệu nguồn

- [IEEE-CIS Fraud Detection](https://www.kaggle.com/competitions/ieee-fraud-detection/data) và [điều kiện cuộc thi](https://www.kaggle.com/competitions/ieee-fraud-detection/rules).
- [FraudSquad Part 1](https://www.kaggle.com/competitions/ieee-fraud-detection/discussion/111284), [Part 2](https://www.kaggle.com/competitions/ieee-fraud-detection/writeups/fraudsquad-1st-place-solution-part-2), [bản trích chính thức](https://www.kaggle.com/solution-write-up-documentation), [tóm tắt của Yakovlev](https://www.kaggle.com/c/ieee-fraud-detection/discussion/111257), [notebook Deotte RAPIDS](https://www.kaggle.com/code/cdeotte/rapids-feature-engineering-fraud-0-96) và [bài kỹ thuật đồng tác giả Deotte](https://developer.nvidia.com/blog/leveraging-machine-learning-to-detect-fraud-tips-to-developing-a-winning-kaggle-solution/).
- Carcillo và cộng sự, SCARFF. [Paper](https://arxiv.org/abs/1709.08920) · [Repo Scala/Spark của tác giả](https://github.com/fabriziocarcillo/scarff).
- Dal Pozzolo và cộng sự, *Credit Card Fraud Detection: A Realistic Modeling and a Novel Learning Strategy*. [Paper](https://doi.org/10.1109/TNNLS.2017.2736643) · [Fraud Detection Handbook và code thực nghiệm](https://github.com/Fraud-Detection-Handbook/fraud-detection-handbook).
- Almaraz-Rivera và cộng sự, Hyphatia. [Workshop 2024](https://research.latinxinai.org/papers/neurips/2024/pdf/Josue_Almaraz-Rivera.pdf) · [Bản IEEE OJCS 2025](https://doi.org/10.1109/OJCS.2025.3570600) · [PDF journal do Aligo lưu](https://aligo-bkt.s3.amazonaws.com/wp-content/uploads/2025/10/Hyphatia_A_Card-Not-Present_Fraud_Detection_System_Based_on_Self-Supervised_Tabular_Learning.pdf).
- Uçar và cộng sự, SubTab. [Paper NeurIPS 2021](https://proceedings.neurips.cc/paper/2021/hash/9c8661befae6dbcd08304dbf4dcaf0db-Abstract.html) · [Repo AstraZeneca](https://github.com/AstraZeneca/SubTab/tree/aa3ab1b97231fc37229ef3e55d98ae13bdbfb4fc).
- Nguyen và cộng sự, *A Proposed Model for Card Fraud Detection Based on CatBoost and Deep Neural Network*. [Bản IEEE Access](https://doi.org/10.1109/ACCESS.2022.3205416) · [Bản tác giả đăng](https://www.researchgate.net/publication/363689850_A_Proposed_Model_for_Card_Fraud_Detection_Based_on_CatBoost_and_Deep_Neural_Network).
- Grover và cộng sự, Fraud Dataset Benchmark. [Paper](https://arxiv.org/abs/2208.14417v3) · [Repo Amazon Science](https://github.com/amazon-science/fraud-dataset-benchmark) · [Cấu hình chia tập](https://github.com/amazon-science/fraud-dataset-benchmark/blob/main/src/fdb/preprocessing_objects.py).

- Zhang và cộng sự, OpenFE. [Paper ICML 2023](https://proceedings.mlr.press/v202/zhang23ay.html) · [Repo tái lập](https://github.com/ZhangTP1996/OpenFE_reproduce) · [Mã IEEE-CIS](https://github.com/IIIS-Li-Group/OpenFE/blob/master/examples/IEEE-CIS-Fraud-Detection/IEEE.py).
- Lu và cộng sự, BRIGHT. [Paper CIKM 2022](https://arxiv.org/html/2205.13084).

Mở [thư mục article](article/README.md) để đọc bản lưu theo từng nhóm, [ma trận đối chiếu](article/doi-chieu-nghien-cuu.md) để lấy cấu hình và kết quả đã xác minh, và [manifest nguồn](article/manifest.json) để kiểm tra phiên bản, hash và tình trạng truy cập. [Hồ sơ Project 2](article/README.md#hồ-sơ-project-2) giữ ranh giới holdout và các tài liệu lịch sử.
