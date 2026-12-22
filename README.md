# IEEE-CIS Fraud Detection Pipeline

Pipeline nghiên cứu và mô phỏng phát hiện gian lận trên bộ dữ liệu IEEE-CIS. CSV được phát theo nhịp thời gian gốc vào Kafka; Apache Flink kiểm tra giao dịch, chống trùng, tạo đặc trưng lịch sử và gọi scorer HTTP. Kết quả được bộ theo dõi ghép với đầu vào, lưu vào Cassandra/SQLite và hiển thị trên dashboard.

Mô hình chạy luồng hiện là blend LightGBM/XGBoost 50/50 có History A. Score dùng để xếp hạng giao dịch cần rà soát, không phải xác suất gian lận đã hiệu chuẩn.

**Kiểm tra sau khi clone** bằng Python 3.12, [uv](https://docs.astral.sh/uv/) và Make. Bộ kiểm thử Python dùng dữ liệu mẫu và chạy độc lập với dữ liệu cuộc thi.

```sh
make test
```

Để chạy cùng bộ kiểm tra với GitHub Actions, cài thêm JDK 17, Maven, Node.js và Docker Compose v2 rồi chạy `make check` sau `make test`. Xem [yêu cầu cài đặt](#yêu-cầu-cài-đặt) trước khi chạy mô phỏng với dữ liệu IEEE-CIS.

Kho mã nguồn gồm mã triển khai, cấu hình, kiểm thử và tài liệu kỹ thuật. Dữ liệu cuộc thi, mô hình đã huấn luyện, kết quả chạy và bản tải về của bên thứ ba được giữ tại máy. Một số liên kết trong `article/` trỏ tới bản lưu và kết quả cục bộ. Khi đọc trên GitHub, tra đường dẫn gốc và SHA-256 trong [danh mục nguồn](article/manifest.json).

| Tài liệu | Nội dung |
|---|---|
| [SOP IEEE-CIS Fraud Detection](SOP_IEEE_CIS_Fraud_Detection.md) | Protocol dữ liệu, lựa chọn mô hình, ablation, triển khai stream và tiêu chí nghiệm thu |
| [Tài liệu nghiệp vụ dashboard](dashboard/NGHIEP_VU.md) | Định nghĩa chỉ số và cách đọc các tab |
| [Tài liệu nghiên cứu](article/README.md) | Bài báo, lời giải Kaggle và repo nguồn dùng làm đối chứng |

## Kiến trúc hệ thống

```mermaid
flowchart TD
    A["CSV test + dữ liệu định danh"] --> B["Producer chạy ở terminal<br/>Giữ tỷ lệ khoảng cách giữa giao dịch"]
    B --> K["Kafka · transactions"]
    K --> F["Flink · Kiểm tra schema, chống trùng"]
    F --> H["Flink · History A theo card1 + addr1<br/>1 giờ · 24 giờ · 7 ngày"]
    H --> M["Scorer HTTP<br/>LightGBM 50% + XGBoost 50%"]
    M --> R["Flink · Quyết định và history witness"]
    R --> O["Kafka · decisions + history"]
    F --> E["Kafka · dlq"]
    R --> E
    K -.-> P["Dashboard consumer · Ghép theo topic/partition/offset"]
    O --> P
    E --> P
    P --> C["Cassandra · Quyết định đã chấm + Top-K theo ngày"]
    P --> S["SQLite · Tra cứu, số liệu phiên, cảnh báo"]
    S --> D["Dashboard · Tra cứu, báo cáo, cảnh báo !"]
```

### Luồng dữ liệu

1. Producer đọc `test_transaction.csv` và ghép `test_identity.csv` theo `TransactionID` nếu file identity có sẵn. Thời điểm phát được tính từ `TransactionDT` và `REPLAY_SPEED`.
2. Kafka giữ các topic theo run, ví dụ `p3.live-001.transactions`, `decisions`, `history` và `dlq`.
3. Flink kiểm tra schema, run ID, khóa Kafka và fingerprint. Giao dịch trùng, xung đột, sai hợp đồng hoặc quá muộn được ghi nhận vào DLQ.
4. History A gom giao dịch trước đó theo proxy `card1 + addr1`, trong các cửa sổ 1 giờ, 24 giờ và 7 ngày. Giao dịch hiện tại chưa được đưa vào lịch sử dùng để chấm chính nó.
5. Flink gọi scorer bất đồng bộ qua HTTP. Scorer nạp bundle được chọn trong `configs/live-model.json`; readiness chỉ thành công khi bundle và golden checks khớp.
6. Bộ theo dõi đọc input, decisions, history và DLQ, ghép sự kiện theo tọa độ Kafka, ghi chỉ mục SQLite và lưu quyết định đủ điều kiện cùng bảng xếp hạng vào Cassandra.
7. Dashboard hiển thị tiến độ, hàng đợi, độ trễ, trạng thái DLQ, cảnh báo theo ngưỡng và dữ liệu phiên đã lưu.

### Nhãn và phạm vi mô phỏng

Nhãn thật không được gửi theo giao dịch vào Kafka hoặc scorer. Tập test IEEE-CIS không có nhãn công khai, vì vậy replay test dùng để quan sát vận hành, score, latency và DLQ; không dùng để khẳng định precision/recall thực tế.

Khi replay `train_transaction.csv`, hệ thống có thể nạp nhãn P2 cục bộ và chỉ công bố nhãn sau giả định trễ 7 ngày theo đồng hồ mô phỏng. Các chỉ số xác minh này là đánh giá hồi cứu trên dữ liệu lịch sử, không phải nhãn có sẵn tại thời điểm giao dịch.

## Công nghệ

| Thành phần | Công nghệ |
|---|---|
| Chuẩn bị dữ liệu, feature, huấn luyện, producer và dashboard API | Python 3.12, PyArrow, pandas, scikit-learn |
| Model | LightGBM + XGBoost, bundle và feature contract có hash |
| Stream processing | Apache Flink 1.20, Java 17, checkpoint RocksDB |
| Message broker | Kafka 7.6, KRaft, Docker Compose |
| Lưu quyết định và bảng xếp hạng | Cassandra 4.1 |
| Chỉ mục dashboard theo phiên | SQLite |
| Build job Flink | Maven |
| Quản lý Python | uv |

ClickHouse được dùng trong các cấu hình thí nghiệm S2/S3, không nằm trên đường chạy dashboard chính.

## Cấu trúc dự án

```text
ieee-cis-fraud-detection/
├── article/            # Danh mục nguồn, đối chứng và tài liệu kỹ thuật
├── configs/            # Protocol, feature contract, model lock, cấu hình stream
├── dashboard/          # Dashboard live/replay và từ điển nghiệp vụ
├── p3/                 # Dataset, model CLI, producer, observer, Cassandra store
├── streaming/
│   └── src/main/java/  # Flink jobs, contract, history, scoring và review
├── tests/              # Unit và contract tests Python
├── tools/recall/       # Công cụ thí nghiệm capacity/recall
├── compose.*.yaml       # Compose cho live và thí nghiệm S1/S2/S3
├── SOP_IEEE_CIS_Fraud_Detection.md
├── Makefile
├── pyproject.toml
└── README.md
```

Dữ liệu gốc nằm trong `data/`; kết quả chạy trong `runs/`; model bundle trong `bundles/`. Các thư mục này bị loại khỏi Git. Bundle live mặc định được chọn tại `configs/live-model.json`, hiện trỏ tới `bundles/live-capacity-history-v2`.

## Yêu cầu cài đặt

- Python 3.12 và [uv](https://docs.astral.sh/uv/)
- Docker Engine và Docker Compose v2
- Java 17+ và Maven
- Dữ liệu IEEE-CIS lấy từ [Kaggle competition](https://www.kaggle.com/competitions/ieee-fraud-detection/data)
- Bundle live cục bộ và tệp khóa khớp hash trong `configs/`

`p3 data verify` cần bộ tải gốc, `acquisition.json` và đủ năm CSV chính thức: `train_transaction.csv`, `train_identity.csv`, `test_transaction.csv`, `test_identity.csv`, `sample_submission.csv`. Đặt chúng dưới `data/raw/ieee_cis/`. Dự án không tải dữ liệu thay bạn.

Bundle và dữ liệu gốc được giữ ngoài Git. Phiên mặc định dùng `live-capacity-history-v2` để mô phỏng. Muốn chạy lại đúng phiên bản này cần bản lưu khớp tệp khóa `configs/s1-capacity-history.json`. Quy trình P2 bên dưới dựng được một ứng viên khác từ dữ liệu đã chuẩn bị mà không cần mô hình thắng cũ. Xem [điều kiện đo tải và phục hồi](#điều-tra-tải-và-lưu-trữ) trước khi đánh giá kết quả chạy.

## Cài môi trường Python

Để chạy toàn bộ pipeline live, producer, dashboard và Cassandra:

```sh
uv sync --locked --extra training --extra live --extra scarff
```

Để chỉ chạy dữ liệu và model offline, dùng `uv sync --locked --extra training`. Lệnh `make test` cài các extra cần cho test qua `uv run`.

## Chạy pipeline live

### Chạy toàn bộ từ một lệnh

```sh
make live RUN_ID=live-demo-001 REPLAY_SPEED=1000
```

`make live` chạy lần lượt kiểm tra Docker, build scorer, khởi động Kafka/Cassandra/Flink, build và submit job, mở dashboard consumer, rồi phát CSV. Producer chạy ngay trong terminal cho tới khi gửi hết dữ liệu hoặc bị ngắt.

### Khởi động theo từng bước

Chạy từ thư mục gốc dự án:

```sh
make docker
make build-image
make infra-up RUN_ID=live-demo-001
make build-job
make submit-job
make port-forward
```

`make port-forward` mở dashboard và địa chỉ dịch vụ. Mở terminal thứ hai để replay:

```sh
make replay REPLAY_SPEED=1000
```

Dùng một `RUN_ID` mới cho một phiên mới. `RUN_ID` phải có dạng `live-...`; ví dụ `live-demo-002`.

### Điều khiển và xem phiên

| Lệnh | Tác dụng |
|---|---|
| `make pause` | Tạm dừng producer; Kafka và Flink vẫn xử lý hàng đã nhận |
| `make resume` | Tiếp tục producer theo đồng hồ timestamp |
| `make monitor` | Khởi động lại dashboard consumer cho phiên hiện tại |
| `make view-saved` | Mở dashboard phiên đã lưu ở chế độ chỉ đọc khi stream đã dừng |
| `make report` | In `report.json` sau khi đối soát phần đã phát. Xem `source_complete` để biết nguồn đã phát hết hay dừng giữa phiên |
| `make clear-data` | Xóa dữ liệu demo, dựng lại job và dashboard, giữ các container hạ tầng đang chạy |
| `make refresh-scorer` | Nạp lại bundle đang chọn vào scorer |
| `make submit-job` | Thay job Flink; nếu có checkpoint hợp lệ, tiếp tục từ checkpoint |
| `make reset` | Dừng Compose stack, xóa volume Kafka/checkpoint/Cassandra và file mô phỏng |
| `make reset-live` | Alias của `make reset` |

`make clear-data` là thao tác xóa của phiên hiện tại. Cần có JAR, hạ tầng, cổng chuyển tiếp Cassandra và hồ sơ job. Lệnh kiểm tra trước, dừng luồng, xóa consumer group, topic, checkpoint, các partition Cassandra và thư mục SQLite đúng run. Sau khi xác minh xong, lệnh mới dựng lại job và monitor. Nếu dừng giữa chừng, xem `runs/live-simulation/clear-progress.json`, khắc phục lỗi dịch vụ rồi chạy lại cùng lệnh. `make reset` xóa cả stack mô phỏng và các volume của nó. Giữ bản sao của dữ liệu còn cần dùng trước khi thực hiện một trong hai lệnh.

### Kiểm tra báo cáo replay

Phiên mới lưu `producer-acks.sqlite` cùng `producer.json` và `monitor.sqlite` trong thư mục của run. Producer ghi các offset Kafka đã xác nhận theo lô 4.096 bản tin, ghi nốt phần còn lại và đánh dấu đã chốt khi kết thúc phát. Giữ các tệp này cùng nhau khi sao lưu. Tệp ACK chỉ chứa tọa độ và định danh lần phát.

Với một partition đầu vào, monitor so chính xác tập offset đã nhận với tập ACK, kể cả khi có khoảng trống giữa hai offset. Mỗi đầu vào phải có quyết định hoặc DLQ tương ứng. Khi bật Cassandra, các quyết định đã chấm phải được lưu thành công. Kết quả và lịch sử đến trước nguồn vẫn chờ ghép. Thông báo trên tab **Đối soát** cho biết các trường hợp còn thiếu, kèm tối đa 5 offset mẫu cho mỗi phía khi hai tập lệch nhau.

- `reconciliation.status=matched` xác nhận phần đã phát khớp theo offset tại thời điểm lập báo cáo. Kiểm tra thêm `source_complete=true` khi cần xác nhận đã phát hết nguồn.
- Nếu bị ngắt sau khi gửi một phần, báo cáo có `source_complete=false` khi đã đối soát đủ phần đó. Lỗi phát hoặc thiếu bằng chứng sẽ chặn báo cáo mới.
- Schema SQLite v4 lưu dấu vết nội dung đầu vào, kết quả, lịch sử, hàng chờ và cách ly. Bản lặp không làm tăng tổng. Kết quả đến trước nguồn giữ ngưỡng ở thời điểm nhận. Bản tin sai hợp đồng hoặc mâu thuẫn làm mất hiệu lực kết luận cũ. Bản trước nằm tại `report.<revision>.json`. Không sửa trực tiếp `cursors`, `quarantine` hoặc số phiên bản để chốt một phiên bị lệch.
- Dùng `make view-saved` sau khi dừng monitor ghi để xem bản v2/v3 đã có dữ liệu. V2 ước lượng đầu vào qua timestamp, v3 thiếu bằng chứng nội dung. Phiên trống chưa có producer có thể nâng lên v4. Giữ cả thư mục phiên, kể cả tệp WAL nếu sao lưu khi đang chạy. Nên dừng tiến trình ghi và sao lưu nhất quán. Để quay lại phần mềm trước, dùng mã cũ cùng bản sao dữ liệu và bộ khóa tương ứng.
- Kết quả mới có `source_profile`, SHA-256 dữ liệu, giao thức huấn luyện, `replay_groups`, `review_policies` và `processing`. Thống kê trên train dùng cho kiểm tra phát lại. Đặc biệt, phiên bản demo từng học phần lớn các hàng có nhãn. Kết quả khi chưa rõ vai trò hoặc chưa có mẫu số được để trống trong bảng theo vai trò.
- Tab Giao dịch hỗ trợ lọc chờ quyết định, chờ ghi và chờ ghép nguồn. Xuất CSV đọc toàn bộ kết quả khớp bộ lọc trong một giao dịch SQLite, theo offset giảm dần. Bản chờ ghép nguồn chỉ có offset, áp dụng cho toàn phiên. Cả monitor live và `view-saved` phục vụ `/api/live/transactions.csv?scope=all`. Trang tĩnh `/archive` chỉ có dữ liệu minh họa, không phải kho SQLite của phiên.

## Dashboard và cổng localhost

Sau `make port-forward`, mở [Trung tâm Kiểm soát Giao dịch](http://127.0.0.1:8765/live). Dashboard có các khu vực tổng quan, so sánh, tra cứu giao dịch, rủi ro, vận hành và đối soát. Có thể tìm theo mã giao dịch, lọc trạng thái, xem DLQ/độ trễ và xuất danh sách đang lọc.

| Dịch vụ | Địa chỉ mặc định | Biến cổng |
|---|---|---|
| Dashboard | `http://127.0.0.1:8765/live` | `P3_LIVE_PORT` |
| Flink Web UI | `http://127.0.0.1:8081/` | `P3_FLINK_PORT` |
| Scorer readiness | `http://127.0.0.1:8088/health/ready` | `P3_B2_PORT` |
| Kafka host listener | `127.0.0.1:19092` | `P3_KAFKA_PORT` |
| Cassandra CQL | `127.0.0.1:19042` | `P3_CASSANDRA_PORT` |

Dashboard mặc định cảnh báo khi ranking score đạt ngưỡng trong bundle. Ngưỡng có thể đổi trong phiên; dấu `!` đỏ đánh dấu giao dịch đã vượt ngưỡng. Đây là chính sách xếp hạng/review, không phải xác suất gian lận.

## Biến môi trường và tham số replay

| Biến | Mặc định | Ý nghĩa |
|---|---|---|
| `RUN_ID` | `live-001` | Định danh phiên, định dạng `live-...` |
| `CSV_FILE` | `data/raw/ieee_cis/test_transaction.csv` | CSV giao dịch cần phát |
| `IDENTITY_CSV` | tự tìm file cùng tên tập | CSV identity; có thể chỉ định đường dẫn riêng |
| `REPLAY_SPEED` | `1000` | Hệ số tăng tốc so với khoảng cách `TransactionDT` gốc |
| `REVIEW_K` | `100` | Số ứng viên review tối đa theo ngày |
| `REVIEW_LABELS` | tự chọn khi replay train nếu có | Đường dẫn Parquet nhãn, hoặc `off` để tắt đối soát |
| `P3_LIVE_PORT` | `8765` | Cổng dashboard |
| `P3_FLINK_PORT` | `8081` | Cổng Flink UI |
| `P3_B2_PORT` | `8088` | Cổng health/scoring service |
| `P3_KAFKA_PORT` | `19092` | Cổng Kafka từ host |
| `P3_CASSANDRA_PORT` | `19042` | Cổng Cassandra từ host |
| `P3_PYTHON` | `.venv/bin/python` | Python executable cho producer/dashboard |
| `P3_JOB_JAR` | `streaming/target/p3-flink-s1-1.0.0.jar` | Đường dẫn JAR Flink |
| `S1_SCORER_IMAGE` | `p3-s1-scorer:local` | Tên scorer image dùng với Compose |

Producer cần `TransactionID`, `TransactionDT` (giây) và `TransactionAmt`. Với file IEEE-CIS gốc, identity tương ứng được tự ghép nếu tồn tại. Ví dụ:

```sh
make replay CSV_FILE=data/raw/ieee_cis/test_transaction.csv REPLAY_SPEED=1
make replay CSV_FILE=data/raw/ieee_cis/train_transaction.csv \
  IDENTITY_CSV=data/raw/ieee_cis/train_identity.csv REPLAY_SPEED=1000
```

Với replay train, nguồn nhãn mặc định là `runs/prepared-p2-001/labels/train.parquet` khi file này có sẵn. Có thể chỉ định nhãn tương thích bằng `REVIEW_LABELS=/path/labels.parquet` hoặc tắt bằng `REVIEW_LABELS=off`.

### Kiểm tra và phục hồi

```sh
uv sync --locked --extra training --extra live --extra scarff
make check
make integration-bundles
.venv/bin/python -B -m tests.dashboard_smoke
.venv/bin/python -B -m p3.replay_parity
```

`make check` dùng Python, Maven, Node và trình kiểm tra cấu hình Compose. Đặt `MAVEN='mvn -o'` để dùng bộ nhớ đệm khi đã đủ phụ thuộc. Các kiểm tra tích hợp độc lập lần lượt cần bundle B2 và live, Chrome headless, rồi CSV chính thức cùng Parquet P2 và Java. Mẫu đối chiếu dùng 10.001 giao dịch train và 2.048 test với lịch sử ban đầu rỗng cho mỗi tập.

`make submit-job` lưu `job.json` với JobID, checkpoint, run, topic, partition, JAR, bundle, đặc tả và tệp khóa. Khi chạy lại, hệ thống đối chiếu trước khi hủy job đang chạy và kiểm tra `_metadata` trong JobManager. Nếu lỗi sau khi hủy, giữ nguyên volume, khôi phục đúng bộ tệp đã khóa và dùng lại `make submit-job`. Nếu phiên bản không tương thích, mở run riêng sau khi đã lưu phiên cũ. Endpoint `/api/live/health` trả chế độ, phiên, phiên bản mô hình, worker và lỗi. Chế độ xem lại mở SQLite chỉ đọc và từ chối đổi ngưỡng.

## Quy trình dữ liệu và mô hình

Các lệnh `p3` thực hiện protocol offline. Mỗi lần chạy nên dùng thư mục output mới để giữ lại manifest và lineage.

### M0: xác minh, chuẩn bị và chia thời gian

```sh
uv run --locked p3 data verify
uv run --locked p3 data prepare --out runs/prepared-001
uv run --locked p3 data split \
  --prepared runs/prepared-001 --out runs/split-001
```

`prepare` tạo Parquet có schema, event ID, nhãn tách riêng và báo cáo kiểm tra. Nó giữ ranh giới holdout lịch sử của Project 2. `split` khóa outer/inner folds theo thời gian và giả định nhãn trễ.

### M1/M2: baseline, history và lựa chọn

```sh
uv run --locked --extra training p3 model baseline \
  --prepared runs/prepared-001 --split runs/split-001 \
  --out runs/baseline-001

uv run --locked --extra training p3 model history-a \
  --prepared runs/prepared-001 --split runs/split-001 \
  --baseline runs/baseline-001 --out runs/history-a-001
```

Baseline so sánh tỷ lệ lớp, Logistic Regression, XGBoost, LightGBM và CatBoost trên Core/Snapshot. `history-a` đo phần tăng thêm từ 18 đặc trưng theo thời gian trên cùng cohort.

Tìm kiếm cây, so sánh và đóng băng model:

```sh
for family in xgboost lightgbm catboost; do
  uv run --locked --extra training p3 model search --family "$family" \
    --prepared runs/prepared-001 --split runs/split-001 \
    --baseline runs/baseline-001 --out "runs/search-001/$family"
done

uv run --locked --extra training p3 model compare \
  --prepared runs/prepared-001 --split runs/split-001 \
  --baseline runs/baseline-001 --search-runs runs/search-001 \
  --out runs/selection-001

uv run --locked --extra training p3 model freeze \
  --prepared runs/prepared-001 --split runs/split-001 \
  --selection runs/selection-001 --out runs/frozen-001

uv run --locked --extra training p3 model evaluate-locked \
  --prepared runs/prepared-001 --split runs/split-001 \
  --frozen runs/frozen-001 --out runs/model-report-001

uv run --locked --extra training p3 bundle verify \
  --bundle runs/frozen-001/baseline
```

SOP giải thích cách khóa contrast trước khi mở cohort hồi cứu, guardrails, khoảng tin cậy, đối chứng paper và điều kiện chọn bundle live.

### P0: dự đoán cuộc thi

Nhóm `p3 competition` tạo dự đoán batch cho official test hoặc tái dựng recipe lấy cảm hứng từ lời giải hạng nhất. Các artifact P0 tách biệt với bundle causal dùng cho live. Xem [SOP](SOP_IEEE_CIS_Fraud_Detection.md) và [hồ sơ FraudSquad](article/kaggle/FraudSquad-top1.md) trước khi chạy recipe này.

## Kiểm tra và benchmark

Chạy toàn bộ test Python:

```sh
make test
```

Job Flink cũng có các cấu hình smoke/parity và benchmark riêng. Chúng không thay thế đường chạy chính trong `compose.live.yaml`:

| Cấu hình | Phạm vi |
|---|---|
| `compose.s1.yaml` | Smoke test scorer/API và parity batch–Flink |
| `compose.s1.yaml` + `compose.s2.yaml` | History state, checkpoint, review và lưu ClickHouse |
| `streaming/run-s3.sh` | Replay benchmark có warm-up, đo throughput/latency và xuất report |

Ví dụ chạy S3 với 50 giao dịch/giây, 4.000 hàng đo và 1.000 hàng warm-up:

```sh
uv sync --locked --extra training
mvn -B -ntp -f streaming/pom.xml package
streaming/run-s3.sh s3-pilot-001 50 4000 1000
```

Chọn ID mới cho mỗi lần thử. Script S2 và S3 từ chối dùng lại project có container hoặc volume. Đặt `P3_S3_BUILD=0` nếu đã có image S3 tại máy. Tùy chọn `P3_S3_DISPOSABLE=1` dọn cả volume của lần thử mới sau khi lưu log. Mặc định S3 giữ volume. Báo cáo S3 ghi ID image, kiểm tra hash mã đo, SQL và cấu hình trước và sau khi chạy. Báo cáo cũ thiếu dữ liệu này chỉ dùng để tham khảo.

## Dựng ứng viên P2 và kiểm tra nguồn gốc

Sau khi hoàn thành M0, dùng đúng thư mục prepared và split của cùng một lần chạy. Bỏ `--out` để chỉ kiểm tra ID, thời gian và điều kiện nhãn. Thư mục đích phải mới.

```sh
.venv/bin/python -B -m p3.capacity_release \
  --prepared runs/prepared-p2-001 --split runs/split-p2-001 --out runs/candidate-new
.venv/bin/python -B -m p3 bundle verify \
  --bundle runs/candidate-new/candidate --lock runs/candidate-new/lock.json
.venv/bin/python -B -m p3.evidence_registry --export-reference runs/reference-new
(cd article && sha256sum -c SHA256SUMS)
```

Quy trình dùng tập P2 gồm 472.432 hàng, loại các giao dịch từ `TransactionDT=12192900`. Mỗi cửa sổ dùng nhãn phải đủ 7 ngày tại cutoff. Từ điển chỉ học trên cửa sổ fit. Chọn trọng số theo độ chính xác của Top 100 nhóm mỗi ngày trên cửa sổ selection. Cửa sổ policy riêng dùng điểm để đặt ngưỡng khoảng 1% giao dịch. Không đọc nhãn kỳ báo cáo để chọn ứng viên. Kết quả gồm `protocol.json`, `selection.json`, `candidate/`, `lock.json`, `verified.json`. Ứng viên ở chế độ offline. Muốn triển khai một phiên bản mới cần lưu bundle và khóa vào các đường dẫn mới bên dưới `bundles/` và `configs/`, cập nhật lựa chọn và khởi tạo phiên mới. Giữ nguyên bản cũ để có thể phục hồi.

Nhánh tái tạo lịch sử M1/M2 kiểm tra giả định Snapshot XGBoost trước khi chạy các bước so sánh cố định. Nhánh P0 cố định yêu cầu `blend-equal`. Khi kết quả chọn khác công thức tham chiếu, các bước phụ thuộc dừng trước khi tính điểm. Tệp `article/project-history/ieee-split-manifest.json` giữ thông tin ranh giới. Danh mục ban đầu của thư viện nằm trong `article/checksums/`. Tùy chọn `--export-reference` của công cụ đối chiếu tạo thư mục mới chứa 10 tệp Python theo đúng khóa P2 và `reference.json` mô tả bộ mã, môi trường và đầu vào. Tệp `finalize.py` gốc lấy từ [bản lưu theo khóa](article/checksums/finalize.p2-001.py.txt). Bước này chỉ kiểm tra nguồn và siêu dữ liệu. Đối chiếu `runtime_matches` trước khi dùng mã lịch sử và giữ nguyên nhật ký đã mở nhãn.

## Điều tra, tải và lưu trữ

Cảnh báo theo ngưỡng được xét lúc nhận kết quả. Top 250 giao dịch/ngày dùng TransactionID dạng số để phá hòa. Top 100 nhóm/ngày dùng điểm cao nhất của nhóm card1 và addr1, loại khóa thiếu và phá hòa theo event_id dạng chuỗi. Ngày UTC chốt khi qua khoảng đến trễ 3.600 giây và đã ghép, lưu đủ đầu vào liên quan. Nguồn phát hết và đối soát thành công cho phép chốt ngày cuối. Phản hồi điều tra của giao dịch đại diện có sau ngày chốt một ngày mô phỏng, nhãn thông thường sau từng giao dịch 7 ngày. Kênh phản hồi không cập nhật chỉ số đối soát nhãn 7 ngày.

```sh
.venv/bin/python -B -m unittest discover -s tests -p scarff_integration.py
bash streaming/run-reviews.sh s2-review-new
.venv/bin/python -B -m p3.live_benchmark --mode pilot --rate 50 --warmup 10 --seconds 30
.venv/bin/python -B -m p3.live_benchmark --mode suite
.venv/bin/python -B -m p3.benchmark_resources runs/live-bench-45bdb663a9c7
bash streaming/run-s3.sh repeats runs/s3-a/report.json runs/s3-b/report.json runs/s3-c/report.json
```

Bài đầu chạy với B2 cục bộ. Script S2 dùng image đã build, JAR, B2, prepared P2 và dự án Compose mới. `p3.scarff reviews` ghép decisions và history đã commit với mẫu, ghi danh sách ổn định theo khóa review. Script kiểm tra hai kênh qua Kafka, huấn luyện hai ứng viên độc lập rồi dọn stack thử. Tệp đầu ra nằm dưới `runs/<run_id>/`.

Bộ đo live dùng các cổng mặc định cộng 12.000, tự dọn các volume tạm và giữ log theo run. Trước mỗi lượt, cần 12 GiB trống trên đĩa và 3.456 MiB RAM khả dụng. Bộ đo chờ RAM tối đa 15 phút và dừng lượt đang phát nếu còn dưới 768 MiB. Cần Docker, image scorer, JAR, bundle và CSV train chính thức. `suite` có thăm dò 100 và 200 giao dịch/giây, thử khởi động lại monitor và TaskManager, thăm dò 15 phút và ba lần chạy thường. `acceptance` chỉ chạy ba lượt thường. `verify` chạy hai lượt phục hồi và ba lượt thường trên cùng bản mã. Mỗi lượt thường khởi động 300 giây, đo 3.600 giây ở 50 giao dịch/giây. Dung sai toàn lượt 1%, mỗi cửa sổ 10 giây là 5%, khoảng ngừng tối đa 1 giây. Tốc độ phát live đọc `CLOCK_BOOTTIME` trên Linux để tính cả thời gian máy ngủ và tránh sai lệch khi đồng bộ giờ. S3 ghi `System.nanoTime()` và kiểm tra độ lệch với thời gian hệ thống. Hai bộ đo đều giữ số liệu theo giờ hệ thống để đối chiếu. Các khoảng trễ qua nhiều tiến trình vẫn dùng mốc UTC. Tách báo cáo live/Cassandra khỏi B2/ClickHouse. Ngưỡng đề xuất cho Cassandra từ ACK tới ghi xong là p95 ≤ 8 giây và p99 ≤ 15 giây. Xem điều kiện và kết quả từng lần trong `profile.json`, `result.json`, `resources.log`, `stack.log`.

`p3.benchmark_resources` nhận một hoặc nhiều thư mục lượt live đã hoàn tất. Các giá trị đỉnh được lấy trên mẫu định kỳ. RAM và CPU là tổng của các container trong một lần lấy mẫu, chưa tính tiến trình trên máy chủ. CPU có thể vượt 100% khi dùng nhiều lõi. Sau khi khôi phục TaskManager, bộ đếm có thể bắt đầu lại từ 0. Số lớn nhất quan sát được khi đó không đại diện tổng cả lượt.

Dung lượng gồm CSV, chỉ mục identity, SQLite, Kafka, Cassandra và checkpoint. Ước lượng thêm bằng mức tăng dung lượng trên mỗi bản tin sau khi lập chỉ mục, nhân số bản tin còn lại và cộng dung lượng lưu bản sao. Theo dõi dung lượng trống và checkpoint trong suốt lượt đo. Không cắt lịch sử fingerprint trong một phiên. Chỉ dọn sau khi sao lưu, kiểm tra tệp và xác nhận đúng run.

## Make targets

`make help` liệt kê các lệnh vận hành. Các target được định nghĩa trong Makefile:

| Target | Mô tả |
|---|---|
| `make help` | Liệt kê target và mô tả ngắn |
| `make test` | Chạy unittest với đủ extra |
| `make docker` | Kiểm tra Docker daemon và Compose |
| `make build-image` | Build scorer image |
| `make infra-up` | Khởi động Kafka, scorer, Cassandra và Flink |
| `make build-job` | Build JAR Flink bằng Maven |
| `make submit-job` | Submit/thay job Flink |
| `make port-forward` | Mở cổng localhost và dashboard consumer |
| `make refresh-scorer` | Nạp bundle đã chọn vào scorer |
| `make replay` | Phát CSV; nhận `CSV_FILE`, `IDENTITY_CSV`, `REPLAY_SPEED`, `REVIEW_LABELS` |
| `make pause`, `make resume` | Điều khiển producer |
| `make monitor`, `make view-saved` | Mở lại dashboard live hoặc phiên lưu trữ |
| `make report` | In báo cáo replay đã đối soát |
| `make clear-data` | Xóa dữ liệu phiên, dựng lại job và dashboard, giữ hạ tầng Compose đang chạy |
| `make live` | Chạy tuần tự từ kiểm tra Docker đến replay |
| `make reset`, `make reset-live` | Xóa stack và dữ liệu phiên; `reset-live` là alias |

## Tài liệu và giấy phép

- [SOP nghiên cứu và triển khai](SOP_IEEE_CIS_Fraud_Detection.md)
- [Từ điển dashboard](dashboard/NGHIEP_VU.md)
- [Nguồn nghiên cứu, papers và Kaggle](article/README.md)
- [License](LICENSE)
