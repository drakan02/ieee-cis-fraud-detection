# FraudSquad IEEE-CIS và lời giải hạng nhất Kaggle

FraudSquad của Chris Deotte và Konstantin Yakovlev đứng đầu private leaderboard IEEE-CIS Fraud Detection 2019. Bản chụp lịch sử ghi **0,945884 private ROC-AUC** và **0,967722 public ROC-AUC**. Bài đồng tác giả Deotte công bố các giá trị làm tròn 0,9459 và 0,9677. IEEE CIS xác nhận đội thắng. [Leaderboard Kaggle](https://www.kaggle.com/c/ieee-fraud-detection/leaderboard) · [Ảnh leaderboard lịch sử, trang 3–4](https://people.cs.ksu.edu/~okerinde/research_presentation/ieee_fraud_detection.pdf#page=4) · [Công bố IEEE CIS](IEEE-CIS-newsletter-84.pdf) · [Bản lưu bài NVIDIA](NVIDIA-Deotte-winning-fraud-solution.html)

## Lời giải đã công bố

- Đội phát triển độc lập các nhánh XGBoost, CatBoost và LightGBM để tạo khác biệt về đặc trưng và khả năng xếp hạng các nhóm UID đã thấy hoặc chưa thấy. Mô tả chính thức đề cập một bài nộp stack LightGBM trên dự đoán CatBoost và XGBoost và một bài nộp trộn đều.
- Yakovlev báo điểm private CatBoost 0,940826, LightGBM 0,938359, XGBoost 0,932369 và trộn đều 0,944795. Điểm riêng của từng notebook phải đi với đúng version và dữ liệu đầu vào của notebook đó.
- Deotte xây UID đại diện từ `card1`, `addr1` và `floor(TransactionDT / 86400 − D1)`. Bản notebook dùng thêm frequency encoding và thống kê nhóm từ batch train/test. Postprocessing theo UID dùng điểm trung bình của các giao dịch cùng proxy. Đội cũng kiểm tra các khoảng train/test có gap và dùng GroupKFold theo tháng để ghép mô hình.
- Đặc trưng, các báo cáo CV và hậu xử lý này có mục đích khác nhau. dự án IEEE-CIS chỉ dùng phép tính point-in-time trong bundle luồng. Thí nghiệm trên toàn batch official test thuộc protocol Kaggle riêng.

[Nguồn trích chính thức của Kaggle](https://www.kaggle.com/solution-write-up-documentation) · [Bài tóm tắt của Yakovlev](https://www.kaggle.com/c/ieee-fraud-detection/discussion/111257) · [Bài đồng tác giả Deotte trên NVIDIA](https://developer.nvidia.com/blog/leveraging-machine-learning-to-detect-fraud-tips-to-developing-a-winning-kaggle-solution/)

## Liên kết gốc và bản có trong thư mục

| Tài liệu | Nguồn và tình trạng |
|---|---|
| FraudSquad Part 1 | [Thảo luận gốc 111284](https://www.kaggle.com/competitions/ieee-fraud-detection/discussion/111284). Link giữ nguyên. Trang Kaggle và snapshot thử từ Wayback chưa cung cấp thân bài đầy đủ trong lần thu thập này. |
| FraudSquad Part 2 | [Write-up gốc](https://www.kaggle.com/competitions/ieee-fraud-detection/writeups/fraudsquad-1st-place-solution-part-2) · [Thảo luận 111308](https://www.kaggle.com/c/ieee-fraud-detection/discussion/111308). Cùng giới hạn thân bài với Part 1. |
| Chris Deotte RAPIDS XGBoost | [Notebook IPYNB](Deotte-RAPIDS.ipynb) · [Response API lưu gốc](Deotte-RAPIDS-api-response.json) · [Export mã dễ đọc](Deotte-RAPIDS-source.txt) · [Notebook chính thức](https://www.kaggle.com/code/cdeotte/rapids-feature-engineering-fraud-0-96). |
| Giải thích feature và UID | [Feature Engineering Techniques](https://www.kaggle.com/c/ieee-fraud-detection/discussion/108575) · [How to Find UIDs](https://www.kaggle.com/c/ieee-fraud-detection/discussion/111510) · [UID và group aggregation](https://www.kaggle.com/c/ieee-fraud-detection/discussion/111453). Các URL này được lưu để tra trực tiếp. |
| Notebook của Yakovlev | [CatBoost](https://www.kaggle.com/code/kyakovlev/ieee-catboost-baseline-with-groupkfold-cv) · [LightGBM](https://www.kaggle.com/code/kyakovlev/ieee-lgbm-with-groupkfold-cv) · [Feature engineering](https://www.kaggle.com/code/kyakovlev/ieee-fe-with-some-eda) · [UID v6](https://www.kaggle.com/code/kyakovlev/ieee-uid-detection-v6). Các endpoint tải lại chưa cung cấp file hợp lệ. |
| Luật và dữ liệu cuộc thi | [Tổng quan](https://www.kaggle.com/competitions/ieee-fraud-detection/overview) · [Dữ liệu](https://www.kaggle.com/competitions/ieee-fraud-detection/data) · [Điều kiện sử dụng](https://www.kaggle.com/competitions/ieee-fraud-detection/rules). |

Ghi chú này tóm lược các nguồn có thể đối chiếu và dùng cùng [ma trận nghiên cứu](../doi-chieu-nghien-cuu.md). Muốn tái lập toàn bộ bài nộp thắng còn cần config, UID reconstruction cuối, folds, trọng số hoặc meta-model và artifact tương ứng. Bài nộp dự án IEEE-CIS được so bằng điểm Kaggle trả về với hash của đúng bundle đã khóa.

