# Nghiệp vụ Trung tâm Kiểm soát Giao dịch

Dashboard dùng cùng thanh điều hướng cho mọi người. Các nhu cầu công việc bên dưới định hướng việc chọn số liệu, biểu đồ và luồng tra cứu. Số liệu phiên lấy từ giao dịch mô phỏng đang mở.

## Điều hướng

| Tab | Nội dung |
|---|---|
| Tổng quan | Tổng giá trị, số giao dịch và tỷ lệ cảnh báo theo tháng UTC. So sánh theo ngày, tuần, tháng hoặc quý. Nhịp tiếp nhận dùng một biểu đồ cột với chế độ 24 giờ gần nhất và theo ngày. |
| Giao dịch | Một sổ giao dịch để xem gần đây, tra mã trên toàn bộ dữ liệu hoặc lọc ngày, giờ và trạng thái. Biểu đồ cơ cấu theo nhóm sản phẩm và khoảng tiền. |
| Rủi ro | Một danh sách cảnh báo theo ngày, kết quả xác minh, phân bố điểm có mốc ngưỡng và mục Chính sách cảnh báo. |
| Vận hành | Bản tin qua từng chặng theo đồng hồ xử lý, tồn đọng, bản tin chờ lâu nhất, phân vị độ trễ và lý do cần kiểm tra. |
| Đối soát | Đối chiếu đầu vào với kết quả, tra ngoại lệ, lịch sử đổi ngưỡng, nguồn dữ liệu, mã kiểm chứng và chất lượng dữ liệu. |

Nền lịch sử, mốc tháng 8 và tham chiếu tháng 7 chỉ hiện khi cả hai tệp test khớp SHA-256 chính thức, dùng đúng bundle `blend-lgbm-xgb-history` phiên bản `ad1678cb…` và giữ nguyên ngưỡng mặc định suốt phiên. Nguồn train, CSV riêng và phiên cũ dùng khoảng thời gian quan sát thực tế. Tab Đối soát ghi nguồn, giao thức huấn luyện, độ phủ nhãn theo vai trò và ngưỡng lúc nhận quyết định. Đây là thống kê phát lại. Với nguồn chưa rõ vai trò, tỷ lệ đánh giá để trống.

Trong **Tổng quan → Theo tháng**, kỳ mới nhất được chọn mặc định. Sổ tháng 8 hiển thị ngày 01/08 **Chưa có dữ liệu giao dịch**, với **Đã có nhãn: 0** và **Chưa có nhãn** ở hai cột gian lận. Kết quả chấm hồi cứu 01/07 được trình bày riêng dưới dạng số liệu tham chiếu. Tổng tháng, biểu đồ và tra cứu của tháng 8 lấy giao dịch đã được tiếp nhận từ 02/08. Dấu tạm tính chỉ dùng cho ngày mới nhất còn đang được quan sát. Khi so cùng kỳ tháng trước, hai vế tính cùng số ngày trọn vẹn và yêu cầu có dữ liệu từ đầu kỳ trước.

Nền lịch sử lấy tổng `TransactionAmt` và số mã giao dịch duy nhất của từng ngày UTC trong `train_transaction.csv` từ tháng 1 đến tháng 6/2018. Tháng 1 bắt đầu có bản ghi ngày 02/01. Hai ngày 01–02/07 của tập train nằm ngoài nền, nên tháng 7 là **Không có dữ liệu** trong báo cáo. Bảng lịch sử dùng `isFraud` từ CSV để đếm nhãn và gian lận có nhãn. Các cột đã chấm, cảnh báo và số gian lận bắt được dùng kết quả chấm hồi cứu của tổ hợp LightGBM + XGBoost có lịch sử giao dịch, với ngưỡng mặc định **0,045225443910386014**. Xem [cấu hình mô hình](../configs/s1-capacity-history.json) và kết quả cục bộ trong `runs/capacity-model-v2/live-policy.json`. Số liệu mô tả lịch sử và nằm ngoài số đếm của phiên test. Bảng **So sánh** dùng một cột giá trị và một cột số giao dịch cho cả hai giai đoạn. Kỳ chưa được quan sát hiển thị **Không có dữ liệu**. Kỳ có phạm vi quan sát mà không có giao dịch hiển thị số 0. Cột **Phạm vi ghi nhận** ghi rõ ngày được tính và các khoảng đầu hoặc cuối kỳ chưa có dữ liệu. Kỳ ghi nhận của phiên tính từ tháng 8, giữ riêng với nền lịch sử. Bảng hiển thị phạm vi ngày thực có dữ liệu để nhận ra kỳ chưa đủ.

## Vai trò, quyết định và biểu đồ

| Vai trò | Câu hỏi và hành động | Cách biểu diễn | Nguồn trong demo và phần nghiệp vụ cần bổ sung |
|---|---|---|---|
| Chủ tịch và ban điều hành | Quy mô giao dịch và cảnh báo đang thay đổi thế nào? Kỳ nào cần xem sâu? | Một số tổng chính, hai đường đồng kỳ cho giá trị và khối lượng, bảng kỳ có kỳ tạm tính, drill-down tới ngày | **Tổng quan** dùng giao dịch đã ghi nhận có mã và giờ hợp lệ. Báo cáo tổn thất và mức độ rủi ro cần dữ liệu tài chính đã đối soát, số liệu so kỳ và khẩu vị rủi ro đã duyệt. |
| Tài chính và kế toán đối soát | Tổng giá trị do luồng ghi nhận có khớp bảng chi tiết? Kỳ nào còn thiếu? | Tổng tháng, bảng theo ngày và liên kết từ ngày tới từng giao dịch. Khi có sổ thanh toán, thêm bảng chênh lệch theo tiền tệ và biểu đồ cầu nối từ giá trị ghi nhận tới tổn thất ròng. | **Tổng quan** cộng `TransactionAmt` của CSV theo giao dịch hợp lệ đã ghi nhận. Tổn thất, thu hồi, quyết toán, tỷ giá và kỳ hạch toán cần dữ liệu nghiệp vụ riêng. |
| Quản lý thanh toán, thẻ và sản phẩm | Nhóm nào chiếm phần lớn giá trị? Khoảng tiền nào có tỷ lệ cảnh báo cao? | Thanh ngang xếp hạng giá trị theo nhóm, thanh tỷ lệ theo khoảng tiền, bảng có tử số/mẫu số để kiểm tra mẫu nhỏ | **Cơ cấu giao dịch** dùng mã `ProductCD`. Để theo dõi kênh, merchant hoặc loại thẻ của ngân hàng cần danh mục và khóa nghiệp vụ đã xác minh. |
| Quản lý chi nhánh và điều phối ca | Hồ sơ nào thuộc đơn vị tôi? Ca nào thường quá tải? | Bảng công việc theo ưu tiên, cột chồng theo tuổi tồn và heatmap ngày × giờ | **Nhịp tiếp nhận** cung cấp mẫu theo giờ. Phạm vi chi nhánh và tuổi hồ sơ cần đơn vị phụ trách, hàng đợi, người xử lý và thời hạn thực tế. |
| Giám đốc quản lý rủi ro | Ngưỡng hiện tại tạo bao nhiêu cảnh báo, độ phủ nhãn đến đâu và bao nhiêu gian lận đã được bắt? | Phân bố điểm, số đối chiếu qua từng nhóm, ma trận trên cohort có nhãn. Đường precision–recall theo năng lực review đặt trong khu vực đánh giá hồi cứu đã khóa. | **Rủi ro** cho số trong ngày. **Cơ cấu giao dịch** so tỷ lệ và số nhãn theo nhóm. Đường ngân sách phải giữ cùng cohort, mô hình, cách chọn và mốc nhãn. |
| Điều tra viên gian lận | Giao dịch nào đáng kiểm tra trước? Có dấu hiệu lặp trên cùng thực thể? | Bảng có score, giá trị, trạng thái nhãn và chi tiết giao dịch. Khi có khóa thực thể đã xác minh, dùng sơ đồ nút–cạnh trên từng hồ sơ nghi vấn. | **Danh sách cảnh báo** hiển thị toàn bộ cảnh báo theo ngày, sắp theo điểm, có bộ lọc tình trạng xác minh và mở được từng giao dịch. Hồ sơ, phân việc, ghi chú và quan hệ thực thể cần nguồn nghiệp vụ. |
| Chăm sóc khách hàng và tra soát | Giao dịch người dùng hỏi đang ở trạng thái nào? Đã có kết quả xác minh chưa? | Tìm mã giao dịch, timeline, bảng tác vụ quá hạn theo tuổi hồ sơ | **Tra cứu** có thời gian tiếp nhận, kết quả và công bố nhãn. Tranh chấp, hoàn tiền và SLA phản hồi cần mã hồ sơ và sự kiện từ hệ thống chăm sóc khách hàng. |
| Trực hệ thống và điều phối sự cố | Tồn đọng ở đâu, độ trễ tăng ở chặng nào, có bao nhiêu bản tin lỗi? | Đường tiến độ theo chặng trên chung trục giờ máy, bảng phân vị độ trễ, thanh thể hiện lý do cần kiểm tra | **Vận hành** dùng mốc quan sát từ pipeline. Mở rộng theo dõi consumer lag, checkpoint và tài nguyên định kỳ khi có lịch sử đo. |
| Kiểm toán và kiểm soát nội bộ | Từ số tổng có thể truy về offset, giao dịch, model và ngưỡng không? | KPI đối soát, bảng ngoại lệ, timeline giao dịch và nhật ký thay đổi | **Đối soát** cung cấp offset nguồn, hash bundle và lịch sử đổi ngưỡng kể từ khi có bảng nhật ký. Ghi danh tính người thao tác, phê duyệt và lưu giữ bất biến cần triển khai khi có hệ thống tài khoản và chính sách dữ liệu. |
| Quản trị dữ liệu và chủ mô hình | Chỉ số thiếu dữ liệu ở đâu, nhãn đã đủ tuổi chưa và mô hình nào tạo điểm? | Bảng độ phủ theo nhóm, đường thiếu dữ liệu theo kỳ, bảng lineage và phiên bản | **Chất lượng dữ liệu** cho biết độ đầy đủ của mã, giờ và giá trị. **Cơ cấu giao dịch** cho biết độ phủ nhãn theo nhóm. **Đối soát** có mã phiên bản và mã kiểm chứng. Theo dõi drift và chất lượng mô hình dùng kỳ so sánh đã khóa, tách đánh giá hồi cứu khỏi replay train. |

## Từ điển chỉ số dùng chung

| Chỉ số | Phạm vi và công thức |
|---|---|
| Giá trị giao dịch ghi nhận | Tổng `TransactionAmt` có số tiền trên bản tin Kafka đầu tiên của mỗi mã giao dịch có thời gian CSV hợp lệ trong phiên. Chỉ số độc lập với kết quả chấm. Giao diện biểu diễn giá trị bằng đô la Mỹ ($) theo đơn vị quy ước cho bộ dữ liệu. Phép cộng giữ nguyên số tiền trong nguồn. Độ phủ số tiền là số giao dịch có số tiền chia số giao dịch ghi nhận. Độ phủ chấm là số có điểm chia số ghi nhận trong cùng kỳ. |
| Ngày, tuần, tháng, quý | UTC trên đồng hồ mô phỏng từ `TransactionDT`. Tuần bắt đầu thứ Hai. Tháng và quý theo lịch. Kỳ bị cắt bởi bộ lọc hoặc chỉ mới quan sát một phần được đánh dấu tạm tính. |
| Tỷ lệ cảnh báo | Số cảnh báo thực tế đã ghi chia số giao dịch đã chấm trong cùng nhóm. Đọc cùng tử số, mẫu số và ngưỡng đã dùng tại lúc ghi cảnh báo. |
| Độ phủ và kết quả nhãn | Số giao dịch đã có nhãn chia số đã chấm. Trong sổ tháng, **Tổng số gian lận** đếm giao dịch có nhãn gian lận, còn **Số gian lận bắt được** đếm giao dịch có nhãn gian lận đã phát cảnh báo. Nhãn đang chờ và nhãn ngoài phạm vi được theo dõi riêng. Số gian lận có nhãn và số đã được cảnh báo được so trên cùng phạm vi nhãn. |
| Tiến độ và độ trễ | Bản tin mỗi phút theo thời gian máy, trên 30 ô phút tới mốc xử lý gần nhất. Các phân vị dùng tập bản ghi đã quan sát trong cửa sổ, kèm số mẫu. |
| Đối soát | Với offset nguồn đã thấy, tổng đầu vào bằng số có điểm + số vào DLQ + số chưa có kết quả. Số đã lưu Cassandra nằm trong nhóm có điểm. Kết quả đến trước bản ghi nguồn được theo dõi riêng. |

Các tab dùng cùng chỉ mục SQLite của phiên. CSV là nguồn replay và Cassandra lưu dữ liệu phục vụ truy vết mô phỏng. Luồng mô phỏng chấm điểm để hỗ trợ rà soát và ghi cảnh báo. Dashboard hiển thị điểm xếp hạng. Các vai trò ở trên mô tả nhu cầu và quyền cần thiết khi triển khai ngân hàng. Dashboard chạy localhost dùng chế độ demo.

## Áp dụng từ slide

- *Data governance* và *Data Integration and Preprocessing* dùng để ghi nguồn, đơn vị, mốc dữ liệu, số thiếu và nghĩa của từng trạng thái.
- *OLTP and OLAP* dùng để xác định chiều thời gian, kỳ lịch và phân cấp từ quý tới giao dịch. Truy vấn bảng đọc cục bộ để hạn chế tác động lên pipeline.
- *Visual Encoding*, *Graphical Perception* và *Principles of Figure Design* dùng vị trí và chiều dài cho số lượng, thanh ngang cho nhóm, đường cho thời gian, và chữ kèm dấu hiệu trực quan cho kỳ tạm tính.
- *Storytelling with Data* dùng tổng quan, ngữ cảnh và truy xuống chi tiết theo quyết định của người xem.

## Triển khai

Đưa lên ngân hàng cần danh tính đăng nhập, phân quyền phía máy chủ, phạm vi đơn vị, nhật ký người thao tác và chính sách lưu giữ. Các tên thành phần hiển thị theo chức năng. Nguồn, tệp và tốc độ phát được ghi trong mục **Nguồn và phạm vi dữ liệu** tại Đối soát. Định danh phiên bản và mã kiểm chứng nằm trong phần chi tiết nghiệp vụ kiểm toán.
