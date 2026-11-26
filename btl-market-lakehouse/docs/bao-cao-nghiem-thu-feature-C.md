# Báo cáo nghiệm thu — thành viên C (luồng xử lý batch)

> Trình bày bằng lời thường để báo cáo với nhóm/giảng viên. Mỗi phần có đúng một
> dòng `→ Code` chỉ tới file và số dòng tương ứng trên branch `feature/C-batch`.
> Tài liệu này chỉ thêm mới, không sửa hàm hay lớp nào.

## 1. C nhận việc gì

C nhận phần "xử lý ở cuối ngày": lấy dữ liệu giao dịch đã được thu thập và lưu lại, dọn cho sạch, rồi tính ra các báo cáo và một kết quả học máy. Nói đơn giản: A lo tạo dữ liệu, D lo chỗ chứa, B lo tính nhanh theo thời gian thực, còn C lo tính lại đầy đủ, sạch sẽ và có lịch sử để nhìn lại sau này.

→ Code: `batch/README.md:1`

## 2. Dọn dữ liệu thô (bronze → silver)

C đọc các file JSON giao dịch, bỏ đi bản ghi thiếu mã giao dịch, thiếu mã tài sản hoặc thiếu thời gian, bỏ bản ghi có giá không dương hoặc volume âm. Thời gian được đưa về UTC. Sau đó C xóa các bản ghi trùng mã `trade_id` và giữ bản cuối cùng. Kết quả được lưu thành Parquet và chia theo loại tài sản + ngày, nên chạy lại nhiều lần cũng không bị nhân bản.

→ Code: `batch/jobs/bronze_to_silver.py:38`

## 3. Tính báo cáo ngày (silver → gold)

Từ các giao dịch đã sạch, C tự gom theo từng phút thành nến giá (mở, cao, thấp, đóng, volume, giá trung bình), rồi gom tiếp thành bảng mỗi ngày một dòng cho mỗi mã tài sản. Nhờ tự gom nến ngay trong luồng batch, C không cần mượn kết quả tính toán của B.

→ Code: `batch/jobs/silver_to_gold.py:44`

## 4. Các bảng phụ: tương quan, lợi suất, đặc trưng học máy

Từ bảng báo cáo ngày, C tính thêm ba thứ: độ tương quan giữa các mã trong 90 ngày gần nhất; đường lợi suất các kỳ hạn 2Y, 5Y, 10Y, 30Y kèm độ chênh 10Y-2Y; và bảng đặc trưng lợi nhuận/độ biến động để đưa vào học máy. Mỗi thứ được ghi thành một bảng riêng trong lớp gold.

→ Code: `batch/transforms.py:52`

## 5. Phân nhóm tài sản bằng MLlib

C dùng ba số liệu: lợi nhuận trung bình, độ biến động và volume trung bình. Các số liệu này được đưa về cùng thước đo rồi cho thuật toán KMeans chia thành 3 nhóm. Mỗi mã tài sản sẽ thuộc một nhóm; nếu bật tùy chọn đánh giá, chương trình in thêm điểm silhouette để biết nhóm có tách nhau rõ hay không.

→ Code: `batch/jobs/train_kmeans.py:47`

## 6. Chạy thử không cần Spark

Để nghiệm thu nhanh, C chuẩn bị sẵn một đường chạy chỉ dùng pandas: tự sinh 2.400 giao dịch mẫu, tự làm sạch, tự tính toán và ghi ra bốn file kết quả trong `data/batch/gold/`, cuối cùng in bảng tổng kết số dòng. Đường này chạy được cả trên máy yếu, không cần Java, Spark, MinIO hay Airflow.

→ Code: `batch/run_local_batch.py:29`

## 7. Tự động chạy hàng ngày

C có một lịch trình Airflow gồm bốn bước nối đuôi nhau: dọn dữ liệu, tính báo cáo, huấn luyện phân nhóm, rồi chạy kiểm tra chất lượng. Lịch chạy mỗi ngày một lần, không chạy bù các ngày cũ, và mỗi bước được thử lại 2 lần nếu lỗi.

→ Code: `batch/dags/market_lakehouse_dag.py:29`

## 8. Kết nối MinIO/S3

Khi chạy thật, C khai báo cho Spark biết địa chỉ MinIO, tài khoản và chế độ truy cập path-style. C cũng đặt múi giờ là UTC để các mốc thời gian không bị lệch, và tắt SSL khi endpoint dùng `http://` để đọc/ghi qua `s3a://` không bị lỗi chứng chỉ.

→ Code: `batch/spark_session.py:18`

## 9. Kiểm tra tự động

C có bốn bài kiểm tra: làm sạch và xóa trùng, bảng ngày + tương quan + lợi suất, đặc trưng học máy, và kiểm tra file lịch trình vẫn import được dù máy không cài Airflow. Cả bốn bài đều đạt.

→ Code: `batch/tests/test_transforms.py:10`

## 10. Kết quả đã chạy được trên máy hiện tại

Chạy kiểm tra tự động: 4 bài đều đạt. Chạy bản demo local: thu được 1.833 giao dịch đã sạch, 273 dòng báo cáo ngày, 78 cặp tương quan, 20 dòng đặc trưng học máy và 30 dòng lợi suất. Các bước dùng Spark, MinIO và Airflow mới chỉ kiểm tra trên giấy vì máy hiện tại thiếu Java và không đủ RAM/đĩa; danh sách công cụ cần chuẩn bị đã ghi trong hướng dẫn đi kèm.

→ Code: `batch/run_local_batch.py:52`

## 11. Phạm vi phụ thuộc và tài liệu đi kèm

Chạy local hoặc Spark local: C tự túc, không cần A, B hay D. Chạy full qua MinIO/Airflow: C cần hạ tầng của D và dữ liệu bronze đúng định dạng của A, nhưng vẫn không cần B. Các lệnh chạy từng bước, cảnh báo và cách xử lý lỗi được ghi trong hướng dẫn riêng của C.

→ Code: `docs/huong-dan-chay-feature-C.md:1`

## 12. Cấu hình máy cần thiết

Trả lời câu hỏi "RAM 4GB có đủ không": đủ cho chạy local và đủ (ở mức tối thiểu)
cho Spark local nếu giới hạn bộ nhớ; không đủ cho MinIO + Airflow cùng lúc. Bảng
chi tiết và lệnh chạy Spark với 2 luồng, driver 1GB được ghi trong hướng dẫn của C.
Điều cần lưu ý hơn RAM là đĩa: cài Java và Spark cần 3-5GB trống, trong khi máy hiện
tại chỉ còn khoảng 2,2GB.

→ Code: `docs/huong-dan-chay-feature-C.md:109`
