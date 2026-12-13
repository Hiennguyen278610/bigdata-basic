# Mục lục và minh chứng cho báo cáo PM2.5 Việt Nam

Mục lục bám cấu trúc tại mục 6.1 của [yêu cầu đồ án](<../Yêu cầu đồ án.md>). Toàn bộ các chương 1--9, Tài liệu tham khảo (APA 7) và Phụ lục đã được hoàn thiện dựa trên hệ thống `src/pm25_pipeline/` và kết quả thực nghiệm 36 tháng (01/2023--12/2025).

| Phần | Nội dung | Hình, bảng và minh chứng đã đưa vào PDF |
| --- | --- | --- |
| Bìa và thông tin sinh viên | Đề tài, học phần, lớp, giảng viên hướng dẫn, MSSV và họ tên | Khung bìa đôi theo mẫu SGU (`pages/bia.tex`). |
| Tóm tắt | Tối đa 250 từ, gồm bài toán, pipeline, công nghệ, dữ liệu và kết quả | Số liệu toàn kỳ và kết quả đối chiếu đơn luồng (`pages/tom_tat.tex`). |
| 1. Giới thiệu | Bối cảnh, mục tiêu, câu hỏi kỹ thuật, ranh giới `Storage → Processing` | Phân định ranh giới `src/` và `scripts/`. |
| 2. Cơ sở và công nghệ liên quan | PM2.5, QCVN/WHO, công thức vật lý (Magnus RH, gió, BLH), Spark + Arrow | Các phương trình vật lý và 4 cơ chế cốt lõi của Spark. |
| 3. Dữ liệu và yêu cầu | Nguồn GEOS-CF `.dods` + ERA5 `.h5` + geoBoundaries, cắt lưới 2 tầng | Bảng nguồn, hợp đồng dữ liệu và mẫu đã giải mã từ tệp thô, kèm đầu ra. |
| 4. Thiết kế hệ thống | Kiến trúc phân tách ranh giới, đồng bộ UTC, Broadcast Join, Spark Window | **Hình 4.1 (TikZ)** sơ đồ kiến trúc & Bảng lập luận công nghệ. |
| 5. Cài đặt và triển khai | Môi trường, tổ chức mô-đun, lệnh chạy tái lập và sự cố trong lõi | Bảng phiên bản phần mềm, khối lệnh tái lập. |
| 6. Thực nghiệm và đánh giá | Kiểm thử tính tay (`pytest`), kiểm toán Tầng 2, đo theo tải, đối chiếu Pandas, số luồng Spark và độ nhạy | Bảng kiểm toán, P95 theo năm, bảng và hình hiệu năng, bảng độ nhạy. |
| 7. Kết quả demo | Nhật ký chạy 36 tháng, truy vết 6 giờ Hà Nội 12/01/2025, 6 vùng & khí tượng | Log, ảnh Spark UI, truy vết, số ngày có đợt và nhóm ô liền kề. |
| 8. Thảo luận | Bài học kỹ thuật và giới hạn diễn giải | Phân tích khách quan và hướng cải tiến. |
| 9. Kết luận | Tổng hợp kết quả định lượng và khả năng tích hợp hạ nguồn | Kết nối với `Processing → Analytics` và `Presentation`. |
| Tài liệu tham khảo | 14 nguồn chính thức và học thuật trích dẫn đúng chuẩn BibLaTeX APA 7 | `references.bib` với cấu hình ngắt URL tối ưu. |
| Phụ lục | Cấu trúc kho mã nguồn, hướng dẫn tái lập, phân công đóng góp và minh bạch AI | Bảng B.1 và bản nháp khai báo phần việc AI. |

## Biên dịch

Chạy từ thư mục `docs/report` với XeLaTeX và Biber:

```sh
latexmk -xelatex -synctex=1 -file-line-error -halt-on-error -outdir=build main.tex
```

MSSV khi biên dịch được đọc từ `config/student.local.tex` nếu tệp có mặt. Tạo tệp này với dòng `\renewcommand{\StudentId}{MSSV-của-bạn}` để điền MSSV vào bìa.
