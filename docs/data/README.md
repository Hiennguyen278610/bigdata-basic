# Dữ liệu đồ án

## 1. Phạm vi dữ liệu đã chốt

Đồ án nghiên cứu bụi mịn PM2.5 và khí tượng theo giờ trên **toàn bộ Việt Nam**, từ **01/01/2023 đến hết 31/12/2025** (**36 tháng**, tương ứng `1.096` ngày = `26.304` giờ).

| Thành phần | Nguồn công khai | Độ phân giải & Định dạng thô (`raw/`) | Vai trò & Biến vật lý gốc |
| --- | --- | --- | --- |
| **PM2.5 (`pm25_rh35_gcc`)** | **NASA GEOS-CF v1** (`chm_tavg_1hr_g1440x721_v1` qua OPeNDAP DAP2) | Lưới `0,25° × 0,25°`, trung bình giờ (`:30` UTC), tệp nhị phân XDR `.dods` (`72` tệp, hai phần mỗi tháng) | Nồng độ khối lượng PM2.5 bề mặt ở độ ẩm 35% (`µg/m³`, giá trị mô hình ước tính; sentinel thiếu `1.0E15`). |
| **Khí tượng (5 biến vật lý gốc)** | **Copernicus ERA5** (kho chuẩn hóa `NSF-NCAR Curated ERA5 e5.oper.an.sfc` trên AWS Open Data) | Lưới `0,25° × 0,25°`, theo giờ (`:00` UTC), tệp HDF5/NetCDF4 nén `.h5` (`36` tệp tháng) | `VAR_2T` (nhiệt độ 2m, `K`), `VAR_2D` (điểm sương 2m, `K`), `VAR_10U` & `VAR_10V` (vector gió đông/bắc 10m, `m/s`), `BLH` (độ cao lớp biên khí quyển, `m`). |
| **Mặt nạ ranh giới tĩnh** | **geoBoundaries VNM ADM1** (`reference/vn_grid_mask.csv`) | `1.891` tâm ô lưới trong khung `8,5°–23,5°B, 102,0°–109,5°Đ` | Xác định **453 ô lưới (`24,0%`)** nằm trong đất liền Việt Nam (phủ **63/63 tỉnh/thành đất liền**), loại bỏ `1.438` ô biển và nước lân cận. |

> **Lưu ý học thuật:** Giá trị PM2.5 từ NASA GEOS-CF v1 là nồng độ ước tính từ mô hình đồng hóa hóa học khí quyển, không phải số đo trực tiếp từ trạm mặt đất. Trong khâu `Storage → Processing` (`src/`), PySpark tự động chuyển đổi `K → °C`, tính độ ẩm tương đối `RH (%)` theo công thức WMO August–Roche–Magnus từ `(T, Td)`, tổng hợp vector gió `(u10, v10)` thành tốc độ gió (`m/s`) và hướng gió khí tượng (`0..360°`), đồng thời bảo toàn độ cao lớp biên `BLH (m)` để đánh giá hiện tượng nghịch nhiệt giữ bụi.

---

## 2. Quy mô bản ghi toàn kỳ 36 tháng (`01/2023 – 12/2025`)

- **Đầu vào thô tại `raw/` (khung chữ nhật Tầng 1: `61 × 31 = 1.891` ô × `26.304` giờ):**
  - **Dust (PM2.5 — GEOS-CF):** **`49.740.864` bản ghi** (`72` tệp `.dods`, tổng ~`200 MB`).
  - **Weather (Khí tượng — ERA5):** **`49.740.864` bản ghi × 5 biến** (`36` tệp `.h5`, tổng ~`684 MiB`).
  - **Tổng cộng đầu vào thô:** **`99.481.728` bản ghi** (~`99,5` triệu dòng).
- **Đầu ra chuẩn hóa tại `clean/` (sau lọc Tầng 2: `453` ô đất liền Việt Nam × `26.304` giờ):**
  - **Bảng theo giờ (`hourly_pm25_weather.parquet`):** **`11.915.712` dòng** phân vùng theo `year, month`.
  - **Bảng đợt bụi cao (`high_pm25_episodes.parquet` & `.csv`):** Các chuỗi giờ liên tiếp vượt ngưỡng nồng độ kèm đặc trưng nhiệt độ, gió, độ ẩm và độ cao lớp biên `BLH`.
  - **Nhật ký kiểm toán (`metrics/run_report.json`):** Đối chiếu chất lượng trước/sau xử lý và thời gian thực thi từng chặng.

## Nguồn và điều khoản phân phối

- PM2.5 từ [NASA GMAO GEOS-CF](https://gmao.gsfc.nasa.gov/gmao-products/geos-cf/).
- Contains modified Copernicus Climate Change Service information 2023–2025. Neither the European Commission nor ECMWF is responsible for any use that may be made of the Copernicus information or data it contains. Nguồn [NSF NCAR Curated ERA5](https://registry.opendata.aws/nsf-ncar-era5/) và [điều khoản dữ liệu UCAR](https://www.ucar.edu/terms-of-use/data).
- Ranh giới từ [geoBoundaries gbOpen VNM ADM1](https://www.geoboundaries.org/api), Runfola và cộng sự (2020), [DOI 10.1371/journal.pone.0231866](https://doi.org/10.1371/journal.pone.0231866).
