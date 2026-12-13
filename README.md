# PM2.5 và khí tượng Việt Nam (2023–2025)

Pipeline PySpark và Apache Arrow đọc dữ liệu NASA GEOS-CF và Copernicus ERA5, lọc lưới đất liền Việt Nam, ghép theo giờ và nhận diện các đợt PM2.5 cao. Mã xử lý nằm trong `src/pm25_pipeline/`, công cụ phụ trợ trong `scripts/` và báo cáo trong [docs/report](docs/report/outline.md).

## Cài đặt và lấy dữ liệu

Cài Python 3.11+, Java 17 hoặc 21 và `uv`. Từ bản clone, tải ZIP bằng GitHub CLI đã đăng nhập với quyền đọc repo. Chừa khoảng 3 GB cho ZIP và dữ liệu đã giải nén.

```sh
gh release download data-2023-2025 --pattern bigdata-basic-data.zip
python scripts/unpack_data.py
uv sync --locked --extra dev
```

Dùng `py -3 scripts/unpack_data.py` trên Windows hoặc `python3 scripts/unpack_data.py` trên macOS/Linux nếu máy dùng các lệnh đó. ZIP phục hồi `docs/data/{raw,reference,clean}`. Nếu các thư mục này đã tồn tại, dùng `--data-dir <thư-mục-khác>` để giữ dữ liệu hiện có. Xem [nguồn và cấu trúc dữ liệu](docs/data/README.md).

## Chạy và kiểm thử

Xem kết quả 36 tháng có sẵn rồi chạy thử tháng 01/2025 với đầu ra riêng.

```sh
uv run python scripts/benchmark_plot.py --top-n 10
uv run python -m pm25_pipeline.cli --months 2025-01 --clean-dir docs/data/demo --threshold 100 --min-hours 12
uv run --locked --extra dev pytest -q
```

Bỏ `--months 2025-01` để xử lý toàn kỳ. Giữ `--clean-dir` trỏ tới thư mục riêng nếu cần giữ kết quả đã giải nén.

## Tạo lại đầu vào và chạy thí nghiệm

Dùng các script tải sau khi dịch vụ nguồn sẵn sàng. ZIP ở trên có đủ dữ liệu cho pipeline.

```sh
uv run python scripts/build_vn_mask.py
uv run python scripts/download_pm25.py --start-month 2023-01 --end-month 2025-12 --workers 4
uv run python scripts/download_weather.py --start-month 2023-01 --end-month 2025-12 --workers 6
```

Các lệnh sau dùng đầu ra toàn kỳ tại `docs/data/clean/` và ghi kết quả vào `docs/data/clean/metrics/`.

```sh
uv run python scripts/run_episode_sensitivity.py --threshold 50 75 100 150 --min-hours 6 12 24
uv run python scripts/audit_report_data.py
uv run python scripts/audit_regional_episodes.py
```

Các phép đo sau chạy trên Linux. Phép đo giới hạn RAM dùng `systemd-run --user` và cgroup v2.

```sh
uv run python scripts/run_pandas_baseline.py
uv run python scripts/run_resource_benchmark.py
uv run python scripts/run_repeat_memory_benchmarks.py
```
