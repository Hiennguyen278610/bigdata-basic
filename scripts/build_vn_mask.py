#!/usr/bin/env python3
"""Auxiliary script (outside Storage -> Processing): build static Vietnam 0.25-deg grid mask."""

import argparse
import csv
import json
from pathlib import Path
import requests

GEOBOUNDARIES_ADM1_URL = (
    "https://www.geoboundaries.org/data/snapshots/"
    "1c423398df24ddf6e730b116567d2181c9782778d0459c3f3b76ca2f9f12b6bc/"
    "gbOpen/VNM/ADM1/geoBoundaries-VNM-ADM1_simplified.geojson"
)

REGION_BY_PROVINCE = {
    # Đồng bằng sông Hồng
    "Hà Nội": "Đồng bằng sông Hồng",
    "Vĩnh Phúc": "Đồng bằng sông Hồng",
    "Bắc Ninh": "Đồng bằng sông Hồng",
    "Quảng Ninh": "Đồng bằng sông Hồng",
    "Hải Dương": "Đồng bằng sông Hồng",
    "Hải Phòng": "Đồng bằng sông Hồng",
    "Hưng Yên": "Đồng bằng sông Hồng",
    "Thái Bình": "Đồng bằng sông Hồng",
    "Hà Nam": "Đồng bằng sông Hồng",
    "Nam Định": "Đồng bằng sông Hồng",
    "Ninh Bình": "Đồng bằng sông Hồng",
    # Trung du và miền núi phía Bắc
    "Hà Giang": "Trung du và miền núi phía Bắc",
    "Cao Bằng": "Trung du và miền núi phía Bắc",
    "Bắc Kạn": "Trung du và miền núi phía Bắc",
    "Tuyên Quang": "Trung du và miền núi phía Bắc",
    "Lào Cai": "Trung du và miền núi phía Bắc",
    "Yên Bái": "Trung du và miền núi phía Bắc",
    "Thái Nguyên": "Trung du và miền núi phía Bắc",
    "Lạng Sơn": "Trung du và miền núi phía Bắc",
    "Bắc Giang": "Trung du và miền núi phía Bắc",
    "Phú Thọ": "Trung du và miền núi phía Bắc",
    "Điện Biên": "Trung du và miền núi phía Bắc",
    "Lai Châu": "Trung du và miền núi phía Bắc",
    "Sơn La": "Trung du và miền núi phía Bắc",
    "Hòa Bình": "Trung du và miền núi phía Bắc",
    # Bắc Trung Bộ và Duyên hải miền Trung
    "Thanh Hóa": "Bắc Trung Bộ và Duyên hải miền Trung",
    "Nghệ An": "Bắc Trung Bộ và Duyên hải miền Trung",
    "Hà Tĩnh": "Bắc Trung Bộ và Duyên hải miền Trung",
    "Quảng Bình": "Bắc Trung Bộ và Duyên hải miền Trung",
    "Quảng Trị": "Bắc Trung Bộ và Duyên hải miền Trung",
    "Thừa Thiên Huế": "Bắc Trung Bộ và Duyên hải miền Trung",
    "Thừa Thiên - Huế": "Bắc Trung Bộ và Duyên hải miền Trung",
    "Đà Nẵng": "Bắc Trung Bộ và Duyên hải miền Trung",
    "Quảng Nam": "Bắc Trung Bộ và Duyên hải miền Trung",
    "Quảng Ngãi": "Bắc Trung Bộ và Duyên hải miền Trung",
    "Bình Định": "Bắc Trung Bộ và Duyên hải miền Trung",
    "Phú Yên": "Bắc Trung Bộ và Duyên hải miền Trung",
    "Khánh Hòa": "Bắc Trung Bộ và Duyên hải miền Trung",
    "Ninh Thuận": "Bắc Trung Bộ và Duyên hải miền Trung",
    "Bình Thuận": "Bắc Trung Bộ và Duyên hải miền Trung",
    # Tây Nguyên
    "Kon Tum": "Tây Nguyên",
    "Gia Lai": "Tây Nguyên",
    "Đắk Lắk": "Tây Nguyên",
    "Đăk Lăk": "Tây Nguyên",
    "Đắk Nông": "Tây Nguyên",
    "Lâm Đồng": "Tây Nguyên",
    # Đông Nam Bộ
    "Bình Phước": "Đông Nam Bộ",
    "Tây Ninh": "Đông Nam Bộ",
    "Bình Dương": "Đông Nam Bộ",
    "Đồng Nai": "Đông Nam Bộ",
    "Bà Rịa - Vũng Tàu": "Đông Nam Bộ",
    "Bà Rịa-Vũng Tàu": "Đông Nam Bộ",
    "Bà Rịa–Vũng Tàu": "Đông Nam Bộ",
    "Ho Chi Minh": "Đông Nam Bộ",
    "Hồ Chí Minh": "Đông Nam Bộ",
    "TP. Hồ Chí Minh": "Đông Nam Bộ",
    "Thành phố Hồ Chí Minh": "Đông Nam Bộ",
    # Đồng bằng sông Cửu Long
    "Long An": "Đồng bằng sông Cửu Long",
    "Tiền Giang": "Đồng bằng sông Cửu Long",
    "Bến Tre": "Đồng bằng sông Cửu Long",
    "Trà Vinh": "Đồng bằng sông Cửu Long",
    "Vĩnh Long": "Đồng bằng sông Cửu Long",
    "Đồng Tháp": "Đồng bằng sông Cửu Long",
    "An Giang": "Đồng bằng sông Cửu Long",
    "Kiên Giang": "Đồng bằng sông Cửu Long",
    "Cần Thơ": "Đồng bằng sông Cửu Long",
    "Hậu Giang": "Đồng bằng sông Cửu Long",
    "Sóc Trăng": "Đồng bằng sông Cửu Long",
    "Bạc Liêu": "Đồng bằng sông Cửu Long",
    "Cà Mau": "Đồng bằng sông Cửu Long",
}


def point_in_ring(lon: float, lat: float, ring: list) -> bool:
    inside = False
    n = len(ring)
    j = n - 1
    for i in range(n):
        xi, yi = ring[i][0], ring[i][1]
        xj, yj = ring[j][0], ring[j][1]
        if ((yi > lat) != (yj > lat)) and (
            lon < (xj - xi) * (lat - yi) / (yj - yi + 1e-15) + xi
        ):
            inside = not inside
        j = i
    return inside


def point_in_geom(lon: float, lat: float, geom: dict) -> bool:
    polys = [geom["coordinates"]] if geom["type"] == "Polygon" else geom["coordinates"]
    for poly in polys:
        if point_in_ring(lon, lat, poly[0]):
            if not any(point_in_ring(lon, lat, hole) for hole in poly[1:]):
                return True
    return False


def ensure_geojson(geojson_path: Path) -> dict:
    geojson_path.parent.mkdir(parents=True, exist_ok=True)
    if not geojson_path.exists():
        resp = requests.get(GEOBOUNDARIES_ADM1_URL, timeout=30)
        resp.raise_for_status()
        geojson_path.write_bytes(resp.content)
    return json.loads(geojson_path.read_text(encoding="utf-8"))


def build_mask(geojson_path: Path, out_csv_path: Path) -> None:
    gj = ensure_geojson(geojson_path)
    provs = []
    for feat in gj["features"]:
        raw_name = feat["properties"].get("shapeName", "").strip()
        geom = feat["geometry"]
        polys = [geom["coordinates"]] if geom["type"] == "Polygon" else geom["coordinates"]
        xs = [pt[0] for poly in polys for pt in poly[0]]
        ys = [pt[1] for poly in polys for pt in poly[0]]
        provs.append((raw_name, (min(xs), min(ys), max(xs), max(ys)), geom))

    lats = [round(8.5 + 0.25 * i, 2) for i in range(61)]  # 8.5 .. 23.5
    lons = [round(102.0 + 0.25 * j, 2) for j in range(31)]  # 102.0 .. 109.5

    out_csv_path.parent.mkdir(parents=True, exist_ok=True)
    in_vn_count = 0
    with open(out_csv_path, "w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(["grid_id", "lat", "lon", "in_vietnam", "province_name", "region_name"])
        for lat in lats:
            for lon in lons:
                grid_id = f"VN025_{lat:05.2f}N_{lon:06.2f}E".replace(".", "p")
                matched_prov = ""
                for pname, (x0, y0, x1, y1), geom in provs:
                    if x0 <= lon <= x1 and y0 <= lat <= y1:
                        if point_in_geom(lon, lat, geom):
                            matched_prov = pname
                            break
                in_vn = bool(matched_prov)
                if in_vn:
                    in_vn_count += 1
                region = REGION_BY_PROVINCE.get(matched_prov, "Khác" if in_vn else "")
                writer.writerow([grid_id, f"{lat:.2f}", f"{lon:.2f}", str(in_vn).lower(), matched_prov, region])

    print(
        f"Saved mask to {out_csv_path}: {in_vn_count}/{len(lats)*len(lons)} grid cells inside Vietnam land boundary."
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate static 0.25-deg Vietnam land grid mask.")
    parser.add_argument(
        "--geojson",
        type=Path,
        default=Path("docs/data/reference/vn_adm1.geojson"),
    )
    parser.add_argument(
        "--out",
        type=Path,
        default=Path("docs/data/reference/vn_grid_mask.csv"),
    )
    args = parser.parse_args()
    build_mask(args.geojson, args.out)


if __name__ == "__main__":
    main()
