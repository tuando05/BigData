#!/usr/bin/env python3
"""Tai du lieu nguon (2019-Oct.csv) va PostgreSQL JDBC driver cho BigLearning.

Vi du:
    # Chi kiem tra / tai JDBC driver cho Spark (postgresql-42.7.14.jar)
    python scripts/download_data.py --only-jar

    # Tai 2019-Oct.csv qua Kaggle CLI (can cai `pip install kaggle` + kaggle.json)
    python scripts/download_data.py

    # Tai truc tiep tu URL (.csv / .zip / .gz) va tu dong chay prepare.py
    python scripts/download_data.py --url https://example.com/2019-Oct.csv.zip --prepare --max-rows 5000000
"""

from __future__ import annotations

import argparse
import gzip
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.request
import zipfile
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT_DIR / "data"
SPARK_JARS_DIR = ROOT_DIR / "spark" / "jars"

DEFAULT_RAW_CSV = DATA_DIR / "2019-Oct.csv"
DEFAULT_JAR_NAME = "postgresql-42.7.14.jar"
DEFAULT_JDBC_URL = (
    "https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.14/"
    "postgresql-42.7.14.jar"
)
KAGGLE_DATASET = "mkechinov/ecommerce-behavior-data-from-multi-category-store"
KAGGLE_FILE = "2019-Oct.csv"


def _fmt_size(num_bytes: int) -> str:
    value = float(num_bytes)
    for unit in ("B", "KiB", "MiB", "GiB"):
        if value < 1024.0 or unit == "GiB":
            return f"{value:.2f} {unit}" if unit != "B" else f"{int(value)} B"
        value /= 1024.0
    return f"{num_bytes} B"


def _download_file(url: str, dest: Path, chunk_size: int = 4 * 1024 * 1024) -> None:
    """Tai file qua HTTP/HTTPS vao file .part roi doi ten nguyen tu."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    part_path = dest.with_suffix(dest.suffix + ".part")
    req = urllib.request.Request(url, headers={"User-Agent": "BigLearning-Downloader/1.0"})

    print(f"[download] Dang tai: {url}")
    t0 = time.monotonic()
    try:
        with urllib.request.urlopen(req, timeout=60) as resp, part_path.open("wb") as out_f:
            total = int(resp.headers.get("Content-Length") or 0)
            downloaded = 0
            last_log = 0.0
            while True:
                chunk = resp.read(chunk_size)
                if not chunk:
                    break
                out_f.write(chunk)
                downloaded += len(chunk)
                now = time.monotonic()
                if now - last_log >= 2.0:
                    if total > 0:
                        pct = downloaded / total * 100.0
                        print(
                            f"  ... {_fmt_size(downloaded)} / {_fmt_size(total)} ({pct:.1f}%)",
                            flush=True,
                        )
                    else:
                        print(f"  ... {_fmt_size(downloaded)}", flush=True)
                    last_log = now
    except urllib.error.URLError as exc:
        part_path.unlink(missing_ok=True)
        raise RuntimeError(f"Tai that bai tu {url}: {exc}") from exc

    part_path.replace(dest)
    elapsed = time.monotonic() - t0
    print(f"[download] Xong {dest.name} ({_fmt_size(dest.stat().st_size)}) trong {elapsed:.1f}s.")


def ensure_jdbc_jar(jdbc_url: str, force: bool = False) -> Path:
    """Dam bao spark/jars/postgresql-42.7.14.jar san sang cho Spark."""
    SPARK_JARS_DIR.mkdir(parents=True, exist_ok=True)
    target = SPARK_JARS_DIR / DEFAULT_JAR_NAME
    fallback_data_jar = DATA_DIR / DEFAULT_JAR_NAME

    if target.exists() and target.stat().st_size > 0 and not force:
        print(f"[jar] Da co san: {target.relative_to(ROOT_DIR)} ({_fmt_size(target.stat().st_size)})")
        return target

    if fallback_data_jar.exists() and fallback_data_jar.stat().st_size > 0 and not force:
        shutil.copy2(fallback_data_jar, target)
        print(
            f"[jar] Da copy tu {fallback_data_jar.relative_to(ROOT_DIR)} -> "
            f"{target.relative_to(ROOT_DIR)}"
        )
        return target

    _download_file(jdbc_url, target, chunk_size=256 * 1024)
    return target


def _extract_archive(archive_path: Path, dest_csv: Path) -> None:
    """Giai nen .zip hoac .gz thanh file CSV dich."""
    lower = archive_path.name.lower()
    if lower.endswith(".zip"):
        print(f"[extract] Dang giai nen {archive_path.name} ...")
        with zipfile.ZipFile(archive_path, "r") as zf:
            csv_members = [m for m in zf.namelist() if m.lower().endswith(".csv")]
            if not csv_members:
                raise RuntimeError(f"Khong tim thay file .csv nao trong {archive_path.name}")
            member = next((m for m in csv_members if Path(m).name == dest_csv.name), csv_members[0])
            tmp_csv = dest_csv.with_suffix(".csv.part")
            with zf.open(member, "r") as src, tmp_csv.open("wb") as dst:
                shutil.copyfileobj(src, dst, length=8 * 1024 * 1024)
            tmp_csv.replace(dest_csv)
        archive_path.unlink(missing_ok=True)
        return

    if lower.endswith(".gz"):
        print(f"[extract] Dang giai nen {archive_path.name} ...")
        tmp_csv = dest_csv.with_suffix(".csv.part")
        with gzip.open(archive_path, "rb") as src, tmp_csv.open("wb") as dst:
            shutil.copyfileobj(src, dst, length=8 * 1024 * 1024)
        tmp_csv.replace(dest_csv)
        archive_path.unlink(missing_ok=True)
        return


def _download_via_kaggle(dest_csv: Path) -> None:
    kaggle_bin = shutil.which("kaggle")
    if not kaggle_bin:
        raise RuntimeError(
            "Khong tim thay `kaggle` CLI tren may.\n"
            "Huong dan tai du lieu nguon:\n"
            "  Cach 1 (Kaggle CLI):\n"
            "    1. pip install kaggle\n"
            "    2. Dat file API token ~/.kaggle/kaggle.json (lay tu Kaggle Account Settings)\n"
            "    3. Chay lai: python scripts/download_data.py\n"
            "  Cach 2 (URL truc tiep / Google Drive mirror):\n"
            "    python scripts/download_data.py --url <LINK_TAI_TRUC_TIEP>\n"
            f"  Cach 3 (Thu cong): Tai `{KAGGLE_FILE}` tu dataset `{KAGGLE_DATASET}` "
            f"dat vao `{dest_csv.relative_to(ROOT_DIR)}`."
        )

    dest_csv.parent.mkdir(parents=True, exist_ok=True)
    cmd = [
        kaggle_bin,
        "datasets",
        "download",
        "-d",
        KAGGLE_DATASET,
        "-f",
        KAGGLE_FILE,
        "-p",
        str(dest_csv.parent),
        "--force",
    ]
    print(f"[kaggle] Dang chay: {' '.join(cmd)}")
    proc = subprocess.run(cmd, cwd=ROOT_DIR)
    if proc.returncode != 0:
        raise RuntimeError(
            f"Kaggle CLI tra ve ma loi {proc.returncode}. "
            "Hay kiem tra ~/.kaggle/kaggle.json va quyen truy cap dataset."
        )

    zip_candidate = dest_csv.parent / f"{KAGGLE_FILE}.zip"
    if zip_candidate.exists():
        _extract_archive(zip_candidate, dest_csv)


def ensure_raw_dataset(dest_csv: Path, url: str | None, force: bool = False) -> Path:
    """Dam bao data/2019-Oct.csv ton tai va khong rong."""
    if dest_csv.exists() and dest_csv.stat().st_size > 0 and not force:
        print(f"[data] Da co san: {dest_csv.relative_to(ROOT_DIR)} ({_fmt_size(dest_csv.stat().st_size)})")
        return dest_csv

    if url:
        lower = url.split("?", 1)[0].lower()
        if lower.endswith(".zip"):
            archive = dest_csv.with_suffix(".csv.zip")
            _download_file(url, archive)
            _extract_archive(archive, dest_csv)
        elif lower.endswith(".gz"):
            archive = dest_csv.with_suffix(".csv.gz")
            _download_file(url, archive)
            _extract_archive(archive, dest_csv)
        else:
            _download_file(url, dest_csv)
    else:
        _download_via_kaggle(dest_csv)

    if not dest_csv.exists() or dest_csv.stat().st_size == 0:
        raise RuntimeError(f"Khong tim thay file hop le sau khi tai: {dest_csv}")

    print(f"[data] San sang: {dest_csv.relative_to(ROOT_DIR)} ({_fmt_size(dest_csv.stat().st_size)})")
    return dest_csv


def run_prepare(input_csv: Path, max_rows: int | None) -> None:
    prepare_script = ROOT_DIR / "scripts" / "prepare.py"
    cmd = [sys.executable, str(prepare_script), "--input", str(input_csv)]
    if max_rows is not None:
        cmd.extend(["--max-rows", str(max_rows)])
    print(f"[prepare] Dang chay: {' '.join(cmd)}")
    proc = subprocess.run(cmd, cwd=ROOT_DIR)
    if proc.returncode != 0:
        raise RuntimeError(f"prepare.py that bai voi ma loi {proc.returncode}")


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Tai JDBC driver PostgreSQL va dataset 2019-Oct.csv cho BigLearning"
    )
    parser.add_argument(
        "--only-jar",
        action="store_true",
        help="Chi kiem tra / tai PostgreSQL JDBC driver vao spark/jars/",
    )
    parser.add_argument(
        "--url",
        default=None,
        help="URL tai truc tiep 2019-Oct.csv (.csv, .zip hoac .gz) thay cho Kaggle CLI",
    )
    parser.add_argument(
        "--jdbc-url",
        default=DEFAULT_JDBC_URL,
        help="URL Maven Central de tai postgresql-42.7.14.jar",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=DEFAULT_RAW_CSV,
        help="Duong dan luu file CSV goc (mac dinh: data/2019-Oct.csv)",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Tai de lai du file da ton tai",
    )
    parser.add_argument(
        "--prepare",
        action="store_true",
        help="Tu dong chay scripts/prepare.py ngay sau khi tai xong",
    )
    parser.add_argument(
        "--max-rows",
        type=int,
        default=None,
        help="Gioi han so dong sach khi chay kem --prepare (vd: 5000000)",
    )
    args = parser.parse_args()

    ensure_jdbc_jar(args.jdbc_url, force=args.force)
    if args.only_jar:
        return 0

    raw_csv = ensure_raw_dataset(args.output, args.url, force=args.force)
    if args.prepare:
        run_prepare(raw_csv, args.max_rows)
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except RuntimeError as err:
        print(f"[download_data] LOI: {err}", file=sys.stderr)
        sys.exit(1)
