#!/usr/bin/env python3
"""Tien xu ly va tach luong du lieu nguon `2019-Oct.csv` thanh 2 luong dau vao.

- Luong 1 (purchase): `data/orders.csv` (CO header) -> PostgreSQL `orders_raw`
- Luong 2 (view, cart...): `data/logs/clickstream_*.log` (KHONG header) -> NiFi -> HDFS

Vi du:
    python scripts/prepare.py
    python scripts/prepare.py --max-rows 5000000
    python scripts/prepare.py --input data/2019-Oct.csv --lines-per-file 1000000
"""

from __future__ import annotations

import argparse
import csv
import sys
import time
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
DEFAULT_INPUT = ROOT_DIR / "data" / "2019-Oct.csv"
DEFAULT_ORDERS_OUT = ROOT_DIR / "data" / "orders.csv"
DEFAULT_LOGS_DIR = ROOT_DIR / "data" / "logs"


def clean_old_logs(logs_dir: Path) -> int:
    """Xoa cac file clickstream_*.log cu de tranh lan du lieu giua cac lan chay."""
    removed = 0
    for old_file in logs_dir.glob("clickstream_*.log"):
        if old_file.is_file():
            old_file.unlink()
            removed += 1
    return removed


def prepare_dataset(
    input_file: Path,
    orders_out: Path,
    logs_dir: Path,
    max_valid_rows: int | None,
    lines_per_file: int,
    keep_old: bool,
) -> tuple[int, int, int, int, int]:
    """Loc dong loi va tach 2 luong du lieu; tra ve thong ke so dong & so file."""
    if not input_file.exists():
        raise FileNotFoundError(
            f"Khong tim thay file nguon: {input_file}\n"
            "Hay chay `python scripts/download_data.py` (hoac dat 2019-Oct.csv vao data/)."
        )
    if lines_per_file <= 0:
        raise ValueError("--lines-per-file phai lon hon 0.")
    if max_valid_rows is not None and max_valid_rows <= 0:
        raise ValueError("--max-rows phai lon hon 0.")

    orders_out.parent.mkdir(parents=True, exist_ok=True)
    logs_dir.mkdir(parents=True, exist_ok=True)

    if not keep_old:
        removed = clean_old_logs(logs_dir)
        if removed:
            print(f"[prepare] Da xoa {removed} file clickstream_*.log cu trong {logs_dir}.")

    total_read = 0
    skipped_count = 0
    valid_count = 0
    orders_count = 0
    log_lines = 0
    log_part = 0
    log_f = None
    log_writer = None

    try:
        with input_file.open("r", encoding="utf-8", newline="") as f_in, orders_out.open(
            "w", newline="", encoding="utf-8"
        ) as f_ord:
            reader = csv.reader(f_in)
            header = next(reader, None)
            if not header:
                raise ValueError(f"File nguon rong hoac thieu header: {input_file}")
            num_cols = len(header)

            ord_writer = csv.writer(f_ord, lineterminator="\n")
            ord_writer.writerow(header)

            for row in reader:
                total_read += 1
                # Bo qua dong neu thieu cot hoac co bat ky truong nao rong
                if len(row) != num_cols or any(not cell or not cell.strip() for cell in row):
                    skipped_count += 1
                    continue

                if row[1] == "purchase":
                    ord_writer.writerow(row)
                    orders_count += 1
                else:
                    if log_lines % lines_per_file == 0:
                        if log_f:
                            log_f.close()
                        log_part += 1
                        log_path = logs_dir / f"clickstream_{log_part}.log"
                        log_f = log_path.open("w", newline="", encoding="utf-8")
                        log_writer = csv.writer(log_f, lineterminator="\n")
                    assert log_writer is not None
                    log_writer.writerow(row)
                    log_lines += 1

                valid_count += 1
                if total_read % 2_000_000 == 0:
                    print(
                        f"  ... da doc {total_read:,} dong | giu lai: {valid_count:,} "
                        f"(orders={orders_count:,}, clickstream={log_lines:,})",
                        flush=True,
                    )

                if max_valid_rows is not None and valid_count >= max_valid_rows:
                    break
    finally:
        if log_f:
            log_f.close()

    return total_read, skipped_count, orders_count, log_lines, log_part


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Loc du lieu rong & tach 2019-Oct.csv thanh orders.csv + clickstream_*.log"
    )
    parser.add_argument("--input", type=Path, default=DEFAULT_INPUT, help="File CSV goc")
    parser.add_argument(
        "--orders-out",
        type=Path,
        default=DEFAULT_ORDERS_OUT,
        help="File orders.csv dau ra (co header)",
    )
    parser.add_argument(
        "--logs-dir",
        type=Path,
        default=DEFAULT_LOGS_DIR,
        help="Thu muc chua cac file clickstream_*.log (khong header)",
    )
    parser.add_argument(
        "--max-rows",
        type=int,
        default=None,
        help="Gioi han so dong sach (mac dinh: None = xu ly toan bo file)",
    )
    parser.add_argument(
        "--lines-per-file",
        type=int,
        default=1_000_000,
        help="So dong toi da moi file .log (mac dinh: 1,000,000)",
    )
    parser.add_argument(
        "--keep-old",
        action="store_true",
        help="Khong xoa cac file clickstream_*.log cu truoc khi tach",
    )
    args = parser.parse_args()

    t0 = time.monotonic()
    total_read, skipped, orders_cnt, log_cnt, num_files = prepare_dataset(
        input_file=args.input,
        orders_out=args.orders_out,
        logs_dir=args.logs_dir,
        max_valid_rows=args.max_rows,
        lines_per_file=args.lines_per_file,
        keep_old=args.keep_old,
    )
    elapsed = time.monotonic() - t0
    print(
        f"[prepare] Hoan tat trong {elapsed:.2f}s!\n"
        f"  - Tong dong doc (khong tinh header) : {total_read:,}\n"
        f"  - Dong bi loai (thieu/rong)         : {skipped:,}\n"
        f"  - Dong sach giu lai                 : {orders_cnt + log_cnt:,}\n"
        f"  - orders.csv (purchase, co header)  : {orders_cnt:,} dong -> {args.orders_out}\n"
        f"  - clickstream_*.log (khong header)  : {log_cnt:,} dong / {num_files} file -> {args.logs_dir}"
    )
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (FileNotFoundError, ValueError) as err:
        print(f"[prepare] LOI: {err}", file=sys.stderr)
        sys.exit(1)
