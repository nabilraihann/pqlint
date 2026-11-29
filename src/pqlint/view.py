"""`pqlint view`: one self-contained HTML page for a single Parquet file.

Footer metadata only, like the linter. The page embeds its data as JSON and has no
external requests, so it opens offline and can be shared as a single file.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import math
import sys
import webbrowser
from dataclasses import asdict
from decimal import Decimal
from pathlib import Path

from .reader import FileInfo, expand_paths, read_local
from .report import lint_info
from .rules import Config

TEMPLATE = Path(__file__).with_name("view_template.html")
PLACEHOLDER = "__PQLINT_DATA__"
LABEL_MAX = 48


def _label(v: object) -> str:
    s = v.decode("utf-8", "replace") if isinstance(v, bytes) else str(v)
    return s if len(s) <= LABEL_MAX else s[: LABEL_MAX - 1] + "…"


def _number(v: object) -> float | None:
    """A position on a linear axis, or None when the value has no numeric order."""
    if isinstance(v, bool):
        return float(v)
    if isinstance(v, (int, float, Decimal)):
        f = float(v)
        return f if math.isfinite(f) else None
    if isinstance(v, dt.datetime):
        return v.timestamp() if v.tzinfo else v.replace(tzinfo=dt.timezone.utc).timestamp()
    if isinstance(v, dt.date):
        return float(v.toordinal())
    if isinstance(v, dt.time):
        return float(v.hour * 3600 + v.minute * 60 + v.second)
    return None


def _positions(bounds: list[tuple[object, object]]) -> list[tuple[float, float]] | None:
    """Normalise each row group's (min, max) to 0..1 for drawing.

    Numbers and dates keep their magnitude; strings and bytes are placed by rank,
    since distances between them mean nothing.
    """
    flat = [v for pair in bounds for v in pair]
    nums = [_number(v) for v in flat]
    if all(n is not None for n in nums):
        lo, hi = min(nums), max(nums)  # type: ignore[type-var]
        span = (hi - lo) or 1.0
        return [
            ((nums[2 * i] - lo) / span, (nums[2 * i + 1] - lo) / span)  # type: ignore[operator]
            for i in range(len(bounds))
        ]
    try:
        ordered = sorted(set(flat))  # type: ignore[type-var]
    except TypeError:
        return None
    rank = {v: i for i, v in enumerate(ordered)}
    denom = (len(ordered) - 1) or 1
    return [(rank[a] / denom, rank[b] / denom) for a, b in bounds]


def _ranges(info: FileInfo) -> dict[str, list[dict]]:
    """Per-column min/max of every row group; only columns with stats in all of them."""
    md = info.metadata
    out: dict[str, list[dict]] = {}
    for c in range(md.num_columns):
        name = md.schema.column(c).path
        bounds, rows = [], []
        for g in range(md.num_row_groups):
            col = md.row_group(g).column(c)
            st = col.statistics if col.is_stats_set else None
            if st is None or not st.has_min_max:
                bounds = []
                break
            bounds.append((st.min, st.max))
            rows.append(md.row_group(g).num_rows)
        if not bounds:
            continue
        pos = _positions(bounds)
        if pos is None:
            continue
        out[name] = [
            {"lo": lo, "hi": hi, "min": _label(a), "max": _label(b), "rows": n}
            for (lo, hi), (a, b), n in zip(pos, bounds, rows)
        ]
    return out


def build_view(info: FileInfo, cfg: Config = Config()) -> dict:
    """Everything the page shows, as plain JSON-able data."""
    report = lint_info(info, cfg)
    md = info.metadata
    columns = []
    for c in range(md.num_columns):
        sc = md.schema.column(c)
        chunks = [md.row_group(g).column(c) for g in range(md.num_row_groups)]
        nulls = [ch.statistics.null_count if ch.is_stats_set and ch.statistics.has_null_count else None for ch in chunks]
        columns.append(
            {
                "name": sc.path,
                "physical": sc.physical_type,
                "logical": str(sc.logical_type) if str(sc.logical_type) != "None" else "",
                "compression": sorted({ch.compression for ch in chunks}),
                "encodings": sorted({e for ch in chunks for e in ch.encodings}),
                "compressed": sum(ch.total_compressed_size for ch in chunks),
                "uncompressed": sum(ch.total_uncompressed_size for ch in chunks),
                "nulls": None if any(n is None for n in nulls) else sum(nulls),
                "dictionary": any(ch.has_dictionary_page for ch in chunks),
                "stats": all(ch.is_stats_set for ch in chunks),
            }
        )
    groups = []
    for g in range(md.num_row_groups):
        rg = md.row_group(g)
        groups.append(
            {
                "index": g,
                "rows": rg.num_rows,
                "uncompressed": rg.total_byte_size,
                "compressed": sum(rg.column(c).total_compressed_size for c in range(rg.num_columns)),
            }
        )
    return {
        "file": {
            "path": info.path,
            "name": Path(info.path).name,
            "size": info.size,
            "rows": md.num_rows,
            "row_groups": md.num_row_groups,
            "created_by": md.created_by,
        },
        "score": report.score,
        "error": report.error,
        "findings": [asdict(f) for f in report.findings],
        "columns": columns,
        "row_groups": groups,
        "ranges": _ranges(info),
        "thresholds": {
            "row_group_min_bytes": cfg.row_group_min_bytes,
            "row_group_max_bytes": cfg.row_group_max_bytes,
        },
    }


def render_html(data: dict) -> str:
    # `<` is escaped so no value from the file (column names, min/max strings) can
    # close the script tag; the page builds all text with textContent.
    payload = json.dumps(data, default=str).replace("<", "\\u003c")
    return TEMPLATE.read_text(encoding="utf-8").replace(PLACEHOLDER, payload)


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(
        prog="pqlint view",
        description="Write a self-contained HTML page showing one Parquet file's footer: "
        "score and findings, row group sizes, per-column sizes and min/max ranges.",
    )
    parser.add_argument("path", help="a Parquet file")
    parser.add_argument(
        "-o",
        "--output",
        metavar="FILE",
        help="HTML file to write (default: <name>.pqlint.html in the current directory)",
    )
    parser.add_argument("--open", action="store_true", help="open the page in a browser")
    args = parser.parse_args(argv)

    path = Path(args.path)
    if path.is_dir() or len(list(expand_paths([path]))) != 1:
        print("pqlint view: give a single Parquet file (folders are not supported yet)", file=sys.stderr)
        return 2
    out = Path(args.output) if args.output else Path(f"{path.stem}.pqlint.html")
    if out.resolve() == path.resolve():
        print("pqlint view: refusing to overwrite the input file", file=sys.stderr)
        return 2
    try:
        info = read_local(path)
        html = render_html(build_view(info))
    except Exception as exc:
        print(f"pqlint view: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 2
    out.write_text(html, encoding="utf-8")
    print(f"Wrote {out}")
    if args.open:
        webbrowser.open(out.resolve().as_uri())
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
