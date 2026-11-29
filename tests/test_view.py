import json
import re

import pyarrow as pa
import pytest

from pqlint.cli import main
from pqlint.reader import read_local
from pqlint.view import build_view, render_html


def _data(html: str) -> dict:
    m = re.search(r'<script id="data" type="application/json">(.*?)</script>', html, re.S)
    return json.loads(m.group(1))


@pytest.fixture
def multi(write):
    t = pa.table({"id": list(range(1000)), "name": [f"n{i:04d}" for i in range(1000)]})
    return write(t, row_group_size=250)


def test_build_view_shape(multi):
    d = build_view(read_local(multi))
    assert d["file"]["rows"] == 1000 and d["file"]["row_groups"] == 4
    assert [c["name"] for c in d["columns"]] == ["id", "name"]
    assert len(d["row_groups"]) == 4 and d["row_groups"][0]["rows"] == 250
    assert d["score"] is not None and d["findings"]


def test_ranges_are_normalised_and_ordered(multi):
    d = build_view(read_local(multi))
    for name in ("id", "name"):
        r = d["ranges"][name]
        assert len(r) == 4
        assert r[0]["lo"] == 0 and r[-1]["hi"] == 1
        assert all(0 <= g["lo"] <= g["hi"] <= 1 for g in r)
    assert d["ranges"]["id"][1]["min"] == "250"


def test_column_without_stats_has_no_range(write, table):
    path = write(table, row_group_size=250, write_statistics=False)
    d = build_view(read_local(path))
    assert d["ranges"] == {}
    assert all(not c["stats"] for c in d["columns"])


def test_html_escapes_hostile_values(write):
    t = pa.table({"</script><b>x": ["</script><img src=x>", "b"] * 50})
    html = render_html(build_view(read_local(write(t, row_group_size=25))))
    assert html.count("</script>") == 2  # data tag and code tag only
    assert _data(html)["columns"][0]["name"] == "</script><b>x"


def test_cli_writes_page(multi, tmp_path, capsys):
    out = tmp_path / "o.html"
    assert main(["view", str(multi), "-o", str(out)]) == 0
    assert "Wrote" in capsys.readouterr().out
    assert _data(out.read_text())["file"]["name"] == multi.name


def test_cli_rejects_directory_and_overwrite(multi, tmp_path, capsys):
    assert main(["view", str(tmp_path)]) == 2
    assert main(["view", str(multi), "-o", str(multi)]) == 2
    assert main(["view", str(tmp_path / "missing.parquet"), "-o", str(tmp_path / "x.html")]) == 2
    assert not (tmp_path / "x.html").exists()
