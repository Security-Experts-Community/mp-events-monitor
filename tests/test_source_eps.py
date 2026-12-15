from unittest.mock import Mock
from zipfile import ZipFile

import pytest

from nomos import source_collect as sc
from nomos.source_eps import Inventory, amount, node_key, summarize
from nomos.source_report import save_report
from NomosSources import options


def row(
    n, asset="asset", ip=None, host="node", title="os", engine="logcollector", first=1000, last=2000
):
    return {
        "groups": [asset, ip, host, "vendor", title, "security", engine],
        "values": [n, first, last],
    }


def test_identity_and_attribution():
    data = Inventory()
    summarize(
        [
            row(4),
            row(5, ip="10.0.0.2"),
            row(2, title="app"),
            row(3, engine="bad"),
            row(10, asset=None, host=None),
            row(6, engine="correlationengine"),
        ],
        data,
        0,
        60,
    )
    assert len(data.sources) == 2 and len(data.nodes) == 1
    assert data.total == 30
    assert amount(data.nodes) == amount(data.products) == amount(data.sources) == 11
    assert amount(data.unknown) == 10 and amount(data.internal) == 9
    assert node_key("", "127.0.0.1", "localhost") is None
    assert node_key("", "::1", "named") == ("Имя", "named")
    assert node_key("", "192.0.2.1", "local") == ("IP", "192.0.2.1")


def test_reject_silent_truncation():
    read = Mock(side_effect=[([row(9)], False), ([{"values": [10]}], False)])
    with pytest.raises(sc.Retryable):
        sc.verified(read, 1, 2)


def test_dual_limit_and_increase():
    read = Mock(side_effect=[([row(1)], True), ([row(5)], False), ([{"values": [5]}], False)])
    assert next(iter(sc.verified(read, 1, 2).values()))[0] == 5
    for call in read.call_args_list[:2]:
        assert call.args[2].endswith(f"limit({call.args[3]})")
        assert call.args[:2] == (1, 2)


@pytest.mark.parametrize(
    "bad", [{}, {"values": [1, 2, 3]}, {"values": [1], "groups": []}, row(1, last=3000)]
)
def test_bad_row_aborts(bad):
    read = Mock(side_effect=[([bad], False), ([{"values": [1]}], False)])
    with pytest.raises(sc.Retryable):
        sc.verified(read, 1, 2)


def test_boundaries_resume_and_peaks(tmp_path, monkeypatch):
    # Две записи ровно на стыке и две в долях секунды перед ним.
    points = [100, 59999, 59999, 60000, 60000, 60001, 119999, 120000]
    calls = []

    def mock_api(session, host, start, end, verify, timeout, statement, limit):
        calls.append((start, end, statement))
        times = [t for t in points if start * 1000 <= t <= end * 1000]
        if statement == sc.CONTROL:
            return [{"values": [len(times)]}], False
        return [row(len(times), first=min(times), last=max(times))], False

    monkeypatch.setattr(sc, "aggregate", mock_api)

    def run():
        return sc.collect(None, "test", 0, 120, True, 60, 1, tmp_path, pause=0)

    data, guide = run()
    assert data.total == 8 and guide == [(0, 60, 5), (60, 120, 3)]
    item = next(iter(data.sources.values()))
    assert item.peak == 5 / 60 and item.peak_start == 0
    assert item.first == 100 and item.last == 120000
    calls.clear()
    assert run()[0].total == 8 and not calls
    (tmp_path / "60-120.part").write_bytes(b"damaged")
    assert run()[0].total == 8 and len(calls) == 4


def test_synthetic_70k_per_second_over_a_day(tmp_path, monkeypatch):
    # 70 000 сообщений ежесекундно, 6 048 000 000 за сутки. Результаты API уже агрегированы.
    def mock_api(session, host, start, end, verify, timeout, statement, limit):
        count = 70000 * (end - start)
        if statement == sc.CONTROL:
            return [{"values": [count]}], False
        return [row(count, first=start * 1000 + 1, last=end * 1000)], False

    monkeypatch.setattr(sc, "aggregate", mock_api)
    data, audit = sc.collect(None, "test", 0, 86400, True, 60, 5, tmp_path, pause=0)
    assert data.total == 6048000000 and len(audit) == 288
    assert next(iter(data.sources.values())).peak == 70000


def test_preserve_text_and_empty_windows(tmp_path):
    data = Inventory()
    summarize([row(5, title="=2+2")], data, 0, 60)
    for count, report in ((5, data), (0, Inventory())):
        dest = tmp_path / f"{count}.xlsx"
        save_report(dest, report, "demo", 0, 60, [(0, 60, count)])
        with ZipFile(dest) as z:
            assert z.testzip() is None
            xml = z.read("xl/worksheets/sheet2.xml")
            assert b"<f>" not in xml
            if count:
                assert b"=2+2" in xml


def test_cli_depth():
    assert options([], {}).time_delta_hours == 1
    assert options(["time_delta_hours=24"], {"time_delta_hours": "2"}).time_delta_hours == 24
    assert options(["-d", "3"], {}).time_delta_hours == 3
    with pytest.raises(SystemExit):
        options(["time_delta_hours=0"], {})
    with pytest.raises(SystemExit):
        options(["chunk_minutes=7"], {})


def test_split_keeps_original_peak_and_recovers_timeout(tmp_path, monkeypatch):
    def api(session, host, start, end, verify, timeout, statement, limit):
        if end - start > 61:
            raise sc.HeavyWindow("timeout")
        if statement == sc.CONTROL:
            return [{"values": [end - start]}], False
        return [row(end - start, first=start * 1000 + 1, last=end * 1000)], False

    monkeypatch.setattr(sc, "aggregate", api)
    monkeypatch.setattr(sc.time, "sleep", lambda s: None)
    data, guide = sc.collect(None, "test", 0, 120, True, 60, 2, tmp_path)
    assert guide == [(0, 120, 120)]
    assert next(iter(data.sources.values())).peak == 1


def test_internal_report_alignment_and_interval_gap(tmp_path):
    import xml.etree.ElementTree as ET

    data = Inventory()
    summarize([row(10, engine="bad")], data, 0, 60)
    dest = tmp_path / "internal.xlsx"
    with pytest.raises(ValueError):
        save_report(dest, data, "demo", 0, 60, [(0, 20, 5), (21, 60, 5)])
    assert not dest.exists()
    save_report(dest, data, "demo", 0, 60, [(0, 60, 10)])
    with ZipFile(dest) as z:
        xml = ET.fromstring(z.read("xl/worksheets/sheet6.xml"))
        cells = {el.get("r"): el.findtext(".//{*}t") for el in xml.findall(".//{*}c")}
        assert cells["F6"] == "vendor" and cells["I6"] == "bad" and "L6" not in cells
        assert cells["K6"] == "1970-01-01 00:00:02"


def test_lag_and_absolute_end(tmp_path, monkeypatch):
    import NomosSources as cli

    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("MPX_HOST", "siem.example.org")
    monkeypatch.setenv("PERSONAL_TOKEN", "test-token")
    monkeypatch.setattr(cli.time, "time", lambda: 10000)
    collect = Mock(return_value=(Inventory(), []))
    monkeypatch.setattr(cli, "collect", collect)
    monkeypatch.setattr(cli, "save_report", Mock())
    for argv, end in [([], 9400), (["lag_minutes=0"], 10000), (["end=1970-01-01T02:45:00Z"], 9900)]:
        cli.run(argv)
        assert collect.call_args.args[2:4] == (end - 3600, end)
    with pytest.raises(SystemExit):
        options(["lag_minutes=-1"], {})


def test_packaging_omits_diagnostic_data(tmp_path):
    from tools.make_cli_dist import _skip

    for name in (
        "out_sources/one.xlsx",
        "custom/NomosSources_example.log",
        "custom/NomosSources_example.xlsx",
        "custom/one.partial/run.info",
        "custom/one.partial/window.part",
    ):
        assert _skip(tmp_path / name, tmp_path)
    assert not _skip(tmp_path / "NomosSources.py", tmp_path)
