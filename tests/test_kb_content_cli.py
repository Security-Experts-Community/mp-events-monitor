"""Проверки экспорта, сборки кеша и передачи конфигов в старый CLI."""

import io
import json
import logging
import sys
import zipfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from lib.kb_checker import KB_Checker
from lib.policies_checker import EventPolicies
from nomos import kb_content as kb
from nomos.kb_archive import read_catalog
from nomos.kb_presence import INSTALLED, rule_presence

ROOT = Path(__file__).resolve().parents[1]


def sample(name="Example", unsafe=False):
    data = io.BytesIO()
    with zipfile.ZipFile(data, "w") as z:

        def add(uid, filename, text, **links):
            info = {"ObjectId": uid, "ContentRelations": {"Uses": {"SIEMKB": {"Auto": links}}}}
            z.writestr(f"kb/{uid}/metainfo.yaml", json.dumps(info))
            z.writestr(f"kb/{uid}/{filename}", text)

        add("PT-NF-1", "formula.xp", 'event_src.subsys = "Security"\nmsgid = "4624"')
        add(
            "PT-CR-1",
            "rule.co",
            "rule Child: e",
            NormalizationRules={"PT-NF-1": "n"},
            TabularLists={"LOC-TL-1": "Hosts"},
        )
        add("LOC-CR-2", "rule.co", f"rule {name}: e", CorrelationRules={"PT-CR-1": "Child"})
        add(
            "LOC-CR-3",
            "rule.co",
            'event E:\n  filter {event_src.subsys == "security" and msgid == "4625"}\n'
            "rule Local: E",
        )
        add("LOC-CR-4", "rule.co", "rule Unmatched: e")
        add("LOC-TL-1", "table.tl", "name: Hosts\nfillType: Registry\n")
        z.writestr(
            "kb/packages/PT-PKG-1/package.spec",
            json.dumps(
                {
                    "Id": "PT-PKG-1",
                    "Name": [{"Locale": "ru-RU", "Text": "Демо"}],
                    "Content": [{"Id": "PT-CR-1", "Kind": "Correlation"}],
                }
            ),
        )
        if unsafe:
            z.writestr("../outside", "bad")
    return data.getvalue()


@pytest.fixture
def env(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    Path("configs").mkdir()
    Path("configs/policy_queries.json").write_text(
        json.dumps(
            {"group": {"queries": [{"event_src.subsys": "security", "msgid": ["4624", "4625"]}]}}
        ),
        encoding="utf-8",
    )
    Path("input.kb").write_bytes(sample())
    return SimpleNamespace(
        kb_file=Path("input.kb"),
        kb_mode="offline",
        kb_verify_tls=True,
        mpx_host="example.test",
        kb_only=False,
        kb_check_mode=True,
        model_fields_set=set(),
    )


def test_complete_offline(env):
    path = kb.prepare(env)
    policies = EventPolicies(path, logging.getLogger("test"))
    policies.check_policies()
    policies.filter_policies()
    one, two = policies.policies_by_file["group"].values()
    assert one == {"Демо": ["Child"], "Собственный контент": ["Example"]}
    assert two == {"Собственный контент": ["Local"]}
    assert len(policies.rebuilt_policies) == 2

    def load(name):
        return json.loads((path.parent / name).read_text(encoding="utf-8"))

    assert load("catalog.json")["unmatched"] == ["LOC-CR-4"]
    assert load("table_filters.json") == {"own_content": ["Hosts"]}
    assert load("table_mapping.json")["Example"] == [{"Hosts": "No_manual_changes"}]
    assert load("subrules.json")["Child"]["own_content"] == ["Example"]
    checker = KB_Checker.__new__(KB_Checker)
    checker.package_by_id = load("catalog.json")["packages"]
    grouped = checker.put_rules_to_packs(
        [
            {
                "ObjectId": "LOC-CR-2",
                "SystemName": "Example",
                "FolderPath": None,
                "DeploymentStatuses": {"one": "Installed"},
            }
        ]
    )
    assert rule_presence(grouped, "Собственный контент", "Example") == INSTALLED
    assert kb.prepare(env) == path
    env.kb_file.write_bytes(sample("Updated"))
    assert kb.prepare(env) != path


def test_auto_refresh_and_recovery(env):
    env.kb_mode = "auto"
    auth = MagicMock()
    session = auth.session
    db = session.get.return_value.__enter__.return_value
    db.status_code = 200
    db.json.return_value = [{"Name": "demo", "IsDeployable": True}]
    response = session.post.return_value.__enter__.return_value
    response.status_code = 201
    response.iter_content.return_value = [sample()]
    first = kb.prepare(env, auth)
    assert session.post.call_args.kwargs["headers"]["Content-Database"] == "demo"
    assert session.post.call_args.kwargs["json"]["format"] == "kb"
    assert kb.prepare(env, auth) == first
    assert session.post.call_count == 1
    env.kb_mode = "refresh"
    response.status_code = 403
    with pytest.raises(RuntimeError, match="403"):
        kb.prepare(env, auth)
    env.kb_mode = "auto"
    assert kb.prepare(env, auth) == first
    response.status_code = 200
    env.kb_mode = "refresh"
    assert kb.prepare(env, auth) == first
    response.iter_content.return_value = [sample("Refreshed")]
    second = kb.prepare(env, auth)
    assert first != second
    env.kb_mode = "auto"
    (second.parent / "table_filters.json").write_text("bad", encoding="utf-8")
    fixed = kb.prepare(env, auth)
    assert fixed != second
    env.mpx_host = "another.test"
    assert kb.prepare(env, auth).parent.parent != fixed.parent.parent
    assert not list(Path("kb_content").rglob("*.kb"))


def test_invalid_archives(env):
    with pytest.raises(ValueError, match="путь"):
        read_catalog(io.BytesIO(sample(unsafe=True)))
    assert not Path("outside").exists()
    with zipfile.ZipFile(env.kb_file, "w") as z:
        z.writestr("note", "hello")
    with pytest.raises(ValueError, match="нет объектов"):
        kb.prepare(env)
    assert not list(Path("kb_content").rglob("current"))


def test_static_override(env):
    env.kb_mode = "auto"
    assert kb.use_export(env)
    env.kb_check_mode = False
    assert not kb.use_export(env)
    env.kb_check_mode = True
    env.model_fields_set = {"event_policies_file"}
    assert not kb.use_export(env)


def test_cli_without_credentials(tmp_path):
    cfg = tmp_path / "configs"
    cfg.mkdir()
    for name in (
        "policy_queries.json",
        "event_policies.json",
        "asset_ids.txt",
        "dynamic_groups.txt",
        "assets_filters.json",
        "bad_asset_file.json",
    ):
        (cfg / name).touch()
    (cfg / "policy_queries.json").write_text(
        json.dumps(
            {"test": {"queries": [{"event_src.subsys": "security", "msgid": ["4624", "4625"]}]}}
        ),
        encoding="utf-8",
    )
    archive = tmp_path / "export 1.kb"
    archive.write_bytes(sample())
    out = tmp_path / "out"
    out.mkdir()
    (out / "keep").touch()
    from procs import run

    result = run(
        [
            sys.executable,
            str(ROOT / "Nomos.py"),
            "kb_mode=offline",
            f"kb_file={archive}",
            "kb_only=true",
        ],
        cwd=tmp_path,
        timeout=60,
    )
    assert result.returncode == 0, result.stderr
    assert (out / "keep").exists()
    catalog = next(tmp_path.glob("kb_content/*/*/catalog.json"))
    assert json.loads(catalog.read_text(encoding="utf-8"))["linked"] == 3


def test_links_without_metadata_through_macro(env):
    with zipfile.ZipFile(env.kb_file, "w") as archive:

        def add(uid, path, text):
            archive.writestr(f"{uid}/metainfo.yaml", f"ObjectId: {uid}\n")
            archive.writestr(f"{uid}/{path}", text)

        add(
            "LOC-NF-7",
            "formula.xp",
            """EVENTLOG = 'EventID="4624"'
msgid = $EventID
event_src.subsys = "Security"
id = "test_event"
""",
        )
        add("LOC-RF-8", "filter.flt", 'filter Source() { id == "test_event" }')
        add("LOC-CR-9", "rule.co", "event E:\n filter {filter::Source()}\nrule Local: E")
        add(
            "LOC-CR-10",
            "rule.co",
            'event E:\n filter {correlation_name == "Local"}\nrule Consumer: E',
        )
    result = json.loads(kb.prepare(env).read_text(encoding="utf-8"))
    first, second = result["group"].values()
    assert first["Собственный контент"] == ["Consumer", "Local"]
    assert second == {}


def test_paging():
    checker = KB_Checker.__new__(KB_Checker)
    checker.settings = SimpleNamespace(mpx_host="example.test")
    checker.auth = MagicMock()
    seen = []

    def post(**kwargs):
        offset = kwargs["json"]["skip"]
        seen.append(offset)
        return MagicMock(
            status_code=201,
            json=lambda: {
                "TotalCount": 2,
                "Rows": [{"ObjectId": f"LOC-CR-{offset}"}],
            },
        )

    checker.auth.session.post.side_effect = post
    assert len(checker.get_content_by_type("Correlation", 1)["Rows"]) == 2
    assert seen == [0, 1]


def test_queries_invalidate_cache(env):
    old = kb.prepare(env)
    Path("configs/policy_queries.json").write_text(
        json.dumps({"local": {"queries": [{"event_src.subsys": "security"}]}}), encoding="utf-8"
    )
    new = kb.prepare(env)
    assert new != old
    assert list(json.loads(new.read_text(encoding="utf-8"))) == ["local"]


def test_default_launch_rebuilds_and_starts_audit(env, monkeypatch):
    from lib.settings_checker import Settings

    for name in (
        "event_policies.json",
        "asset_ids.txt",
        "assets_filters.json",
        "dynamic_groups.txt",
        "bad_asset_file.json",
    ):
        (Path("configs") / name).touch()
    Path("configs/.config.env").write_text(
        "HOST=example.test\nPERSONAL_TOKEN=local_fixture\n", encoding="utf-8"
    )
    exports = []

    def export(settings, auth, target):
        exports.append(settings.mpx_host)
        target.write_bytes(sample(f"Revision{len(exports)}"))

    monkeypatch.setattr(kb, "export", export)
    for i in (1, 2):
        settings = Settings(_cli_parse_args=[])
        assert settings.kb_mode == "refresh"
        assert not settings.kb_only and settings.kb_check_mode
        assert kb.use_export(settings)
        policy = kb.prepare(settings)
        assert f"Revision{i}" in policy.read_text(encoding="utf-8")
    cached = Settings(_cli_parse_args=["--kb_mode=auto"])
    assert kb.prepare(cached) == policy
    assert exports == ["example.test", "example.test"]


def test_catalog_name_matches_live_rule_by_id_after_rename(env):
    from nomos.kb_presence import NOT_INSTALLED, absent_expertise

    policies = kb.prepare(env)
    catalog = json.loads((policies.parent / "catalog.json").read_bytes())
    checker = KB_Checker.__new__(KB_Checker)
    checker.package_by_id = catalog["packages"]
    checker.rule_names_by_id = catalog["rule_names"]
    records = [
        {"ObjectId": "LOC-CR-3", "SystemName": "Example", "DeploymentStatuses": {}},
        {"ObjectId": "LOC-CR-2", "SystemName": "Renamed", "DeploymentStatuses": {"a": "Installed"}},
        {"ObjectId": "PT-CR-1", "SystemName": "CHILD", "DeploymentStatuses": {"a": "Installed"}},
    ]
    grouped = checker.put_rules_to_packs(records)
    own = "Собственный контент"
    assert rule_presence(grouped, own, "Example") == INSTALLED
    assert rule_presence(grouped, own, "Local") == NOT_INSTALLED
    assert grouped[own][1]["SystemName"] == "Renamed"
    assert "CatalogName" not in records[1]
    assert absent_expertise(grouped, json.loads(policies.read_bytes())) == {
        "packages": [],
        "rules": {},
    }


@pytest.mark.parametrize("field", ["@Host", "asset_id"])
def test_missing_asset_reference_keeps_unmatched_rows(tmp_path, field):
    from lib.asset import AssetWorker

    worker = AssetWorker.__new__(AssetWorker)
    worker.settings = SimpleNamespace(
        mpx_host="example.test", reconnect_times=1, logging_level="INFO"
    )
    worker.logger = logging.getLogger("test")
    worker.auth = MagicMock()
    row = {field: "known" if field == "asset_id" else {"id": "known"}}
    unmatched = [{field: None}, {}]
    if field != "asset_id":
        unmatched.append({field: {"id": None}})
    worker.auth.session.get.return_value = MagicMock(
        status_code=200, json=lambda: {"records": [row, *unmatched]}
    )
    assets, missing = worker.take_assets("mock", tmp_path, field, {}, [field])
    assert list(assets) == ["known"]
    assert missing == unmatched
    assert json.loads((tmp_path / "!take_no_asset_ids.json").read_bytes()) == unmatched


def test_exclusion_only_filter_is_valid(caplog):
    policies = EventPolicies.__new__(EventPolicies)
    policies.logger = logging.getLogger("test")
    assert policies.check_policies_type(None, "^excluded$") == ([], ["^excluded$"])
    assert not caplog.records


@pytest.mark.parametrize(
    "reason, expected",
    [
        ("core.assetsPdql.unexpectedSelectionPath.error", 2),
        ("core.assetsPdql.invalidAliasAttribute.error", 2),
        ("core.assetsPdql.unknownAlias.error", 2),
        ("core.assetsPdql.other.error", 1),
    ],
)
def test_asset_model_fallback_is_specific_and_bounded(tmp_path, reason, expected):
    from lib.asset import AssetWorker

    settings = SimpleNamespace(
        mpx_host="example.test",
        reconnect_times=1,
        logging_level="INFO",
        dl_mode=False,
        event_policies=".*",
    )
    auth = MagicMock()
    worker = AssetWorker(
        settings,
        auth,
        logging.getLogger("test"),
        None,
        "group",
        {"PDQL": "current", "PDQL_fallback": ["leg", "acy"], "group": "-1"},
    )
    sent = []

    def reject(**kwargs):
        sent.append(kwargs["json"]["pdql"])
        return MagicMock(status_code=400, json=lambda: {"errors": [{"error": {"type": reason}}]})

    auth.session.post.side_effect = reject
    assert not worker.create_pdql_token(tmp_path)[0]
    assert sent == ["current", "legacy"][:expected]


@pytest.mark.parametrize(
    "name",
    [
        "_2_AD_Domain_Servers_by_domain",
        "_2_AD_SCCM_by_domain",
        "_2_AD_WorkStation",
        "_3_AD_CS_by_domain",
        "_3_AD_Exchange_by_domain",
        "_3_AD_RDS_RDG_by_domain",
    ],
)
def test_unknown_allcomputers_alias_reads_assets_via_sid(tmp_path, name):
    from lib.asset import AssetWorker

    config = json.loads((ROOT / "configs/assets_filters.json").read_bytes())[name]
    primary = "".join(config["PDQL"])
    fallback = "".join(config["PDQL_fallback"])
    start = primary.index("@AllComputers")
    error = {
        "type": "core.assetsPdql.unknownAlias.error",
        "alias": "allcomputers",
        "start": start,
        "end": start + len("@AllComputers") - 1,
    }
    settings = SimpleNamespace(
        mpx_host="example.test", reconnect_times=1, logging_level="INFO", dl_mode=False
    )
    auth = MagicMock()
    worker = AssetWorker(
        settings,
        auth,
        logging.getLogger("test"),
        None,
        name,
        {**config, "PDQL": primary, "group": "-1"},
    )
    sent = []

    def respond(**kwargs):
        sent.append(kwargs["json"]["pdql"])
        if len(sent) == 1:
            return MagicMock(status_code=400, json=lambda: {"errors": [{"error": error}]})
        return MagicMock(
            status_code=200,
            json=lambda: {"token": "retry", "fields": [{"name": "H.@Host", "type": "assetInfo"}]},
        )

    auth.session.post.side_effect = respond
    auth.session.get.return_value = MagicMock(
        status_code=200, json=lambda: {"records": [{"H.@Host": {"id": "known"}}]}
    )
    assets, fields, missing = worker.work(tmp_path)
    assert sent == [primary, fallback]
    assert "groups.allmembers.objectsid" in fallback.lower()
    assert "@allcomputers" not in fallback.lower()
    assert auth.session.get.call_args.kwargs["params"]["pdqlToken"] == "retry"
    assert list(assets) == ["known"]
    assert fields == ["H.@Host"]
    assert not missing
