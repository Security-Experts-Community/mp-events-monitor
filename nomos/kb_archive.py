"""Чтение экспортированной БЗ. Данные архива никогда не исполняются и не распаковываются."""

from __future__ import annotations

import json
import logging
import re
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from zipfile import ZipFile

import yaml

log = logging.getLogger(__name__)
MAX_SIZE = 4 * 1024**3
MAX_ENTRY = 64 * 1024**2
LOADER = getattr(yaml, "CSafeLoader", yaml.SafeLoader)


@dataclass
class Item:
    uid: str
    name: str
    code: str
    refs: dict
    table: dict = field(default_factory=dict)
    package: str = "own_content"

    @property
    def kind(self):
        return self.uid.split("-", 2)[1]

    def links(self, section):
        return self.refs.get(section) or {}


@dataclass
class Catalog:
    objects: dict[str, Item] = field(default_factory=dict)
    titles: dict[str, str] = field(default_factory=dict)


def _members(content):
    pending = [content]
    while pending:
        node = pending.pop()
        if isinstance(node, dict):
            if node.get("Kind") and node.get("Id"):
                yield node["Id"]
            pending.extend(node.values())
        elif isinstance(node, list):
            pending.extend(node)


def _packages(catalog, tree, specs):
    names = {
        node["Id"]: node["Name"]
        for node in tree
        if node.get("Kind") == "ExpertisePackage" and node.get("Name")
    }
    for spec in sorted(specs, key=lambda x: x["Id"]):
        labels = {
            row["Locale"][:2].lower(): row["Text"]
            for row in spec.get("Name", [])
            if row.get("Locale") and row.get("Text")
        }
        key = names.get(spec["Id"]) or labels.get("en") or spec["Id"]
        catalog.titles[key] = labels.get("ru") or labels.get("en") or key
        if catalog.titles[key].startswith("="):
            raise ValueError("Недопустимое название пакета")
        for uid in _members(spec.get("Content")):
            item = catalog.objects.get(uid)
            if item and item.package == "own_content":
                item.package = key
    catalog.titles["own_content"] = "Собственный контент"


def _item(meta, files, read):
    uid = str(meta.get("ObjectId") or "")
    if not re.fullmatch(r"[\w]+-(?:NF|CR|TL|RF|ER|AR)-[\w.-]+", uid):
        return None
    relations = meta.get("ContentRelations") or {}
    uses = (relations.get("Uses") or {}).get("SIEMKB") or {}
    refs = dict(uses.get("Auto") or {})
    for key, values in (uses.get("Manual") or {}).items():
        if isinstance(values, dict):
            refs[key] = {**(refs.get(key) or {}), **values}
    code = "\n".join(
        read(path)
        for name, path in sorted(files.items())
        if name.endswith((".xp", ".co", ".en", ".rf", ".fl", ".flt", ".ag"))
    )
    table = yaml.load(read(files["table.tl"]), Loader=LOADER) if "table.tl" in files else {}
    match = re.search(r"(?im)^\s*(?:rule|filter|macro)\s+([\w.]+)\s*[:(]", code)
    name = meta.get("ContentAutoName") or (table or {}).get("name")
    name = str(name or (match[1] if match else uid))
    if name.startswith("="):
        raise ValueError(f"Недопустимое имя для отчёта: {uid}")
    return Item(uid, name, code, refs, table or {})


def read_catalog(path: Path) -> Catalog:
    catalog = Catalog()
    with ZipFile(path) as archive:
        files = defaultdict(dict)
        tree, specs = [], []
        size = 0

        def read(entry):
            return archive.read(entry).decode("utf-8-sig")

        for entry in archive.infolist():
            if entry.is_dir():
                continue
            path_in_zip = PurePosixPath(entry.filename.replace("\\", "/"))
            if path_in_zip.is_absolute() or ".." in path_in_zip.parts:
                raise ValueError("Недопустимый путь в архиве БЗ")
            name = path_in_zip.name.lower()
            if name not in (
                "metainfo.yaml",
                "package.spec",
                "knowledgebase.tree",
                "table.tl",
            ) and not name.endswith((".xp", ".co", ".en", ".rf", ".fl", ".flt", ".ag")):
                continue
            size += entry.file_size
            if size > MAX_SIZE or entry.file_size > MAX_ENTRY:
                raise ValueError("Превышен лимит размера объектов БЗ")
            folder = files[path_in_zip.parent]
            if name in folder:
                raise ValueError("Повторяющийся файл объекта БЗ")
            folder[name] = entry
            if name == "knowledgebase.tree":
                tree = json.loads(read(entry))
            if name == "package.spec":
                spec = json.loads(read(entry))
                spec.setdefault("Id", path_in_zip.parent.name)
                specs.append(spec)
        for number, folder in enumerate(files.values(), 1):
            if "metainfo.yaml" not in folder:
                continue
            meta = yaml.load(read(folder["metainfo.yaml"]), Loader=LOADER)
            item = _item(meta or {}, folder, read)
            if item:
                if item.uid in catalog.objects:
                    raise ValueError(f"Повторный ObjectId: {item.uid}")
                catalog.objects[item.uid] = item
            if number % 2000 == 0:
                log.info("Чтение БЗ: %d из %d каталогов", number, len(files))
    if not any(obj.kind in ("CR", "NF", "TL") for obj in catalog.objects.values()):
        raise ValueError("В архиве нет объектов БЗ (metainfo.yaml с ObjectId)")
    _packages(catalog, tree, specs)
    return catalog
