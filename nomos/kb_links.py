"""Построение конфигов CLI из метаданных и статически различимых условий XP."""

from __future__ import annotations

import itertools
import json
import logging
import re
from collections import defaultdict

from nomos.kb_archive import Catalog

log = logging.getLogger(__name__)
FIELD = r"(?:event_src\.\w+|category\.\w+|msgid|id|action|object(?:\.\w+)*|status|generator\.type)"
COMPARE = re.compile(rf"""(?i)(?<![\w.$])(?:lower\(\s*)?({FIELD})\s*\)?\s*==\s*["']([^"']+)["']""")
ASSIGN = re.compile(rf"(?im)^\s*({FIELD})\s*=(?!=)\s*(.*)$")
QUOTED = re.compile(r"""^["']([^"']*)["']""")
REFERENCE = re.compile(
    r"""(?i)\b(?:correlation_name\s*==|(?:exec_query|in_list)\s*\(|(?:from|into|table)\s+)"""
    r"""\s*["']?([\w.]+)"""
)
CALL = re.compile(r"(?<![\w.])([\w.]+)\s*\(")


def _values(text):
    """Константы полей формулы и EventID, переданный через переменную."""
    fields = defaultdict(set)
    for name, expr in ASSIGN.findall(text):
        values = fields[name.lower()]
        literal = QUOTED.match(expr)
        if literal:
            values.add(literal[1].casefold())
        elif expr.strip().isdigit():
            values.add(expr.strip())
        elif name.lower() == "msgid" and "eventid" in expr.lower():
            values.update(re.findall(r"""(?i)\bEventID\s*=+\s*["']?(\d+)""", text))
    return fields


def _conditions(text):
    """Разделяем события правила, чтобы не соединять условия разных событий."""
    text = re.sub(r"(?m)^\s*(?://|#).*", "", text)
    text = re.split(r"(?im)^\s*rule\s+[\w.]+\s*:", text)[0]
    for part in re.split(r"(?im)^\s*event\s+\w+\s*:", text):
        matches = defaultdict(set)
        for key, value in COMPARE.findall(part):
            matches[key.lower()].add(value.casefold())
        if matches:
            yield matches


def _clauses(queries):
    for query in queries:
        options = [v if isinstance(v, list) else [v] for v in query.values()]
        for values in itertools.product(*options):
            parts, constraints = [], {}
            for key, value in zip(query, values, strict=True):
                if value is None:
                    parts.append(f"not {key}")
                elif value is True:
                    parts.append(key)
                else:
                    parts.append(f"{key} = {json.dumps(str(value), ensure_ascii=False)}")
                constraints[key.lower()] = value
            if parts:
                yield " and ".join(parts), constraints


def _fits(fields, query, *, exact):
    common = fields.keys() & query.keys()
    if not exact and not any(k.startswith("event_src.") or k == "id" for k in common):
        return False
    for key, value in query.items():
        if value is None:
            if key in fields:
                return False
        elif key not in fields:
            if exact:
                return False
        elif value is not True and str(value).casefold() not in fields[key]:
            return False
    return True


def _closure(start, edges):
    seen = set()
    todo = list(start)
    while todo:
        key = todo.pop()
        if key not in seen:
            seen.add(key)
            todo.extend(edges.get(key, ()))
    return seen


def generate(catalog: Catalog, policies: dict) -> dict:
    items = catalog.objects
    rules = [item for item in items.values() if item.kind == "CR"]
    tables = {item.uid: item for item in items.values() if item.kind == "TL"}
    by_name = defaultdict(set)
    for item in items.values():
        by_name[item.name.casefold()].add(item.uid)

    # Явные связи имеют приоритет. Неразрешённые имена не подменяем случайным дублем.
    edges = defaultdict(set)
    for obj in items.values():
        if obj.kind not in ("RF", "CR", "ER", "AR"):
            continue
        for section in (
            "NormalizationRules",
            "CorrelationRules",
            "TabularLists",
            "Filters",
            "FilteringRules",
            "RulesFilters",
            "Macros",
        ):
            edges[obj.uid].update(obj.links(section))
        for name in REFERENCE.findall(obj.code) + CALL.findall(obj.code):
            candidates = by_name.get(name.casefold(), ())
            if len(candidates) == 1 and obj.uid not in candidates:
                edges[obj.uid].update(candidates)

    # Путь от формулы к потребителям, включая правила, зависящие от других правил.
    parents = defaultdict(set)
    for src, deps in edges.items():
        for dst in deps:
            parents[dst].add(src)
    facts = {uid: _values(obj.code) for uid, obj in items.items() if obj.kind == "NF"}
    anchors = {
        uid: list(_conditions(obj.code)) for uid, obj in items.items() if obj.kind in ("CR", "RF")
    }
    # Индекс по полям исключает полный перебор всех формул для каждого запроса.
    index = defaultdict(set)
    for uid, fields in facts.items():
        for key, values in fields.items():
            for value in values:
                index[key, value].add(uid)

    # Если экспорт не содержит ссылок на формулы, ищем их по id или по
    # сочетанию признаков источника и события. Ограничиваем поиск индексом.
    for uid, parts in anchors.items():
        if items[uid].links("NormalizationRules"):
            continue
        for fields in parts:
            if "id" not in fields and not (
                any(k.startswith("event_src.") for k in fields) and len(fields) > 1
            ):
                continue
            buckets = [
                set().union(*(index.get((key, val), ()) for val in values))
                for key, values in fields.items()
            ]
            for nf in set.intersection(*buckets):
                parents[nf].add(uid)

    def title(obj):
        return catalog.titles[obj.package]

    def linked(query):
        choices = [
            index.get((k, str(v).casefold()), set())
            for k, v in query.items()
            if v is not None and v is not True
        ]
        candidates = min(choices, key=len) if choices else facts
        norms = {uid for uid in candidates if _fits(facts[uid], query, exact=True)}
        matched = _closure(norms, parents)
        direct = {
            uid
            for uid, parts in anchors.items()
            if not items[uid].links("NormalizationRules")
            and any(_fits(part, query, exact=False) for part in parts)
        }
        return matched | _closure(direct, parents)

    output, found, guessed, query_map = {}, set(), set(), {}
    for policy, definition in policies.items():
        filters = {}
        definitions = definition["queries"]
        query_map[policy] = {"queries": definitions, "KB_packs": []}
        for expression, query in _clauses(definitions):
            packs = defaultdict(set)
            for uid in linked(query):
                obj = items[uid]
                if obj.kind == "CR":
                    packs[title(obj)].add(obj.name)
                    found.add(uid)
                    if not obj.links("NormalizationRules"):
                        guessed.add(uid)
            filters[expression] = {k: sorted(v) for k, v in sorted(packs.items())}
        output[policy] = filters
        query_map[policy]["KB_packs"] = sorted({key for packs in filters.values() for key in packs})
    if not output or not any(output.values()):
        raise ValueError("Нет запросов политик")

    mapping, manual, sub = defaultdict(dict), defaultdict(set), defaultdict(dict)
    for table in tables.values():
        data = table.table
        if data.get("fillType") == "Registry" and (
            "PT" not in (data.get("defaults") or {})
            or re.search("whitelist|blacklist", table.name, re.I)
        ):
            manual[table.package].add(table.name)
    for rule in rules:
        for uid in edges[rule.uid]:
            if uid in items and items[uid].kind == "CR":
                sub[items[uid].name].setdefault(rule.package, []).append(rule.name)
        for uid in _closure([rule.uid], edges) & tables.keys():
            table = tables[uid]
            if table.table.get("fillType") in ("Registry", "AssetGrid"):
                mapping[rule.name][table.name] = "No_manual_changes"
    log.info(
        "БЗ: %d правил, связано %d, без связи %d, таблиц %d",
        len(rules),
        len(found),
        len(rules) - len(found),
        len(tables),
    )
    return {
        "event_policies.json": output,
        "policy_queries.json": query_map,
        "packages_names.json": {
            "categories": [
                {"id": key, "name": label} for key, label in sorted(catalog.titles.items())
            ]
        },
        "table_filters.json": {k: sorted(v) for k, v in manual.items()},
        "table_mapping.json": {k: [{n: v[n]} for n in sorted(v)] for k, v in mapping.items()},
        "subrules.json": sub,
        "catalog.json": {
            "packages": {obj.uid: title(obj) for obj in [*rules, *tables.values()]},
            "unmatched": sorted(obj.uid for obj in rules if obj.uid not in found),
            "rule_names": {obj.uid: obj.name for obj in rules},
            "without_direct_nf": sorted(guessed),
            "rules": len(rules),
            "linked": len(found),
            "normalizations": len(facts),
            "tables": len(tables),
        },
    }
