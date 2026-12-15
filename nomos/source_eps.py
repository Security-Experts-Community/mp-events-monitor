"""Инвентаризация по сохранённым событиям. Один фиксированный интервал для всех строк."""

from __future__ import annotations

import ipaddress
from dataclasses import dataclass, field
from datetime import datetime, timezone

DIMENSIONS = (
    "event_src.asset",
    "event_src.ip",
    "event_src.host",
    "event_src.vendor",
    "event_src.title",
    "event_src.subsys",
    "generator.type",
)
COLUMNS = ", ".join(DIMENSIONS)
PDQL = (
    f"select({COLUMNS}, time) | group(key: [{COLUMNS}], "
    "agg: COUNT(*) as CNT, MIN(time) as FIRST, MAX(time) as LAST)"
)
INTERNAL = {"correlationengine", "bad"}
LIMITS = (100_000, 500_000, 1_000_000)


def stamp(seconds):
    return datetime.fromtimestamp(seconds, timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def clean(value):
    if value is None:
        return ""
    if not isinstance(value, str):
        raise ValueError("Неожиданный формат полей группировки")
    return value.strip().casefold()


def node_key(asset, ip, host):
    """У IP и имени нет надёжной идентичности между активами."""
    if asset and asset != "00000000-0000-0000-0000-000000000000":
        return ("Актив", asset)
    if ip:
        try:
            address = ipaddress.ip_address(ip)
            if not (address.is_loopback or address.is_unspecified or address.is_multicast):
                return ("IP", str(address))
        except ValueError:
            pass
    if host.rstrip(".") not in {
        "",
        "localhost",
        "localhost.localdomain",
        "localhost6",
        "-",
        "unknown",
    }:
        try:
            return node_key("", str(ipaddress.ip_address(host)), "")
        except ValueError:
            return ("Имя", host.rstrip("."))
    return None


@dataclass(slots=True)
class Totals:
    count: int = 0
    first: int | None = None
    last: int | None = None
    names: set = field(default_factory=set)
    ips: set = field(default_factory=set)
    generators: set = field(default_factory=set)

    peak: float = 0.0
    peak_start: int | None = None
    bucket: int | None = None
    bucket_count: int = 0

    def add(self, n, first, last, name, ip, generator, lo, hi):
        if lo != self.bucket:
            self.bucket, self.bucket_count = lo, 0
        self.bucket_count += n
        if self.bucket_count / (hi - lo) > self.peak:
            self.peak = self.bucket_count / (hi - lo)
            self.peak_start = lo
        self.count += n
        self.first = first if self.first is None else min(self.first, first)
        self.last = last if self.last is None else max(self.last, last)
        if name:
            self.names.add(name)
        if ip:
            self.ips.add(ip)
        if generator:
            self.generators.add(generator)


@dataclass
class Inventory:
    sources: dict = field(default_factory=dict)
    nodes: dict = field(default_factory=dict)
    products: dict = field(default_factory=dict)
    unknown: dict = field(default_factory=dict)
    internal: dict = field(default_factory=dict)
    total: int = 0


def integer(value):
    if type(value) not in (int, float) or not 0 <= value <= 2**53 or int(value) != value:
        raise ValueError("Недопустимый счётчик или отметка времени")
    return int(value)


def summarize(rows, report, lo, hi):
    for row in rows:
        if (
            not isinstance(row, dict)
            or not isinstance(row.get("groups"), list)
            or not isinstance(row.get("values"), list)
        ):
            raise ValueError("Неполная строка агрегации")
        asset, ip, host, vendor, title, subsys, generator = map(clean, row["groups"])
        n, first, last = map(integer, row["values"])
        if not n or first > last:
            raise ValueError("Некорректный диапазон событий")
        report.total += n
        node = node_key(asset, ip, host)
        product = vendor, title, subsys
        if generator in INTERNAL:
            groups = [(report.internal, (generator, *product))]
        elif node is None:
            groups = [(report.unknown, product)]
        else:
            groups = [
                (report.nodes, node),
                (report.sources, (*node, *product)),
                (report.products, product),
            ]
        for table, key in groups:
            if key not in table:
                table[key] = Totals()
            # Не копим все адреса в сводках, где они не выводятся.
            with_identity = table is report.sources or table is report.nodes
            table[key].add(
                n,
                first,
                last,
                host if with_identity else "",
                ip if with_identity else "",
                generator,
                lo,
                hi,
            )
    return report


def amount(table):
    return sum(item.count for item in table.values())
