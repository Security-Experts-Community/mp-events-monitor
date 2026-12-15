"""Книга диагностики. Поля стенда записываются только как текст."""

from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory

import xlsxwriter

from nomos.source_eps import PDQL, amount, stamp

EPS = "#,##0.000000"
COUNT = "#,##0"
PCT = "0.00%"


def labels(items):
    return ", ".join(sorted(items)) or "—"


def rank(table):
    return sorted(table.items(), key=lambda pair: (-pair[1].count, pair[0]))


def save_report(path, data, host, start, end, audit):
    path = Path(path)
    with TemporaryDirectory(dir=path.parent) as tmp:
        staged = Path(tmp) / path.name
        with xlsxwriter.Workbook(
            str(staged),
            {
                "constant_memory": True,
                "tmpdir": tmp,
                "strings_to_formulas": False,
                "strings_to_urls": False,
                "use_zip64": True,
            },
        ) as book:
            render(book, data, host, start, end, audit)
        staged.replace(path)


def render(book, data, host, start, end, audit):
    seconds = end - start
    if (
        not audit
        or audit[0][0] != start
        or audit[-1][1] != end
        or any(lo >= hi or (i and lo != audit[i - 1][1]) for i, (lo, hi, _) in enumerate(audit))
    ):
        raise ValueError("Неполное покрытие периода")
    external = amount(data.sources)
    if (
        external != amount(data.nodes)
        or external != amount(data.products)
        or external + amount(data.unknown) + amount(data.internal) != data.total
    ):
        raise ValueError("Разбивка по источникам не совпала с итогом")
    if (
        sum(n for _, _, n in audit) != data.total
        or max(len(data.sources), len(data.unknown), len(data.internal), len(audit)) > 1048571
    ):
        raise ValueError("Проверьте итоги и лимит строк Excel. Сократите период.")
    minutes = (audit[0][1] - audit[0][0]) // 60
    period = f"{stamp(start)} — {stamp(end)} UTC   /   {seconds // 3600} ч   /   {host}"

    def fmt(**kwargs):
        return book.add_format(
            {"font_name": "Calibri", "font_size": 10, "valign": "vcenter", **kwargs}
        )

    title = fmt(font_size=15, bold=True, bg_color="#122D49", font_color="white")
    muted = fmt(font_color="#2B4965", bg_color="#E9F1F7")
    header = fmt(bg_color="#15645F", font_color="white", bold=True, text_wrap=True)
    accent = fmt(bold=True, font_color="#122D49", bg_color="#D9F0EA")
    formats = {}
    for stripe, background in enumerate(["#FFFFFF", "#F0F6FA"]):
        for style in ["text", EPS, COUNT, PCT]:
            formats[stripe, style] = fmt(
                bg_color=background,
                font_color="#18374C",
                **({} if style == "text" else {"num_format": style, "bold": style == EPS}),
            )

    def sheet(name, heading, widths):
        ws = book.add_worksheet(name)
        ws.hide_gridlines(2)
        ws.set_zoom(90)
        ws.set_tab_color("#167269" if name in {"Источники", "Сводка"} else "#476E94")
        for i, width in enumerate(widths):
            ws.set_column(i, i, width)
        ws.set_row(0, 7)
        ws.set_row(1, 32)
        ws.set_row(2, 23)
        ws.merge_range(1, 0, 1, len(widths) - 1, heading, title)
        ws.merge_range(2, 0, 2, len(widths) - 1, period, muted)
        return ws

    summary = sheet(
        "Сводка", "Nomos    /    Источники и нагрузка по хранилищу", [34, 18, 19, 17, 17, 22]
    )
    summary.freeze_panes(5, 0)
    summary.set_row(4, 30)
    summary.write_row(
        4,
        0,
        ["Категория", "Устройства", "Источники", "Записи", "Средний EPS", "Доля записей"],
        header,
    )
    identified = amount(data.sources)
    for i, (category, nodes, sources, count) in enumerate(
        [
            ("С привязкой к устройству", len(data.nodes), len(data.sources), identified),
            ("Без привязки к устройству", None, None, amount(data.unknown)),
            ("События самой SIEM", None, None, amount(data.internal)),
            ("Все записи хранилища", None, None, data.total),
        ],
        5,
    ):
        summary.set_row(i, 23)
        summary.write(i, 0, category, accent if i == 8 else formats[i % 2, "text"])
        for j, (value, kind) in enumerate(
            zip(
                (
                    nodes,
                    sources,
                    count,
                    count / seconds,
                    count / data.total if data.total else None,
                ),
                (COUNT, COUNT, COUNT, EPS, PCT),
                strict=True,
            ),
            1,
        ):
            summary.write(i, j, "—" if value is None else value, formats[i % 2, kind])

    def note(i, text, style=muted):
        summary.set_row(i, 22)
        summary.merge_range(i, 0, i, 5, text, style)

    note(10, "Как читать результат", header)
    by_key = Counter(k[0] for k in data.nodes)
    note(
        11,
        f"По UUID актива  {by_key['Актив']}    IP  {by_key['IP']}      Имя  {by_key['Имя']}",
    )
    note(
        12,
        "Источник — устройство, вендор, продукт и подсистема. На одном устройстве "
        "могут быть разные источники.",
    )
    note(
        13,
        "Средний EPS — число записей за весь период, делённое на число секунд. "
        "Паузы входят в расчёт.",
    )
    note(
        14,
        "Учитываются только видимые события. Отсутствие событий за период не "
        "доказывает отключение источника.",
    )
    note(
        15,
        "События correlationengine и bad вынесены отдельно. Доля считается от всех "
        "сохранённых записей.",
    )
    note(16, "Адрес и имя без UUID могут совпадать у разных устройств или меняться со временем.")
    note(18, "Самые нагруженные источники    /    подробная разбивка на листе «Источники»", header)
    summary.set_row(19, 30)
    summary.write_row(
        19, 0, ["Устройство", "Вендор", "Продукт", "Подсистема", "Средний EPS", "Записи"], header
    )
    short = [fmt(shrink=True, font_color="#18374C", bg_color=c) for c in ("#FFFFFF", "#F0F6FA")]
    ordered = rank(data.sources)
    if not ordered:
        note(20, "За период нет событий с идентификатором устройства.")
    for i, ((_, key, vendor, product, subsys), item) in enumerate(ordered[:10], 20):
        summary.set_row(i, 27)
        display = labels(item.names) if item.names else (labels(item.ips) if item.ips else key)
        summary.write_row(
            i, 0, [display, vendor or "—", product or "—", subsys or "—"], short[i % 2]
        )
        summary.write(i, 4, item.count / seconds, formats[i % 2, EPS])
        summary.write(i, 5, item.count, formats[i % 2, COUNT])

    node_count = Counter(k[:2] for k in data.sources)
    product_count = Counter(k[2:] for k in data.sources)
    key_fields = [("Ключ", 12), ("Идентификатор устройства", 41)]
    software = [("Вендор", 19), ("Продукт", 26), ("Подсистема", 23)]
    aliases = [("Имена устройства", 35), ("IP-адреса", 29)]

    def detail(name, description, table, columns):
        before = [("Средний EPS", 17), ("Записи", 16), ("Доля всех записей", 14)]
        after = [("Генератор", 22), ("Первое событие, UTC", 24), ("Последнее событие, UTC", 24)]
        before.extend([(f"Макс. EPS за {minutes} мин", 18), ("Начало пика, UTC", 24)])
        defs = before + columns + after
        ws = sheet(name, description, [width for _, width in defs])
        ws.set_row(4, 32)
        ws.write_row(4, 0, [key for key, _ in defs], header)
        ws.freeze_panes(5, 3)
        if not table:
            ws.write_string(5, 0, "Нет записей")
            return
        ws.autofilter(4, 0, 4 + len(table), len(defs) - 1)
        ws.conditional_format(5, 0, 4 + len(table), 0, {"type": "data_bar", "bar_color": "#89D5CD"})
        for i, (key, item) in enumerate(ordered if table is data.sources else rank(table), 5):
            if table is data.sources:
                text = [*key[2:], *key[:2], labels(item.names), labels(item.ips)]
            elif table is data.nodes:
                text = [*key, labels(item.names), labels(item.ips), node_count[key]]
            elif table is data.products:
                text = [*key, product_count[key]]
            elif table is data.internal:
                # Генератор идёт после продукта отдельным столбцом.
                text = key[1:]
            else:
                text = key
            ws.set_row(i, 20)
            ws.write_number(i, 0, item.count / seconds, formats[i % 2, EPS])
            ws.write_number(i, 1, item.count, formats[i % 2, COUNT])
            ws.write_number(i, 2, item.count / data.total, formats[i % 2, PCT])
            values = [
                *text,
                labels(item.generators),
                stamp(item.first / 1000),
                stamp(item.last / 1000),
            ]
            ws.write_number(i, 3, item.peak, formats[i % 2, EPS])
            ws.write_string(i, 4, stamp(item.peak_start), formats[i % 2, "text"])
            for col, val in enumerate(values, 5):
                if isinstance(val, int):
                    ws.write_number(i, col, val, formats[i % 2, COUNT])
                else:
                    if len(val) > 32767:
                        raise ValueError(
                            f"Слишком длинное значение в отчёте {name}. Сократите окно."
                        )
                    ws.write_string(i, col, val or "—", formats[i % 2, "text"])

    detail(
        "Источники",
        "01    /    Средний EPS каждого источника",
        data.sources,
        software + key_fields + aliases,
    )
    detail(
        "Устройства",
        "02    /    Весь поток устройства по всем его продуктам",
        data.nodes,
        key_fields + aliases + [("Источники", 14)],
    )
    detail(
        "Продукты",
        "03    /    Поток продукта по всем устройствам с привязкой",
        data.products,
        software + [("Устройства", 15)],
    )
    detail(
        "Без привязки",
        "04    /    Нет надёжного UUID, IP или имени устройства",
        data.unknown,
        software,
    )
    detail(
        "События SIEM", "05    /    Внутренние генераторы по типу события", data.internal, software
    )
    windows = sheet("Интервалы", "06    /    Сверка нагрузки хранилища", [25, 25, 20, 19, 24])
    windows.freeze_panes(5, 0)
    windows.write_row(
        4, 0, ["Начало, UTC", "Конец, UTC", "Записи", "EPS", "Контроль COUNT(*)"], header
    )
    windows.set_row(4, 28)
    windows.autofilter(4, 0, 4 + len(audit), 4)
    for i, (lo, hi, n) in enumerate(audit, 5):
        windows.write_row(i, 0, [stamp(lo), stamp(hi)], formats[i % 2, "text"])
        windows.write_number(i, 2, n, formats[i % 2, COUNT])
        windows.write_number(i, 3, n / (hi - lo), formats[i % 2, EPS])
        windows.write_string(i, 4, "Сверено", formats[i % 2, "text"])
    method = sheet("Методика", "07    /    Параметры запроса и правила расчёта", [28, 92])
    wrap = fmt(text_wrap=True, font_color="#18374C", bg_color="#F0F6FA")
    for i, (label, value) in enumerate(
        [
            (
                "Период",
                f"timeFrom={start}, timeTo={end}, длительность {seconds} с. Границы заданы в UTC.",
            ),
            (
                "Область",
                "Все доступные токену события хранилища. Группа -1. Без фильтра по "
                "известным активам и политикам.",
            ),
            (
                "Единица учёта",
                "COUNT(*) считает записи в хранилище. Агрегированная запись учитывается "
                "один раз. Входящий поток коллектора и лицензионный EPS могут отличаться.",
            ),
            (
                "Идентификатор",
                "Сначала UUID актива, затем IP, затем имя. У одного актива может быть "
                "несколько IP и имён. Данные разных типов ключа не склеиваются.",
            ),
            (
                "Неопределённый источник",
                "При отсутствии ключа запись остаётся в объёме потока. Строки без привязки "
                "сгруппированы по продукту и не увеличивают число устройств.",
            ),
            (
                "Срезы",
                "Источники, устройства и продукты — три представления одного объёма. Их "
                "нельзя складывать. Первое и последнее событие показаны с точностью до "
                "секунды.",
            ),
            (
                "Данные",
                "Время событий определяет хранилище. Доставка с задержкой, права токена и "
                "срок хранения влияют на результат. Пустое поле показано как «—».",
            ),
            (
                "Пиковое окно",
                f"Максимальный средний EPS за {minutes} мин по фиксированным окнам. "
                "Короткие всплески внутри окна могут быть выше.",
            ),
            (
                "Границы",
                "Обе границы API включены. Из очередного окна вычитается пересечение "
                "с предыдущим. Подсчёт каждого среза отдельно сверяется с COUNT(*).",
            ),
            ("PDQL", PDQL + " | limit(100000)"),
        ],
        4,
    ):
        method.set_row(i, 84 if label == "PDQL" else 45)
        method.write_string(i, 0, label, accent)
        method.write_string(i, 1, value, wrap)
