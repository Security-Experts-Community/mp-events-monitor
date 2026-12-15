import asyncio
import json
import logging
import unicodedata
from collections import defaultdict
from pathlib import Path

import xlsxwriter
from aiohttp import ClientSession
from tqdm.asyncio import tqdm

try:
    from .settings_checker import Settings
except:
    from settings_checker import Settings
try:
    from .get_token import MPXAuthenticator
except:
    from get_token import MPXAuthenticator
try:
    from .incidents_checker import Inc_Checker
except:
    from incidents_checker import Inc_Checker

import difflib
from datetime import datetime

from nomos.kb_presence import ABSENT_TABLE, LABELS, build_absence_report


class KB_Checker:
    """Класс запроса событий из SIEM"""

    semaphore: asyncio.Semaphore
    settings: Settings
    logger: logging.Logger
    auth: MPXAuthenticator

    def __init__(self, settings, logger, auth):
        self.settings = settings
        self.logger = logger
        self.semaphore = asyncio.Semaphore(self.settings.max_threads_for_siem_api)
        self.auth = auth
        self.auth.headers["Content-Database"] = self.get_ContentDB()
        self.lic_info = {}

    def localize_pack(self, pack, loc_dict):
        for item in loc_dict["categories"]:
            if item["id"] == pack:
                return item["name"]

        return pack

    def remove_first_if_both_exist(self, data, name1, name2):
        # Проверяем, существуют ли оба имени в данных
        has_name1 = False
        has_name2 = False
        name1_index = -1

        for i, item in enumerate(data):
            key = list(item.keys())[0]
            if key == name1:
                has_name1 = True
                name1_index = i
            elif key == name2:
                has_name2 = True

        # Если оба имени найдены, удаляем элемент с name1
        if has_name1 and has_name2 and name1_index != -1:
            del data[name1_index]
            return True

        return False

    def merge_dicts(self, d1, d2):
        result = {}

        for key in d1.keys() | d2.keys():
            v1 = d1.get(key)
            v2 = d2.get(key)

            buf = []

            if isinstance(v1, list):
                buf.extend(v1)  # уже список → добавляем элементы
            elif v1 is not None:  # обычное значение
                buf.append(v1)

            if isinstance(v2, list):
                buf.extend(v2)
            elif v2 is not None:
                buf.append(v2)

            result[key] = buf  # любой ключ → список (в том числе с 1 элементом)

        return result

    def put_rules_to_packs(self, items):
        grouped = defaultdict(list)

        for rec in items:
            folder = unicodedata.normalize("NFKC", rec.get("FolderPath") or "")
            fallback = folder.split("/")[0] or "Собственный контент"
            pack = getattr(self, "package_by_id", {}).get(rec.get("ObjectId"), fallback)
            entry = {k: v for k, v in rec.items() if k != "FolderPath"}
            # Имя из экспорта может отличаться от SystemName даже при одном ObjectId.
            # Сохраняем обе версии и используем для связи с политиками имя из БЗ.
            name = getattr(self, "rule_names_by_id", {}).get(rec.get("ObjectId"))
            if name:
                entry["CatalogName"] = name
            grouped[pack].append(entry)

        grouped = dict(grouped)

        return grouped

    def get_formula_text(self, ptkb_id):
        url = "https://{}:8091/api-studio/siem/correlation-rules/{}".format(
            self.settings.mpx_host, ptkb_id
        )
        response_temp = self.auth.session.get(
            url=url,
            headers=self.auth.headers,
            verify=False,
            cookies=self.auth.cookies,
            timeout=1000000,
        )
        if response_temp.status_code == 200:
            response = response_temp.json()
        else:
            self.logger.debug(response_temp)

        if response:
            return response["Formula"]

    def get_license_info(self):
        url = "https://{}:3334/api/licensing/v4/licenses".format(self.settings.mpx_host)
        response_temp = self.auth.session.get(
            url=url,
            headers=self.auth.headers,
            verify=False,
            cookies=self.auth.cookies,
            timeout=1000000,
        )
        if response_temp.status_code == 200:
            response = response_temp.json()
        else:
            self.logger.debug(response_temp)

        if response:
            return response

    def diff_formulas_to_file(
        self, formula1_str, formula2_str, file1, file2, output_file="diff.txt"
    ):
        lines1 = formula1_str.splitlines()
        lines2 = formula2_str.splitlines()

        diff = difflib.unified_diff(lines1, lines2, fromfile=file1, tofile=file2)
        result = "\n".join(diff)

        diffs_dir = self.settings.out_folder / "diffs"
        diffs_dir.mkdir(parents=True, exist_ok=True)

        try:
            with (diffs_dir / output_file).open("w", encoding="utf-8") as f:
                f.write(result)
        except IOError as e:
            self.logger.error(f"Ошибка записи в файл: {e}")
            return False

        return True

    def get_forks(self, object_list):
        copied_objects = {}
        object_dict = {
            obj["Id"]: obj for obj in object_list
        }  # Создаем словарь для быстрого доступа по Id

        for obj in object_list:
            if "CopyOf" in obj and obj["CopyOf"] and "Id" in obj["CopyOf"]:
                original_id = obj["CopyOf"]["Id"]
                if original_id in object_dict:
                    original_obj = object_dict[original_id]
                    original_object_id = original_obj["ObjectId"]
                    original_object_name = original_obj["SystemName"]

                    key = (original_object_id, original_id, original_object_name)
                    value = (obj["ObjectId"], obj["Id"], obj["SystemName"])

                    if key in copied_objects:
                        copied_objects[key].append(value)
                    else:
                        copied_objects[key] = [value]

        return copied_objects

    def get_ContentDB(self):
        DB_name = ""
        url = "https://{}:8091/api-studio/databases/content-databases".format(
            self.settings.mpx_host
        )
        response_temp = self.auth.session.get(
            url=url,
            headers=self.auth.headers,
            verify=False,
            cookies=self.auth.cookies,
            timeout=(10, 120),
        )
        get_resp = False
        if response_temp.status_code == 200:
            response_temp.raise_for_status()
            response = response_temp.json()
            get_resp = True
        elif response_temp.status_code == 401:
            raise ConnectionError(
                "Get status code 401 unauthorized. Check your rights (or your token). "
                "If you don't have rights and it's right disable kabachock (KB_check mode), use `k=0` "
                "in config file"
            )
        else:
            raise ConnectionError(
                f"Status: {response_temp.status_code}. Content: {response_temp.content}"
            )
        if get_resp:
            for database in response:
                if database["IsDeployable"]:
                    DB_name = database["Name"]
        return DB_name

    def get_real_names_pipeline(self, curr_conveyors):
        url = "https://{}:8091/api-studio/siem/pipelines".format(self.settings.mpx_host)
        response_temp = self.auth.session.get(
            url=url,
            headers=self.auth.headers,
            verify=False,
            cookies=self.auth.cookies,
            timeout=1000000,
        )
        if response_temp.status_code == 200:
            response = response_temp.json()
        else:
            self.logger.debug(response_temp)

        for i in range(len(curr_conveyors)):
            for item in response:
                if item["Id"] == curr_conveyors[i]:
                    curr_conveyors[i] = item["Alias"]

        return curr_conveyors

    def get_siems_info(self):
        url = "https://{}/api/siem_manager/v1/siems".format(self.settings.mpx_host)
        response_temp = self.auth.session.get(
            url=url,
            headers=self.auth.headers,
            verify=False,
            cookies=self.auth.cookies,
            timeout=1000000,
        )
        if response_temp.status_code == 200:
            response = response_temp.json()
        else:
            self.logger.debug(response_temp)

        result = {}
        for pipeline in response:
            url_count = "https://{}/api/events/v1/siem_counters/correlation_rules?siem_id={}".format(
                self.settings.mpx_host, pipeline["id"]
            )
            response_temp_count = self.auth.session.get(
                url=url_count,
                headers=self.auth.headers,
                verify=False,
                cookies=self.auth.cookies,
                timeout=1000000,
            )
            if response_temp_count.status_code == 200:
                response_count = response_temp_count.json()
            else:
                self.logger.error(url_count)
                self.logger.error(response_temp_count.status_code)
                self.logger.error(response_temp_count.content)
                response_count = {}

            result[pipeline["alias"]] = response_count

            for key, value in result.items():
                result[key] = [
                    {"name": item["name"], "runCount": item["runCount"]}
                    for item in sorted(value, key=lambda x: x["runCount"], reverse=True)
                    if "ubrule" not in item["name"] and "ubRule" not in item["name"]
                ][:15]

        return result

    def get_table_token(self, table_name, list_of_table_lists):
        for list_processed in list_of_table_lists:
            if list_processed["name"] == table_name:
                return list_processed["token"]

        return None

    def get_siems_from_core(self):
        url = "https://{}/api/siem_manager/v1/siems".format(self.settings.mpx_host)
        response_temp = self.auth.session.get(
            url=url,
            headers=self.auth.headers,
            verify=False,
            cookies=self.auth.cookies,
            timeout=1000000,
        )
        if response_temp.status_code == 200:
            response = response_temp.json()
        else:
            self.logger.debug(response_temp)

        return response_temp.json()

    def ptkb_id_to_siem_id(self, ptkb_id, siems_list):
        for siem in siems_list:
            if siem["alias"] == ptkb_id:
                return siem["id"]

        return None

    def get_tokens_for_tl(self, siem_id):
        url = "https://{}/api/events/v2/table_lists?siem_id={}".format(
            self.settings.mpx_host, siem_id
        )
        response_temp = self.auth.session.get(
            url=url,
            headers=self.auth.headers,
            verify=False,
            cookies=self.auth.cookies,
            timeout=1000000,
        )
        if response_temp.status_code == 200:
            response = response_temp.json()
        else:
            self.logger.debug(response_temp)

        return response_temp.json()

    def get_assetgrid_info(self, table_id, siem_id):
        query = {
            "offset": 0,
            "limit": 50,
            "filter": {
                "select": "",
                "where": "",
                "orderBy": [{"field": "_last_changed", "sortOrder": "descending"}],
                "timeZone": 0,
                "stringDatetime": True,
            },
        }

        url = (
            "https://{}/api/events/v2/table_lists/{}/content/search?siem_id={}".format(
                self.settings.mpx_host, table_id, siem_id
            )
        )

        response_temp = self.auth.session.post(
            url=url,
            headers=self.auth.headers,
            verify=False,
            json=query,
            cookies=self.auth.cookies,
            timeout=1000000,
        )
        if response_temp.status_code == 200:
            return response_temp.json()["totalItems"]
        elif response_temp.status_code == 204:
            self.logger.warning("Got 204 - no responce from url {}".format(url))
            return 0
        else:
            # return 0
            raise RuntimeError(
                f"GET content failed: {response_temp.status_code} – {response_temp.text}"
            )

    def get_content_by_type(self, type_, amount):
        query = {
            "skip": 0,
            "folderId": None,
            "filters": {"SiemObjectType": [type_]},
            "search": "",
            "sort": [{"name": "objectId", "order": 0, "type": 0}],
            "recursive": True,
            "setId": "00000000-0000-0000-0000-000000000001",
            "withoutSets": False,
            "take": amount,
        }

        url = "https://{}:8091/api-studio/siem/objects/list".format(
            self.settings.mpx_host
        )

        rows = []
        seen = set()
        while True:
            response = self.auth.session.post(
                url=url, headers=self.auth.headers, verify=False, json=query,
                cookies=self.auth.cookies, timeout=(10, 180),
            )
            if response.status_code not in (200, 201):
                raise RuntimeError(f"Список объектов {type_}: HTTP {response.status_code}")
            body = response.json()
            page = body["Rows"]
            if not page:
                break
            if page[0]["ObjectId"] in seen:
                raise RuntimeError(f"Повтор страницы объектов {type_}")
            seen.add(page[0]["ObjectId"])
            rows.extend(page)
            query["skip"] = len(rows)
            total = body.get("TotalCount", body.get("Total", body.get("Count")))
            if isinstance(total, int) and len(rows) >= total:
                break
            if total is None and len(page) < amount:
                break
        return {**body, "Rows": rows}

    def get_original_item_ids(self, content, name_set):
        if name_set is not None:
            ids = {
                item["SystemName"]: item["Id"]
                for item in content["Rows"]
                if item["SystemName"] in name_set and item["CopyOf"] is None
            }
        else:
            ids = {
                item["SystemName"]: item["Id"]
                for item in content["Rows"]
                if item["CopyOf"] is None
            }
        return ids

    def get_deploy(self, content, name_set):
        if name_set is not None:
            ids = {
                item["SystemName"]: item["DeploymentStatuses"]
                for item in content["Rows"]
                if item["SystemName"] in name_set and item["CopyOf"] is None
            }
        else:
            ids = {
                item["SystemName"]: item["DeploymentStatuses"]
                for item in content["Rows"]
                if item["CopyOf"] is None
            }
        return ids

    def get_conveyors(self, content):
        return {
            key for row in content["Rows"] for key in row["DeploymentStatuses"].keys()
        }

    async def _check_one(self, key, value, prog, session: ClientSession):
        async with self.semaphore:
            query = {
                "skip": 0,
                "take": 50,
                "filters": {"ContentType": ["User"]},
                "sort": None,
            }
            url = f"https://{self.settings.mpx_host}:8091/api-studio/siem/tabular-lists/{value}/rows"
            async with session.post(
                url,
                json=query,
                headers=self.auth.headers,
                cookies=self.auth.cookies,
                ssl=False,
            ) as resp:
                if resp.status == 201:
                    data = await resp.json()
                    if data.get("Count", 0) > 0:
                        prog.update(1)
                        return {key: value}
        prog.update(1)
        return None

    async def get_changed(self, all_tables_list):
        async_session = ClientSession(
            cookies=self.auth.cookies, headers=self.auth.headers
        )
        prog = tqdm(
            total=len(all_tables_list), desc="Checking tables", leave=True, unit="req"
        )

        results = []
        batch_size = self.settings.max_threads_for_siem_api  # Размер батча

        # Обрабатываем батчами
        items = list(all_tables_list.items())
        for i in range(0, len(items), batch_size):
            batch = items[i : i + batch_size]
            tasks = [self._check_one(k, v, prog, async_session) for k, v in batch]

            batch_results = await asyncio.gather(*tasks, return_exceptions=True)

            for r in batch_results:
                if r and not isinstance(r, Exception):
                    results.append(r)

        prog.close()
        await async_session.close()
        return results

    def write_absence_report(self, kb_installed, known_tables) -> dict:
        """Пишет KB_struct_absent.json: чего из конфига нет в БЗ клиента.

        Отличается от KB_struct_uninstalled.json: там контент, который
        есть в базе, но не развёрнут; здесь — которого нет вовсе.
        """
        configs_dir = Path(self.settings.event_policies_file).parent
        try:
            with Path(self.settings.event_policies_file).open(
                "r", encoding="utf-8"
            ) as f:
                event_policies = json.load(f)
            with (configs_dir / "table_filters.json").open("r", encoding="utf-8") as f:
                table_filters = json.load(f)
        except (OSError, json.JSONDecodeError) as err:
            self.logger.warning(f"Сводка отсутствующего в БЗ не построена: {err}")
            return {}

        required_tables = [
            name
            for group, names in table_filters.items()
            if group != "comment"
            for name in names
        ]
        report = build_absence_report(
            kb_installed, event_policies, required_tables, known_tables
        )
        totals = report["totals"]
        if any(totals.values()):
            self.logger.warning(
                "В базе знаний клиента ОТСУТСТВУЮТ: пакетов экспертизы "
                f"{totals['packages']}, правил корреляции {totals['rules']}, "
                f"табличных списков {totals['table_lists']}. Это не «не "
                "установлено» — контента нет вовсе, требуется поставка"
            )
            for pack in report["packages"]:
                self.logger.warning(f"  нет пакета: {pack}")
        else:
            self.logger.info("Вся требуемая экспертиза присутствует в базе знаний")
        path = Path(self.settings.out_folder) / "KB_struct_absent.json"
        with path.open("w", encoding="utf-8") as f:
            json.dump(report, f, indent=4, ensure_ascii=False)
        return report

    def work(self):
        configs_dir = Path(self.settings.event_policies_file).parent
        tables_to_assets = {
            "List_Servers": "AssetGrid_Servers",
            "Sensitive_Users": "AssetGrid_Critical_Domain_Accounts",
            "Known_Windows_Accounts": "AssetGrid_AD_User",
            "Dismissed_Users": "AssetGrid_Fired_Users_Accounts",
            "Critical_Hosts_Manual": "Critical_Hosts",
            "UNIX_Hosts": "AssetGrid_UNIX_Hosts",
            "Service_Accounts_Manual": "Service_Accounts",
        }

        try:
            all_licenses = self.get_license_info()
            self.lic_info = {}

            for license in all_licenses:
                if (
                    license["product"] is not None
                    and "name" in license["product"].keys()
                ):
                    if license["product"]["name"] == "MaxPatrol 10":
                        self.logger.info(
                            "Нашел лицензию {} для клиента {}".format(
                                license["license"]["licenseFile"]["licenseNumber"],
                                license["license"]["licenseFile"]["general"]["account"][
                                    "name"
                                ],
                            )
                        )
                        self.lic_info = {
                            "licenseNumber": license["license"]["licenseFile"][
                                "licenseNumber"
                            ],
                            "clientName": license["license"]["licenseFile"]["general"][
                                "account"
                            ]["name"],
                        }

            with (Path(self.settings.out_folder) / "license_info.json").open(
                "w", encoding="utf-8"
            ) as f:
                f.write(json.dumps(self.lic_info, indent=4, ensure_ascii=False))

        except:
            self.logger.error(
                "Лицензия не активна или недостаточно прав для получения информации о лицензии."
            )

        self.logger.info("Получаем правила")

        all_tables = self.get_content_by_type("TabularList", 1000)
        current_conveyors = list(self.get_conveyors(all_tables))
        all_tables_list = self.get_original_item_ids(all_tables, None)
        table_statuses = self.get_deploy(all_tables, None)
        siem_ids = self.get_siems_from_core()

        self.logger.info(f"В сиеме есть конвейеры: {current_conveyors}")

        all_corrs = self.get_content_by_type("Correlation", 1000)["Rows"]

        self.logger.info("Восстанавливаем структуру пакетов экспертизы")

        catalog = configs_dir / "catalog.json"
        if catalog.is_file():
            exported = json.loads(catalog.read_text(encoding="utf-8"))
            self.package_by_id = exported["packages"]
            self.rule_names_by_id = exported.get("rule_names", {})
        expertise_dict = self.put_rules_to_packs(all_corrs)
        table_dict = self.put_rules_to_packs(all_tables["Rows"])

        combined_dict = self.merge_dicts(expertise_dict, table_dict)

        with (Path(self.settings.out_folder) / "KB_struct.json").open(
            "w", encoding="utf-8"
        ) as f:
            f.write(json.dumps(combined_dict, indent=4, ensure_ascii=False))

        # Чего из нашего конфига нет в БЗ клиента вообще
        self.write_absence_report(combined_dict, all_tables_list)

        uninstalled_content = {}
        for expert_pack in combined_dict.keys():
            temp_list = []
            for item in combined_dict[expert_pack]:
                if (
                    item["GeneralDeploymentStatus"] != "Installed"
                ):
                    temp_list.append(item["SystemName"])
            if temp_list != []:
                uninstalled_content[expert_pack] = temp_list

        with (Path(self.settings.out_folder) / "KB_struct_uninstalled.json").open(
            "w", encoding="utf-8"
        ) as f:
            json.dump(uninstalled_content, f, indent=4, ensure_ascii=False)

        with (configs_dir / "packages_names.json").open(
            "r", encoding="utf-8"
        ) as f_packs:
            packs_names = json.load(f_packs)

        with (configs_dir / "table_filters.json").open("r", encoding="utf-8") as f:
            table_filters = json.load(f)

        file_name = (
            datetime.now().strftime("%Y-%m-%d")
            + "-table_report-"
            + self.settings.mpx_host
            + ".xlsx"
        )

        report_file = str(Path(self.settings.out_folder) / file_name)

        changed = asyncio.run(self.get_changed(all_tables_list))

        changed_dict = {}
        for item in changed:
            changed_dict.update(item)

        missing = []
        for group, names in table_filters.items():
            for name in names:
                if name not in all_tables_list and group != "comment":
                    missing.append(name)

        categories = {group: [] for group in table_filters}
        for group, names in table_filters.items():
            if group != "comment":
                categories[group].extend(names)

        self.logger.info("Пошли спрашивать инциденты")

        inc_info = Inc_Checker(self.settings, self.logger, self.auth)

        closed_incidents = inc_info.get_info_about_inc()
        self.logger.info(
            "Пошли искать ручные инциденты среди {}".format(
                len(closed_incidents["incidents"])
            )
        )
        closed_manual = asyncio.run(inc_info.check_all_inc(closed_incidents))
        self.logger.info("Cправились найти ручные инцы {}".format(len(closed_manual)))
        workbook = xlsxwriter.Workbook(report_file, {"strings_to_formulas": False})

        green_format = workbook.add_format({"bg_color": "#73c021"})
        red_format = workbook.add_format({"bg_color": "#dc1319"})
        asset_format = workbook.add_format({"bg_color": "#23A455"})
        yellow_format = workbook.add_format({"bg_color": "#F0E40C"})
        # Отдельный цвет: элемента нет в БЗ, установить его нечем
        orange_format = workbook.add_format({"bg_color": "#F79646"})

        header_format = workbook.add_format(
            {"bold": True, "font_color": "white", "bg_color": "#4F81BD", "border": 1}
        )

        # cell_format = workbook.add_format({"border": 1})

        worksheet = workbook.add_worksheet("TOTAL_STATS")

        worksheet.write(1, 0, "Пакет экспертизы", header_format)
        worksheet.write(1, 1, "Имя табличного списка", header_format)
        if len(current_conveyors) > 1:
            worksheet.merge_range(0, 2, 0, 1 + len(current_conveyors), "Конвейеры", header_format)
        elif current_conveyors:
            worksheet.write(0, 2, "Конвейеры", header_format)
        worksheet.write(
            1, 2 + len(current_conveyors), "Изменялся вручную", header_format
        )
        worksheet.write(
            1,
            4 + len(current_conveyors),
            "Инциденты закрываются за неделю",
            header_format,
        )
        worksheet.write(
            1,
            5 + len(current_conveyors),
            "Используются ручные инциденты",
            header_format,
        )
        worksheet.write(
            1, 14 + 2 * len(current_conveyors), "Не установлены правила", header_format
        )
        worksheet.write(
            2,
            4 + len(current_conveyors),
            "YES" if closed_incidents and closed_incidents["totalItems"] > 0 else "NO",
            (
                green_format
                if closed_incidents and closed_incidents["totalItems"] > 0
                else red_format
            ),
        )
        worksheet.write(
            2,
            5 + len(current_conveyors),
            "YES" if closed_manual else "NO",
            green_format if closed_manual else red_format,
        )

        for row_idx, tbl_name in enumerate(
            [item for _, tables in categories.items() for item in tables], start=2
        ):
            # Списка может не быть в БЗ клиента вовсе — раньше здесь падал
            # KeyError и отчёт не создавался совсем
            statuses = table_statuses.get(tbl_name)
            if statuses is None:
                for i in range(len(current_conveyors)):
                    worksheet.write(
                        row_idx, 2 + i, LABELS[ABSENT_TABLE], orange_format
                    )
                continue
            for i in range(len(current_conveyors)):
                if current_conveyors[i] in statuses.keys():
                    if statuses[current_conveyors[i]] == "Installed":
                        worksheet.write(row_idx, 2 + i, "Installed", green_format)
                else:
                    worksheet.write(row_idx, 2 + i, "Not installed", red_format)

                if statuses == {}:
                    worksheet.write(
                        row_idx, 2 + len(current_conveyors), "-----", yellow_format
                    )

        current_conveyors = self.get_real_names_pipeline(current_conveyors)

        with (configs_dir / "table_mapping.json").open(
            "r", encoding="utf-8"
        ) as table_file:
            rules_to_tables = json.load(table_file)

        for row_idx, tbl_name in enumerate(
            [item for _, tables in categories.items() for item in tables], start=2
        ):
            state = "YES" if tbl_name in changed_dict else "NO"
            if state == "YES":
                for rule_name in rules_to_tables:
                    for table in rules_to_tables[rule_name]:
                        if tbl_name in table.keys():
                            table[tbl_name] = "Changed"

            for key in table_dict.keys():
                for tl_name in table_dict[key]:
                    if (
                        tl_name["SystemName"] == tbl_name
                        and tl_name["GeneralDeploymentStatus"] != "Installed"
                    ):
                        for rule_name in rules_to_tables:
                            for table in rules_to_tables[rule_name]:
                                if tbl_name in table.keys():
                                    table[tbl_name] = "Not Installed!!!"

            fmt = green_format if tbl_name in changed_dict else red_format

            for table_with_asset_double in tables_to_assets.keys():
                if tbl_name == table_with_asset_double:
                    for expert_pack in combined_dict.keys():
                        for item in combined_dict[expert_pack]:
                            if (
                                item["SystemName"] == tables_to_assets[tbl_name]
                                and current_conveyors
                                and item["GeneralDeploymentStatus"] == "Installed"
                            ):
                                curr_siem_id = self.ptkb_id_to_siem_id(
                                    current_conveyors[0], siem_ids
                                )
                                temp_tokens = self.get_tokens_for_tl(curr_siem_id)
                                curr_token = self.get_table_token(
                                    tables_to_assets[tbl_name], temp_tokens
                                )
                                if (
                                    self.get_assetgrid_info(curr_token, curr_siem_id)
                                    > 0
                                ):
                                    state = "Replaced by assetGrid"
                                    for rule_name in rules_to_tables:
                                        for table in rules_to_tables[rule_name]:
                                            if tbl_name in table.keys():
                                                table[tbl_name] = (
                                                    "Replaced by assetGrid"
                                                )
                                    fmt = asset_format

            worksheet.write(row_idx, 1, tbl_name, fmt)
            worksheet.write(
                row_idx,
                2 + len(current_conveyors),
                state,
                fmt,
            )

        if missing != []:
            worksheet.write(
                0,
                7 + len(current_conveyors),
                "Отсутствуют в базе знаний (поставить нечем)",
                header_format,
            )
            index = 2
            for miss in missing:
                worksheet.write(index, 7 + len(current_conveyors), miss, red_format)
                index += 1

        index = 3
        for key in categories.keys():
            if key != "comment":
                shift = len(categories[key])
                if shift > 1:
                    worksheet.merge_range(
                        "A{}:A{}".format(index, index + shift - 1),
                        self.localize_pack(key, packs_names),
                        header_format,
                    )
                else:
                    worksheet.write(
                        index - 1,
                        0,
                        self.localize_pack(key, packs_names),
                        header_format,
                    )
                index += shift

        top_triggered_rules = self.get_siems_info()

        for i in range(len(current_conveyors)):
            worksheet.write(1, 2 + i, current_conveyors[i], header_format)
            worksheet.write(
                1,
                9 + i * 2 + len(current_conveyors),
                current_conveyors[i],
                header_format,
            )
            worksheet.write(
                1,
                10 + i * 2 + len(current_conveyors),
                "Сработок в сутки",
                header_format,
            )
            for j in top_triggered_rules.keys():
                if current_conveyors[i] == j:
                    index = 2
                    for rule in top_triggered_rules[j]:
                        worksheet.write(
                            index, 9 + i * 2 + len(current_conveyors), rule["name"]
                        )
                        worksheet.write(
                            index, 10 + i * 2 + len(current_conveyors), rule["runCount"]
                        )
                        index += 1

        self.logger.info("Ищем неустановленные правила среди {}".format(len(all_corrs)))
        uninstalled_rules = [r for r in all_corrs if r["DeploymentStatuses"] == {}]
        self.logger.info("И нашли: {}".format(len(uninstalled_rules)))

        self.logger.info("Ищем форки правила среди {}".format(len(all_corrs)))
        forks = self.get_forks(all_corrs)

        for i in range(len(uninstalled_rules)):
            worksheet.write(
                2 + i,
                14 + 2 * len(current_conveyors),
                uninstalled_rules[i]["SystemName"],
            )
            worksheet.write(
                2 + i, 15 + 2 * len(current_conveyors), uninstalled_rules[i]["ObjectId"]
            )

        worksheet.autofit()
        workbook.close()
        self.logger.info(f"Отчёт успешно создан: {report_file}")

        for key, value in forks.items():
            original = self.get_formula_text(key[1])
            for val in value:
                forked = self.get_formula_text(val[1])
                self.diff_formulas_to_file(
                    original,
                    forked,
                    key[0] + " - " + key[2],
                    val[0] + " - " + val[2],
                    self.settings.mpx_host + "_" + key[0] + "_diff_" + val[0] + ".txt",
                )

        for replaced_table in tables_to_assets.keys():
            for rule_name in rules_to_tables:
                self.remove_first_if_both_exist(
                    rules_to_tables[rule_name],
                    tables_to_assets[replaced_table],
                    replaced_table,
                )

        with (self.settings.out_folder / "table_mapping_filled.json").open("w", encoding="utf-8") as f_out:
            f_out.write(json.dumps(rules_to_tables, indent=4))


# create_report()
if __name__ == "__main__":
    settings = Settings()
    logger = logging.getLogger("KB_Checker_Manual")
    auth = MPXAuthenticator(logger)
    auth.authenticate(settings)
    KB_Check = KB_Checker(settings, logger, auth)
    KB_Check.work()
