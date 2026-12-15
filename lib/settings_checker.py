import sys
import importlib.metadata
import logging
import re
import shutil
import time
from datetime import datetime, timedelta
from pathlib import Path
from typing import Literal, Optional, Union
from uuid import UUID

from pydantic import AliasChoices, Field, FilePath, SecretStr, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

base_params = {"cli_parse_args": True, "cli_prog_name": "python event_checker.py"}


class Settings(BaseSettings, **base_params):
    """
    Параметры запуска скрипта.
    Обязательные параметры для запуска:
    1. mpx_host
    2. Поля учетной записи, любой из трех вариантов:
        * personal_token - будет использоваться личный API токен (Bearer-токен)
        * login, password - будет использоваться учетная запись и cookies, а не Bearer-токен
        * login, password, mpx_secret - (устаревший метод начиная с 27.3) будет получен Bearer токен на основе секретов
                                        пользователя и MaxPatrol
        При указании всех 4 полей использоваться будет только personal_token, как наиболее правильный.
        Использование только login password хоть и реализовано, работает, но не рекомендуется.

    Параметры рекомендуется передавать через файл: `configs/.config.env`, так как при таком подходе парольно-кодовая
    информация не сохранится в логе запусков приложений ОС
    """

    logging_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = Field(
        default="INFO",
        description="Уровень логирования",
        validation_alias=AliasChoices("l", "logging", "logging_level"),
    )
    time_delta_hours: int = Field(
        default=168,
        validation_alias=AliasChoices("d", "time_delta_hours", "time_from_delta_hours"),
        description="Период анализа событий в часах. "
        "Дельта для расчета времени откуда начинать сбор",
    )
    reconnect_times: int = Field(
        default=5,
        description="Количество попыток переподключения при ошибках "
        "(интервал 5 сек)",
        ge=1,
        le=2166,
        validation_alias=AliasChoices("r", "reconnect_times"),
    )
    max_uuids_in_siem_query: int = Field(
        default=1000,
        description="Количество event_src.asset в фильтрах по событиям. "
        "Фактически пачками по сколько активов будут запрашивать данные по событиям.",
        ge=10,
        le=9999,
        validation_alias=AliasChoices("u", "max_uuids", "max_uuids_in_siem_query"),
    )
    siem_request_timeout: int = Field(
        default=600,
        validation_alias=AliasChoices("siem_request_timeout", "siem_timeout"),
        description="Сколько секунд ждать ответа SIEM на один запрос агрегации "
        "событий. По истечении окно запроса сужается вдвое и запрос повторяется",
        ge=30,
        le=7200,
    )
    max_threads_for_siem_api: int = Field(
        default=11,
        validation_alias=AliasChoices("t", "max_threads_for_siem_api", "max_threads"),
        description="Количество потоков при запросе данных из SIEM.",
        ge=1,
        le=100,
    )
    out_folder: Path = Field(
        default=Path("out"),
        validation_alias=AliasChoices("o", "out_folder", "out_dir"),
        description="Папка для результатов (абсолютный или относительный путь, "
        "в JSON используйте \\)",
    )
    clear_mode: Literal["full", "1-day", "2-day", "3-day", "not_clear"] = Field(
        default="full",
        validation_alias=AliasChoices("c", "clear", "clear_mode"),
        description="Подходит только для режима работы Assets_filters (так как остальные создают только один "
        "файл). Выбор режима очистки папки из out_folder. full - чистить всегда полностью, "
        "1-day - оставить вчерашнее, 2-day - оставить позавчерашние, 3-day - -//-, not_clear - "
        "не чистить отчеты, создать недостающие.",
    )
    mode: Literal[
        "Assets_filters",
        "ALL_events",
        "ALL_assets",
        "Dynamic_Groups_events",
        "Dynamic_Groups_assets",
        "Asset_IDs",
        "Only_KB",
    ] = Field(
        default="Assets_filters",
        description='Режим работы скрипта (см. раздел "Режимы работы")',
    )
    kb_mode: Literal["auto", "refresh", "offline"] = Field(
        default="refresh", description="Перед прогоном обновить БЗ (refresh), взять кеш (auto) или архив (offline)"
    )
    kb_file: Optional[FilePath] = Field(default=None, description="Архив .kb или .zip для offline")
    kb_only: bool = Field(default=False, description="Только подготовить конфиги без прогона")
    kb_verify_tls: bool = Field(default=True, description="Проверять сертификат при экспорте БЗ")
    kb_check_mode: bool = Field(
        default=True,
        validation_alias=AliasChoices("k", "kb_check", "kb_check_mode"),
        description="Добавление информации из knowledgebase, будут анализироваться ПАКи, "
        "их включенность и возможность работы для данного состояния источников. "
        "Для токена необходимо добавить разрешений на работу с KB",
    )
    pdql_assets: str = Field(
        default="select(@host, host.@id, host.@description, host.hostname, host.fqdn, "
        "compactunique(Host.endpoints<ipendpoint>.address) as addresses, host.@audittime) "
        "|join(select(host.@id, host.@ScanningInfo.Type, host.@ScanningInfo.Status) "
        "| filter(host.@ScanningInfo.Type = 'Audit') as Sc, Sc.host.@id = host.@id) "
        "| select(@host, host.@id as asset_id, host.@description, host.hostname, host.fqdn, addresses, "
        "host.@audittime, Sc.host.@ScanningInfo.Status)  "
        "| calc(TotalDays(now() - host.@AuditTime) as dur_audit)",
        description="PDQL-запрос для режимов с активами (кроме Assets_filters)",
        validation_alias=AliasChoices("pdql_assets", "pdql"),
    )
    event_policies: str = Field(
        default="w os Win (Ess|sysmon)",
        validation_alias=AliasChoices("e", "event_policies"),
        description="Регулярное выражение для политик сбора событий, для режимов работы, "
        "кроме Assets_filters",
    )
    mpx_group: Union[str, list[str]] = Field(
        default="-1",
        validation_alias=AliasChoices("g", "mpx_group"),
        description="Динамическая группа для запроса. Совместимо с режимами работы: "
        "ALL_events, ALL_assets. В остальных режимах игнорируется, так задается в "
        "управляющих файлах режима. На вход принимает значения UUID или '-1'",
    )
    dynamic_groups_file: FilePath = Field(
        default=Path("configs/dynamic_groups.txt"),
        description="Путь к файлу с UUID-ами динамических групп. Один UUID в одной строке. Для mode"
        " Dynamic_Groups_events и Dynamic_Groups_assets",
    )
    asset_ids_file: FilePath = Field(
        default=Path("configs/asset_ids.txt"),
        description="Путь к файлу с UUID-ами активов для проверки. Один UUID в одной строке. ",
    )
    event_policies_file: FilePath = Field(
        default=Path("configs/event_policies.json"),
        validation_alias=AliasChoices("p", "event_policies_file"),
        description="Путь к файлу с политиками событий",
    )
    asset_filters_file: FilePath = Field(
        default=Path("configs/assets_filters.json"),
        validation_alias=AliasChoices("a", "asset_filters_file"),
        description="Путь к файлу с запросами к активам и описанием какие политики для этих активов надо проверить",
    )
    bad_asset_file: FilePath = Field(
        default=Path("configs/bad_asset_file.json"),
        validation_alias=AliasChoices("b", "bad_asset_file"),
        description="Путь к файлу с запросами к активам, являющимися некорректными",
    )
    mpx_host: str = Field(
        default="", description="FQDN MaxPatrol", validation_alias=AliasChoices("mpx_host", "host")
    )
    personal_token: Optional[SecretStr] = Field(
        default=None,
        validation_alias=AliasChoices("personal_token", "mc_token", "mc"),
        description="Личный токен для аутентификации в API. Лучший вариант для использования скрипта. "
        'Инструкция по получению: 1. Слева в переключении между продуктами нажмите "Management and Configuration" '
        'ИЛИ справа нажмите на значок профиля, а далее "Профиль"; 2. Слева внизу нажмите на значок '
        'профиля; 3. Токены доступа; 4. Справа вверху "Создать"; 5. Заполните "Имя", в привилегиях '
        'можно оставить только MaxPatrol 10 (MaxPatrol SIEM, MaxPatrol VM); 6. Нажмите "Создать"; '
        "7. Скопируйте токен и вставьте в файл конфигурации скрипта.",
    )
    login: Optional[str] = Field(
        default=None, description="Логин учетной записи в MaxPatrol"
    )
    password: Optional[SecretStr] = Field(
        default=None, description="Пароль учетной записи в MaxPatrol"
    )
    mpx_secret: Optional[SecretStr] = Field(
        default=None,
        validation_alias=AliasChoices("mpx_secret", "client_secret"),
        description="Секрет MaxPatrol, получаемый согласно "
        "https://doc.ptsecurity.com/ru-RU/projects/mp10/27.2/help/4598558347"
        " устаревший параметр, начиная с 27.3",
    )
    check_privileges: bool = Field(
        default=True,
        validation_alias=AliasChoices("privileges", "check_privileges"),
        description="Будет ли выполнена проверка привилегий после первичной аутентификации.",
    )
    proxy_host: Optional[str] = Field(default=None, description="Адрес proxy")
    proxy_user: Optional[str] = Field(default=None, description="Логин proxy")
    proxy_password: Optional[SecretStr] = Field(
        default=None, description="Пароль proxy"
    )
    proxy_port: Optional[int] = Field(default=None, description="Порт proxy")
    dl_mode: bool = False
    dl_table: str = ""
    datalake_chunk_size: int = 10000
    telemetry: Literal["no", "small", "all"] = Field(
        default="no",
        description="Уровень жадности телеметрии",
    )
    audit_hack: bool = Field(
        default=False, description="Если у вас применен скрипт siem_scans.py на MP 10"
    )
    debug_dump: bool = Field(
        default=False,
        description="Сохранять редактированные тела HTTP-обменов в debug/{run_id}/ "
        "(для передачи в диагностическом бандле)",
    )
    record_fixtures: bool = Field(
        default=False,
        description="Записывать ответы API в fixtures/{run_id}/ для offline-регрессии. "
        "Включите при снятии золотого эталона (первый прогон на стенде)",
    )
    dump_queries: bool = Field(
        default=False,
        description="Выводить план предстоящих запросов (PDQL фильтра, применимые "
        "политики и тексты их запросов) в журнал и в out/query_fixtures.json",
    )
    model_config = SettingsConfigDict(
        env_file=Path("configs/.config.env"), extra="allow", hide_input_in_errors=True
    )

    @model_validator(mode="after")
    def validate_secrets(self):
        if (self.kb_mode == "offline") != (self.kb_file is not None):
            raise ValueError("Для kb_mode=offline укажите kb_file. В других режимах уберите kb_file.")
        if self.kb_only and self.kb_mode == "offline":
            return self
        if not self.mpx_host.strip():
            raise ValueError("Для подключения заполните HOST")
        if self.kb_file and self.kb_file.resolve().is_relative_to(self.out_folder.resolve()):
            raise ValueError("Перенесите архив БЗ за пределы очищаемой папки отчётов")
        if self.personal_token:
            self.login = None
            self.password = None
            self.mpx_secret = None
        elif self.mpx_secret and self.login and self.password:
            pass
        elif self.login and self.password:
            pass
        else:
            raise ValueError(
                "Негодник, нука, иди сюда, нехороший человек, а? "
                "Сдуру решил скрипт без чтения ридми запустить? Плут непутёвый, ну? "
                "Ну, иди сюда, попробуй его запустить — он тебя сам запустит, балбес, умник, "
                "да сколько можно! "
                "Иди, несмышлёныш, читай ридми и вноси креды в .config.env!"
            )
            # raise ValueError("Ошибка заполнения параметров. "
            #                  "personal_token ИЛИ login, password ИЛИ login, password, mpx_secret "
            #                  "должны быть заполнены. Прочитайте описание скрипта.")
        return self

    @model_validator(mode="after")
    def valid_group_and_folder_prepare(self):
        if self.kb_only:
            return self
        if getattr(sys, "frozen", False) and self.dl_mode:
            raise ValueError("Автономная сборка работает с MaxPatrol SIEM. Отключите dl_mode.")
        if not check_group_id(self.mpx_group, "in configs/.config.env mpx_group"):
            sys.exit(1)
        logging.basicConfig(level=self.logging_level)
        logger = logging.getLogger("MaxPatrolEventsMonitor")
        if self.mode == "Assets_filters" and self.clear_mode != "full":
            if not self.out_folder.exists():
                self.out_folder.mkdir()
            elif self.clear_mode == "not_clear":
                pass
            else:
                min_date = datetime.now() - timedelta(days=int(self.clear_mode[0]))
                logger.info(
                    f"Preparing folder {self.out_folder.absolute()}. Delete all reports older then {min_date}"
                )
                for file_path in self.out_folder.iterdir():
                    create_date = datetime.fromtimestamp(file_path.stat().st_ctime)
                    # TODO. Если мы хотим делать статистику за время, то эти файлы наоборот надо оставлять
                    #  elif file_path.name.find(f"{self.mpx_host}_stat.json") != -1:
                    if create_date < min_date:
                        if file_path.is_dir() and not folder_prepare(
                            file_path, self.reconnect_times, logger, False
                        ):
                            sys.exit(1)
                        elif file_path.is_file():
                            file_unlink(file_path, self.reconnect_times)
                    elif file_path.name == "diffs":
                        pass
                    elif (
                        file_path.is_dir()
                        and not (file_path / "!asset_dict.json").exists()
                        and not folder_prepare(
                            file_path, self.reconnect_times, logger, False
                        )
                    ):
                        sys.exit(1)
                logger.info("Check that all xlsx files have folder with stat info")
                for excel_report in self.out_folder.glob("*.xlsx"):
                    create_find = re.search(
                        ("^\\d{4}-\\d{2}-\\d{2}-(.*)-" + f"{self.mpx_host}\\.xlsx"),
                        excel_report.name,
                    )
                    if create_find and create_find.group(1) != "table_report":
                        stat_folder = self.out_folder / create_find.group(1)
                        if not stat_folder.exists() or not stat_folder.is_dir():
                            file_unlink(excel_report, self.reconnect_times)
                    elif re.search(
                        (
                            "^!\\d{4}-\\d{2}-\\d{2}-final_stat-"
                            + f"{self.mpx_host}\\.xlsx"
                        ),
                        excel_report.name,
                    ) and excel_report.name[1:11] == str(datetime.now().date()):
                        logger.info(
                            f"The file {excel_report} will be deleted because the script will create the new one"
                        )
                        file_unlink(excel_report, self.reconnect_times)
        else:
            if not folder_prepare(self.out_folder, self.reconnect_times, logger):
                sys.exit(1)
        if self.dl_mode:
            if not self.dl_table:
                logger.error("dl_mode enabled but no dl_table. dl_mode disable.")
                self.dl_mode = False
            dl_libs = ["loguru", "datalake_client", "pandas"]
            installed_dl_libs = []
            for package in importlib.metadata.distributions():
                if (
                    package.metadata["Name"] in dl_libs
                    and package.metadata["Version"] != "0.0.0"
                ):
                    installed_dl_libs.append(package.metadata["Name"])
            if len(installed_dl_libs) != len(dl_libs):
                logger.error(
                    f"Not all dl_libs installed. Libs to install: {dl_libs}. dl_mode disable."
                )
                self.dl_mode = False
            dl_attrs = [
                "datalake_username",
                "datalake_password",
                "datalake_api_endpoint",
                "datalake_trino_host",
                "datalake_auth_method",
            ]
            dl_settings = {}
            for extra_name, extra_value in self.__pydantic_extra__.items():
                if extra_name.startswith("datalake_") and extra_name in dl_attrs:
                    dl_attrs.remove(extra_name)
                    dl_settings[extra_name[9:]] = extra_value
            if dl_attrs:
                logger.error(
                    f"Not all dl_attrs wrote in .config.env. Absent dl_attr: {dl_attrs}. dl_mode disable."
                )
                self.dl_mode = False
            if self.dl_mode:
                from datalake_client import DatalakeClient, DatalakeSettings

                # просто нагло ломимся в озеро, чтобы проверить что нет ошибок
                try:
                    DatalakeClient(
                        DatalakeSettings(
                            upload_chunk_size=self.datalake_chunk_size, **dl_settings
                        )
                    )
                except Exception as Err:
                    logger.error(
                        f"DataLake client can't authenticate to lake with Error: {Err}."
                    )
                    logger.error("Exiting. Check DataLake settings in '.config.env'")
                    sys.exit(1)
                logger.info("DataLake client successfully authenticated")
        return self


def check_group_id(group_id, where, logger: Optional[logging.Logger] = None):
    if group_id != "-1":
        try:
            UUID(group_id, version=4)
            return True
        except ValueError:
            if not logger:
                logging.basicConfig(level=10)
                logger = logging.getLogger("MaxPatrolEventsMonitor")
            logger.error(f"{group_id} not a UUID, check {where}")
            return False
    else:
        return True


def folder_prepare(
    folder_path: Path,
    max_retries: int,
    logger: logging.Logger,
    need_create: bool = True,
):
    # logger = logging.getLogger("MaxPatrolEventsMonitor")
    for retry_num in range(max_retries):
        try:
            if folder_path.exists():
                shutil.rmtree(folder_path)
            if need_create:
                logger.info(f"Create folder: {folder_path.absolute()}")
                # parents=True: веб-прогоны используют вложенные out/web-<ts>
                folder_path.mkdir(parents=True, exist_ok=True)
            return True
        except PermissionError as Err:
            logger.error(
                f'Error while "{str(folder_path.absolute())} " clear. Try number {retry_num + 1} of {max_retries} tries'
            )
            logger.error(f"Error: {Err}.")
            logger.error("Close file in 10 seconds")
            if retry_num != max_retries - 1:
                time.sleep(10)
    logger.error(f"Can't clear folder {folder_path}")
    return False


def file_unlink(file: Path, max_retries: int):
    logger = logging.getLogger("MaxPatrolEventsMonitor")
    for retry_num in range(max_retries):
        try:
            file.unlink()
            return True
        except PermissionError as Err:
            logger.error(
                f'Error while "{str(file.absolute())} " clear. Try number {retry_num + 1} of {max_retries} tries'
            )
            logger.error(f"Error: {Err}.")
            logger.error("Close file in 10 seconds")
            if retry_num != max_retries - 1:
                time.sleep(10)
    raise PermissionError(f"Finally can't clear folder {file}")


def test():
    import sys

    argv = sys.argv
    try:
        sys.argv = ["event_checker.py", "--help"]
        Settings()
    except SystemExit as e:
        print(e)
    try:
        sys.argv = argv
        my_set = Settings()
        print(my_set.model_dump_json(indent=4))

    except Exception as Err:
        print(Err)


if __name__ == "__main__":
    test()
