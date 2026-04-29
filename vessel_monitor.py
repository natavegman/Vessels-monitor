#!/usr/bin/env python3
"""
Vessel Monitor with Equasis Enrichment & Notion Sync
Адаптировано под структуру баз Vessels-PersianGulf и Companies
"""

from __future__ import annotations

import csv
import json
import logging
import os
import random
import shutil
import subprocess
import tempfile
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

import requests
import yaml
from dotenv import load_dotenv
from notion_client import Client

_SCRIPT_DIR = Path(__file__).resolve().parent
# .env рядом со скриптом (приоритет); при необходимости можно переопределить из окружения процесса
load_dotenv(_SCRIPT_DIR / ".env")

# Секреты и ID баз — из окружения (в т.ч. после load_dotenv)
API_KEY = os.getenv("DATALASTIC_API_KEY")
NOTION_TOKEN = os.getenv("NOTION_TOKEN")
VESSEL_DB_ID = os.getenv("NOTION_VESSEL_DB_ID")
COMPANIES_DB_ID = os.getenv("NOTION_COMPANIES_DB_ID")
# API 2025-09+: при необходимости задайте явно; иначе берётся первый data_source из databases.retrieve
VESSEL_DATA_SOURCE_ID_ENV = (os.getenv("NOTION_VESSEL_DATA_SOURCE_ID") or "").strip() or None
COMPANIES_DATA_SOURCE_ID_ENV = (os.getenv("NOTION_COMPANIES_DATA_SOURCE_ID") or "").strip() or None

CFG: Optional["AppConfig"] = None


@dataclass(frozen=True)
class AppConfig:
    vessel_find_enabled: bool
    datalastic_base_url: str
    datalastic_request_timeout: int
    datalastic_sleep_between_filter_requests: float
    datalastic_rate_limit_max_retries: int
    datalastic_rate_limit_initial_delay: float
    inradius_enabled: bool
    inradius_base_url: str
    inradius_sleep_between_queries: float
    inradius_queries: List[Dict[str, Any]]
    inradius_vessel_type: Optional[Dict[str, Any]]
    filter_by_destination_keywords: bool
    match_destination_fields: List[str]
    use_live_vessel_for_destination: bool
    datalastic_vessel_live_url: str
    live_vessel_max_imos: int
    live_vessel_sleep_seconds: float
    destination_keywords: List[str]
    vessel_filters: List[Dict[str, Any]]
    equasis_enabled: bool
    equasis_batch_timeout: Optional[int]
    equasis_chunk_size: int
    equasis_sleep_between_chunks: float
    equasis_sleep_jitter_seconds: float
    equasis_cli_path: str
    equasis_cli_mode: str
    equasis_reuse_previous_json: bool
    log_file: str
    output_json: str
    output_csv: str
    notion_sleep: float
    company_name_property: str
    prop_name: str
    prop_imo: str
    prop_region: str
    prop_ship_type: str
    prop_ship_subtype: str
    prop_year_built: str
    prop_flag: str
    prop_company: str
    prop_comm_mgr: str
    prop_ism_mgr: str
    prop_reg_owner: str
    prop_description: str
    prop_last_updated: str
    notion_equasis_full_dump: bool
    notion_description_max_chars: int


def _resolve_path(base_dir: Path, value: str) -> str:
    p = Path(value)
    if p.is_absolute():
        return str(p)
    return str((base_dir / p).resolve())


def load_config(path: str) -> AppConfig:
    config_path = Path(path).expanduser().resolve()
    if not config_path.is_file():
        raise FileNotFoundError(f"Файл конфигурации не найден: {config_path}")
    base_dir = config_path.parent
    with open(config_path, encoding="utf-8") as f:
        raw = yaml.safe_load(f)
    if not isinstance(raw, dict):
        raise ValueError("config.yaml: в корне ожидается объект (mapping)")

    d = raw.get("datalastic") or {}
    e = raw.get("equasis") or {}
    o = raw.get("outputs") or {}
    n = raw.get("notion") or {}
    np = raw.get("notion_properties") or {}

    def req(section: dict, key: str, label: str):
        if key not in section:
            raise KeyError(f"config.yaml: в секции {label!r} отсутствует ключ {key!r}")
        return section[key]

    def equasis_cli_resolved() -> str:
        cli = str(e.get("cli_path", "equasis")).strip() or "equasis"
        p = Path(cli).expanduser()
        if p.is_absolute() and p.is_file():
            return str(p.resolve())
        rel = base_dir / cli
        if rel.is_file():
            return str(rel.resolve())
        return cli

    inradius = d.get("inradius") or {}
    inradius_vt = inradius.get("vessel_types")
    inradius_vessel_type: Optional[Dict[str, Any]]
    if isinstance(inradius_vt, dict) and inradius_vt:
        inradius_vessel_type = dict(inradius_vt)
    else:
        inradius_vessel_type = None

    equasis_bt = int(req(e, "batch_timeout_seconds", "equasis"))
    equasis_batch_timeout: Optional[int] = None if equasis_bt <= 0 else equasis_bt

    return AppConfig(
        vessel_find_enabled=bool(d.get("vessel_find_enabled", True)),
        datalastic_base_url=str(req(d, "base_url", "datalastic")),
        datalastic_request_timeout=int(req(d, "request_timeout_seconds", "datalastic")),
        datalastic_sleep_between_filter_requests=float(
            d.get("sleep_between_filter_requests_seconds", 2.0)
        ),
        datalastic_rate_limit_max_retries=int(d.get("rate_limit_max_retries", 4)),
        datalastic_rate_limit_initial_delay=float(d.get("rate_limit_initial_delay_seconds", 3.0)),
        filter_by_destination_keywords=bool(d.get("filter_by_destination_keywords", True)),
        match_destination_fields=list(
            d.get("match_destination_fields", ["destination"])
        ),
        use_live_vessel_for_destination=bool(d.get("use_live_vessel_for_destination", False)),
        datalastic_vessel_live_url=str(
            d.get(
                "vessel_live_base_url",
                "https://api.datalastic.com/api/v0/vessel",
            )
        ),
        live_vessel_max_imos=int(d.get("live_vessel_max_imos", 300)),
        live_vessel_sleep_seconds=float(d.get("live_vessel_sleep_seconds", 0.25)),
        inradius_enabled=bool(inradius.get("enabled", False)),
        inradius_base_url=str(
            inradius.get(
                "base_url",
                "https://api.datalastic.com/api/v0/vessel_inradius",
            )
        ),
        inradius_sleep_between_queries=float(
            inradius.get("sleep_between_queries_seconds", 2.0)
        ),
        inradius_queries=list(inradius.get("queries") or []),
        inradius_vessel_type=inradius_vessel_type,
        destination_keywords=list(req(d, "destination_keywords", "datalastic")),
        vessel_filters=list(d.get("vessel_filters") or []),
        equasis_enabled=bool(e.get("enabled", True)),
        equasis_batch_timeout=equasis_batch_timeout,
        equasis_chunk_size=int(e.get("chunk_size", 1)),
        equasis_sleep_between_chunks=float(e.get("sleep_between_chunks_seconds", 120.0)),
        equasis_sleep_jitter_seconds=float(e.get("sleep_jitter_seconds", 60.0)),
        equasis_cli_path=equasis_cli_resolved(),
        equasis_cli_mode=str(e.get("cli_mode", "vessel")).strip().lower() or "vessel",
        equasis_reuse_previous_json=bool(e.get("reuse_previous_json", True)),
        log_file=_resolve_path(base_dir, str(req(o, "log_file", "outputs"))),
        output_json=_resolve_path(base_dir, str(req(o, "json_file", "outputs"))),
        output_csv=_resolve_path(base_dir, str(req(o, "csv_file", "outputs"))),
        notion_sleep=float(req(n, "sleep_seconds", "notion")),
        company_name_property=str(req(n, "company_name_property", "notion")),
        prop_name=str(req(np, "name", "notion_properties")),
        prop_imo=str(req(np, "imo", "notion_properties")),
        prop_region=str(req(np, "region", "notion_properties")),
        prop_ship_type=str(req(np, "ship_type", "notion_properties")),
        prop_ship_subtype=str(req(np, "ship_subtype", "notion_properties")),
        prop_year_built=str(req(np, "year_built", "notion_properties")),
        prop_flag=str(req(np, "flag", "notion_properties")),
        prop_company=str(req(np, "company", "notion_properties")),
        prop_comm_mgr=str(req(np, "commercial_manager", "notion_properties")),
        prop_ism_mgr=str(req(np, "ism_manager", "notion_properties")),
        prop_reg_owner=str(req(np, "registered_owner", "notion_properties")),
        prop_description=str(req(np, "description", "notion_properties")),
        prop_last_updated=str(req(np, "last_updated", "notion_properties")),
        notion_equasis_full_dump=bool(n.get("equasis_full_dump_in_description", True)),
        notion_description_max_chars=int(n.get("description_max_chars", 100_000)),
    )


def get_cfg() -> AppConfig:
    if CFG is None:
        raise RuntimeError("Конфигурация не загружена (вызовите load_config из main)")
    return CFG


def setup_logging(log_file: str) -> None:
    root = logging.getLogger()
    root.handlers.clear()
    root.setLevel(logging.INFO)
    fmt = logging.Formatter("%(asctime)s - %(levelname)s - %(message)s")
    fh = logging.FileHandler(log_file, encoding="utf-8")
    fh.setFormatter(fmt)
    sh = logging.StreamHandler()
    sh.setFormatter(fmt)
    root.addHandler(fh)
    root.addHandler(sh)


def _log_datalastic_error(exc: requests.RequestException) -> None:
    """Логирует ошибку запроса без URL (в query может быть api-key)."""
    resp = getattr(exc, "response", None)
    if resp is not None:
        body = (resp.text or "")[:500]
        logging.error("Datalastic HTTP %s: %s", resp.status_code, body)
    else:
        logging.error("Datalastic: %s", type(exc).__name__)


# ========== Слой 1: Datalastic ==========
_RATE_LIMIT_STATUS = frozenset({402, 429})


def _imo_str_from_vessel(vessel: Dict[str, Any]) -> Optional[str]:
    imo = vessel.get("imo")
    if imo is None:
        return None
    s = str(int(imo)) if isinstance(imo, (int, float)) else str(imo).strip()
    return s or None


def _text_for_keyword_match(parts: Dict[str, Any], fields: List[str]) -> str:
    """Склеивает поля записи в одну строку для поиска подстрок (без регистра снаружи)."""
    chunks: List[str] = []
    for f in fields:
        v = parts.get(f)
        if v is not None and v != "":
            chunks.append(str(v))
    return " ".join(chunks)


def _live_vessel_destination_blob(session: requests.Session, cfg: AppConfig, imo: str) -> str:
    """Текущее AIS-назначение и смежные поля с эндпоинта live /vessel."""
    r = session.get(
        cfg.datalastic_vessel_live_url,
        params={"api-key": API_KEY, "imo": imo},
        timeout=cfg.datalastic_request_timeout,
    )
    r.raise_for_status()
    j = r.json()
    data = j.get("data")
    if isinstance(data, list):
        data = data[0] if data else {}
    if not isinstance(data, dict):
        data = {}
    # Поля из live AIS (имена по документации Datalastic; лишние ключи игнорируются)
    live_fields = [
        "destination",
        "eta_unlocode",
        "dep_unlocode",
        "atd_unlocode",
        "name",
    ]
    return _text_for_keyword_match(data, live_fields)


def _append_imos_from_vessel_find(
    vessels_raw: object,
    cfg: AppConfig,
    session: requests.Session,
    all_imos: List[str],
    filter_params: Dict[str, Any],
) -> None:
    """Отбирает IMO из ответа vessel_find с учётом режима фильтра по назначению."""
    if not vessels_raw:
        logging.info("По фильтру %s суда не найдены", filter_params)
        return
    vessels = vessels_raw if isinstance(vessels_raw, list) else [vessels_raw]
    n_raw = len(vessels)
    logging.info("По фильтру %s получено записей от API: %s", filter_params, n_raw)

    if not cfg.filter_by_destination_keywords:
        for vessel in vessels:
            imo_str = _imo_str_from_vessel(vessel)
            if imo_str:
                all_imos.append(imo_str)
        return

    if cfg.use_live_vessel_for_destination:
        candidates: List[str] = []
        for vessel in vessels:
            imo_str = _imo_str_from_vessel(vessel)
            if imo_str:
                candidates.append(imo_str)
        candidates = list(dict.fromkeys(candidates))[: cfg.live_vessel_max_imos]
        logging.info(
            "Фильтр по AIS-назначению через %s (до %s IMO)",
            cfg.datalastic_vessel_live_url,
            len(candidates),
        )
        for i, imo_str in enumerate(candidates):
            if i > 0:
                time.sleep(cfg.live_vessel_sleep_seconds)
            try:
                blob = _live_vessel_destination_blob(session, cfg, imo_str)
                if any(kw.upper() in blob.upper() for kw in cfg.destination_keywords):
                    all_imos.append(imo_str)
                    logging.debug("IMO %s — совпадение по назначению (live): %s", imo_str, blob[:120])
            except requests.RequestException as e:
                _log_datalastic_error(e)
        return

    added = 0
    for vessel in vessels:
        imo_str = _imo_str_from_vessel(vessel)
        if not imo_str:
            continue
        blob = _text_for_keyword_match(vessel, cfg.match_destination_fields)
        if any(kw.upper() in blob.upper() for kw in cfg.destination_keywords):
            all_imos.append(imo_str)
            added += 1
            logging.debug("IMO %s — назначение (статика): %s", imo_str, blob[:120])
    if added == 0 and n_raw > 0:
        logging.warning(
            "По фильтру %s ни одно судно не прошло отбор по ключевым словам назначения. "
            "Ответ vessel_find обычно без AIS-поля destination — установите в config.yaml "
            "filter_by_destination_keywords: false (взять все IMO с первой страницы) или "
            "use_live_vessel_for_destination: true (запрос live /vessel на каждое IMO, расход кредитов).",
            filter_params,
        )


def _datalastic_get_json_with_retries(
    session: requests.Session,
    url: str,
    params: Dict[str, Any],
    cfg: AppConfig,
) -> Optional[dict]:
    """GET JSON с повтором при 402/429."""
    max_attempts = cfg.datalastic_rate_limit_max_retries + 1
    attempt = 0
    while attempt < max_attempts:
        try:
            response = session.get(
                url,
                params=params,
                timeout=cfg.datalastic_request_timeout,
            )
            if response.status_code in _RATE_LIMIT_STATUS:
                if attempt + 1 < max_attempts:
                    delay = cfg.datalastic_rate_limit_initial_delay * (2**attempt)
                    logging.warning(
                        "Datalastic: лимит (HTTP %s), ожидание %.1f с перед повтором (%s/%s)",
                        response.status_code,
                        delay,
                        attempt + 1,
                        max_attempts,
                    )
                    time.sleep(delay)
                    attempt += 1
                    continue
                snippet = (response.text or "")[:500]
                logging.error(
                    "Datalastic: лимит после %s попыток. Ответ: %s. "
                    "Проверьте квоту; при burst-лимите увеличьте паузы в config.yaml.",
                    max_attempts,
                    snippet,
                )
                return None
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            _log_datalastic_error(e)
            return None
    return None


def _fetch_inradius_pages(
    session: requests.Session,
    cfg: AppConfig,
    params_base: Dict[str, Any],
) -> List[Dict[str, Any]]:
    """Собирает все страницы vessel_inradius (meta.next)."""
    vessels: List[Dict[str, Any]] = []
    next_token: Optional[str] = None
    while True:
        params = dict(params_base)
        if next_token:
            params["next"] = next_token
        data = _datalastic_get_json_with_retries(
            session, cfg.inradius_base_url, params, cfg
        )
        if not isinstance(data, dict):
            break
        chunk = data.get("data", [])
        if not chunk:
            break
        if not isinstance(chunk, list):
            chunk = [chunk]
        vessels.extend(chunk)
        meta = data.get("meta") or {}
        next_token = meta.get("next")
        if not next_token:
            break
    return vessels


def fetch_imos_from_inradius(
    session: requests.Session,
    cfg: AppConfig,
    all_imos: List[str],
) -> None:
    """Суда в радиусе от портов (UN/LOCODE) — vessel_inradius."""
    for idx, q in enumerate(cfg.inradius_queries):
        if idx > 0 and cfg.inradius_sleep_between_queries > 0:
            time.sleep(cfg.inradius_sleep_between_queries)
        label = str(q.get("label") or q.get("port_unlocode") or "?")
        port = q.get("port_unlocode")
        radius = q.get("radius")
        if not port or radius is None:
            logging.warning("Пропуск зоны inradius без port_unlocode/radius: %s", q)
            continue
        params_base: Dict[str, Any] = {
            "api-key": API_KEY,
            "port_unlocode": str(port).strip(),
            "radius": int(radius),
        }
        if cfg.inradius_vessel_type:
            params_base.update(cfg.inradius_vessel_type)
        logging.info(
            "Datalastic vessel_inradius: %s (UN/LOCODE=%s, radius=%s NM)",
            label,
            port,
            radius,
        )
        vessels = _fetch_inradius_pages(session, cfg, params_base)
        if not vessels:
            logging.info("  зона %s: судов нет", label)
            continue
        logging.info("  зона %s: получено записей: %s", label, len(vessels))
        _append_imos_from_vessel_find(
            vessels,
            cfg,
            session,
            all_imos,
            {"inradius": label, "port_unlocode": port},
        )


def fetch_vessels_from_datalastic() -> List[str]:
    """Получает IMO: vessel_find и/или vessel_inradius по конфигу."""
    cfg = get_cfg()
    all_imos: List[str] = []
    if not cfg.vessel_find_enabled and not cfg.inradius_enabled:
        logging.error(
            "В config.yaml включите datalastic.vessel_find_enabled и/или datalastic.inradius.enabled"
        )
        return []
    with requests.Session() as session:
        if cfg.vessel_find_enabled:
            if not cfg.vessel_filters:
                logging.warning("vessel_find_enabled, но vessel_filters пуст — пропуск vessel_find")
            else:
                for idx, filter_params in enumerate(cfg.vessel_filters):
                    if idx > 0 and cfg.datalastic_sleep_between_filter_requests > 0:
                        time.sleep(cfg.datalastic_sleep_between_filter_requests)
                    params = {"api-key": API_KEY, **filter_params}
                    logging.info("Запрос к Datalastic vessel_find: %s", filter_params)
                    data = _datalastic_get_json_with_retries(
                        session, cfg.datalastic_base_url, params, cfg
                    )
                    if not isinstance(data, dict):
                        continue
                    vessels = data.get("data", [])
                    _append_imos_from_vessel_find(
                        vessels, cfg, session, all_imos, filter_params
                    )
        if cfg.inradius_enabled:
            if not cfg.inradius_queries:
                logging.warning("inradius.enabled, но queries пуст — пропуск vessel_inradius")
            else:
                fetch_imos_from_inradius(session, cfg, all_imos)
    return list(dict.fromkeys(all_imos))


# ========== Слой 2: Equasis ==========
def _equasis_stub_record(imo: str) -> Dict[str, Any]:
    """Минимальные поля, если Equasis отключён или данных нет."""
    return {
        "imo": imo,
        "name": "N/A",
        "technical_manager": "N/A",
        "registered_owner": "N/A",
        "commercial_manager": "N/A",
        "classification_society": "N/A",
        "flag": "N/A",
        "year_built": "N/A",
        "vessel_type": "N/A",
        "inspections": [],
        "_stub": True,
    }


def _merge_equasis_record(info: Any, imo_key: str) -> Dict[str, Any]:
    """Все ключи из ответа Equasis сохраняются; для Notion дублируем type → vessel_type при необходимости."""
    if not isinstance(info, dict):
        return {"imo": imo_key, "_equasis_parse_error": str(info)}
    row: Dict[str, Any] = dict(info)
    row["imo"] = imo_key
    vt = row.get("vessel_type")
    if vt in (None, "", "N/A") and row.get("type") is not None:
        row["vessel_type"] = row.get("type")
    insp = row.get("inspections")
    if insp is not None and not isinstance(insp, list):
        row["inspections"] = [insp]
    return row


def _pick_ship_name(data: Dict[str, Any]) -> str:
    for key in ("name", "ship_name", "vessel_name", "shipname"):
        v = data.get(key)
        if v is not None and str(v).strip() and str(v).strip() != "N/A":
            return str(v).strip()
    return "Unknown"


def _format_equasis_value(value: Any) -> str:
    if isinstance(value, (dict, list)):
        try:
            return json.dumps(value, ensure_ascii=False, indent=2)
        except TypeError:
            return repr(value)
    return str(value)


def _full_equasis_dump_text(data: Dict[str, Any]) -> str:
    """Текстовый дамп всех полей Equasis для поля Description в Notion."""
    lines: List[str] = []
    for key in sorted(data.keys()):
        lines.append(f"{key}: {_format_equasis_value(data[key])}")
    return "\n".join(lines)


def _notion_rich_text_chunks(text: str, chunk_size: int = 1900) -> List[Dict[str, Any]]:
    """Notion ограничивает ~2000 символов на один text-фрагмент."""
    if not text:
        return [{"text": {"content": "—"}}]
    return [{"text": {"content": text[i : i + chunk_size]}} for i in range(0, len(text), chunk_size)]


def _flatten_equasis_cli_vessel_data(vessel_data: Dict[str, Any], imo: str) -> Dict[str, Any]:
    """Данные из equasis-cli (структура vessel_data) → плоские поля для Notion + исходное дерево."""
    row: Dict[str, Any] = dict(vessel_data)
    row["imo"] = imo
    bi = vessel_data.get("basic_info") if isinstance(vessel_data.get("basic_info"), dict) else {}
    row["name"] = bi.get("name", "N/A")
    row["flag"] = bi.get("flag", "N/A")
    row["year_built"] = bi.get("year_built", "N/A")
    vt = bi.get("vessel_type") or bi.get("type")
    row["vessel_type"] = vt if vt not in (None, "") else "N/A"
    row["type"] = row["vessel_type"]
    for corp in vessel_data.get("management") or []:
        if not isinstance(corp, dict):
            continue
        role = (corp.get("role") or "").lower()
        name = (corp.get("name") or "").strip()
        if not name:
            continue
        if any(x in role for x in ("technical", "ism", "ship manager")):
            row.setdefault("technical_manager", name)
        if "commercial" in role:
            row.setdefault("commercial_manager", name)
        if "owner" in role or "registered" in role:
            row.setdefault("registered_owner", name)
    cl = vessel_data.get("classification") or []
    if cl and isinstance(cl[0], dict):
        row.setdefault("classification_society", cl[0].get("society", "N/A"))
    inspections = vessel_data.get("inspections") or []
    lines = []
    for i in inspections[:50] if isinstance(inspections, list) else []:
        if isinstance(i, dict):
            lines.append(
                f"{i.get('date', '')} {i.get('psc_organization', '')} {i.get('detention', '')}".strip()
            )
        else:
            lines.append(str(i))
    row["inspections"] = lines
    return row


def _extract_json_from_equasis_stdout(s: str) -> Any:
    """Достаёт один JSON-объект из stdout (перед ним могут быть строки логов CLI)."""
    s = s.strip()
    if not s:
        return None
    try:
        return json.loads(s)
    except json.JSONDecodeError:
        pass
    for needle in ('"batch_summary"', '"basic_info"'):
        mi = s.find(needle)
        if mi < 0:
            continue
        start = s.rfind("{", 0, mi)
        if start < 0:
            continue
        depth = 0
        for end in range(start, len(s)):
            c = s[end]
            if c == "{":
                depth += 1
            elif c == "}":
                depth -= 1
                if depth == 0:
                    try:
                        return json.loads(s[start : end + 1])
                    except json.JSONDecodeError:
                        break
    i, j = s.find("{"), s.rfind("}")
    if i < 0 or j <= i:
        return None
    try:
        return json.loads(s[i : j + 1])
    except json.JSONDecodeError:
        return None


def _parse_equasis_stdout_vessel_cli(stdout: str) -> Dict[str, Dict[str, Any]]:
    """Парсит JSON от `equasis --output json vessel` (один объект или batch с results)."""
    parsed = _extract_json_from_equasis_stdout(stdout)
    if parsed is None:
        return {}

    out: Dict[str, Dict[str, Any]] = {}
    if isinstance(parsed, dict) and "results" in parsed:
        for item in parsed.get("results") or []:
            if not isinstance(item, dict) or not item.get("success"):
                continue
            imo = str(item.get("imo", "")).strip()
            vd = item.get("vessel_data")
            if not imo or not isinstance(vd, dict):
                continue
            out[imo] = _flatten_equasis_cli_vessel_data(vd, imo)
        return out

    if isinstance(parsed, dict) and isinstance(parsed.get("basic_info"), dict):
        bi = parsed["basic_info"]
        imo = str(bi.get("imo", "")).strip()
        if imo:
            out[imo] = _flatten_equasis_cli_vessel_data(parsed, imo)
        return out

    return {}


def _parse_equasis_stdout_legacy_ndjson(stdout: str) -> Dict[str, Dict[str, Any]]:
    """Старый формат: по строке JSON, корень {imo: {...}}."""
    merged: Dict[str, Any] = {}
    for line in stdout.split("\n"):
        line = line.strip()
        if not line or line.startswith("ERROR"):
            continue
        try:
            item = json.loads(line)
            if isinstance(item, dict):
                merged.update(item)
        except json.JSONDecodeError:
            logging.debug("Пропуск не-JSON строки equasis: %s...", line[:80])
    out: Dict[str, Dict[str, Any]] = {}
    for imo, info in merged.items():
        imo_key = str(imo).strip()
        out[imo_key] = _merge_equasis_record(info, imo_key)
    return out


def _run_equasis_once(
    exe: str,
    mode: str,
    imo_chunk: List[str],
    tmo: Optional[int],
) -> Dict[str, Dict]:
    """Один вызов equasis по списку IMO; возвращает только успешно разобранные записи."""
    if not imo_chunk:
        return {}
    with tempfile.NamedTemporaryFile(mode="w", suffix=".txt", delete=False) as f:
        for imo in imo_chunk:
            f.write(f"{imo}\n")
        imo_file = f.name
    try:
        if mode == "legacy":
            cmd = [exe, "batch", "/file", imo_file, "/format", "json"]
        else:
            cmd = [
                exe,
                "--no-banner",
                "--output",
                "json",
                "--quiet",
                "vessel",
                "--imo-file",
                imo_file,
                "--continue-on-error",
            ]
        result = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=tmo,
        )
        if result.stderr and result.stderr.strip():
            logging.debug("equasis stderr: %s", result.stderr[:2000])
        if result.returncode != 0:
            logging.warning(
                "equasis завершился с кодом %s: %s",
                result.returncode,
                (result.stderr or "")[:800],
            )
        output = result.stdout.strip()
        if not output:
            logging.warning("equasis-cli не вернул данных в stdout (чанк %s IMO)", len(imo_chunk))
            return {}
        if mode == "legacy":
            parsed = _parse_equasis_stdout_legacy_ndjson(output)
        else:
            parsed = _parse_equasis_stdout_vessel_cli(output)
        out: Dict[str, Dict] = {}
        for imo_key, info in parsed.items():
            out[imo_key] = _merge_equasis_record(info, imo_key)
        return out
    finally:
        try:
            os.unlink(imo_file)
        except OSError:
            pass


def _equasis_record_is_reusable_cache(record: Any) -> bool:
    """True — в прошлом JSON уже есть нормальные данные Equasis (не заглушка)."""
    return isinstance(record, dict) and not record.get("_stub")


def _load_previous_vessels_json(path: str) -> Dict[str, Dict[str, Any]]:
    """Читает vessels из сохранённого JSON (если файл есть)."""
    p = Path(path)
    if not p.is_file():
        return {}
    try:
        with open(p, encoding="utf-8") as f:
            data = json.load(f)
    except (OSError, json.JSONDecodeError, TypeError) as e:
        logging.warning("Не удалось прочитать прошлый JSON %s: %s", path, e)
        return {}
    raw = data.get("vessels")
    if not isinstance(raw, dict):
        return {}
    out: Dict[str, Dict[str, Any]] = {}
    for imo, rec in raw.items():
        if isinstance(rec, dict):
            out[str(imo).strip()] = dict(rec)
    return out


def _resolve_equasis_executable(cfg: AppConfig) -> Optional[str]:
    """Путь к equasis CLI: EQUASIS_CLI из окружения, затем equasis.cli_path в config (имя или абсолютный путь)."""
    raw = (os.getenv("EQUASIS_CLI") or cfg.equasis_cli_path or "").strip()
    if not raw:
        raw = "equasis"
    p = Path(raw).expanduser()
    if p.is_file():
        return str(p.resolve())
    found = shutil.which(raw)
    if found:
        return found
    return None


def _equasis_pause_before_next_chunk(cfg: AppConfig) -> float:
    """Пауза между вызовами CLI: база + случайный джиттер (снижает регулярность нагрузки)."""
    base = cfg.equasis_sleep_between_chunks
    jitter = cfg.equasis_sleep_jitter_seconds
    if base <= 0 and jitter <= 0:
        return 0.0
    extra = random.uniform(0.0, jitter) if jitter > 0 else 0.0
    return max(0.0, base + extra)


def enrich_with_equasis(imo_list: List[str]) -> Dict[str, Dict]:
    """Обогащает список IMO данными из Equasis (чанками при большом списке).

    Для каждого IMO в результате всегда есть запись: из Equasis или заглушка (Notion/CSV не теряют суда).
    """
    if not imo_list:
        return {}
    cfg = get_cfg()
    if not cfg.equasis_enabled:
        logging.warning(
            "Equasis выключен (equasis.enabled: false) — используются заглушки без владельцев/ISM."
        )
        return {imo: _equasis_stub_record(imo) for imo in imo_list}
    exe = _resolve_equasis_executable(cfg)
    if not exe:
        logging.error(
            "Equasis CLI не найден. Установите equasis в PATH, задайте equasis.cli_path или "
            "EQUASIS_CLI — либо отключите обогащение: equasis.enabled: false (заглушки в Notion)."
        )
        return {imo: _equasis_stub_record(imo) for imo in imo_list}
    mode = cfg.equasis_cli_mode
    tmo = cfg.equasis_batch_timeout
    cs = cfg.equasis_chunk_size
    if cs <= 0:
        chunks: List[List[str]] = [imo_list]
    else:
        chunks = [imo_list[i : i + cs] for i in range(0, len(imo_list), cs)]
    logging.info(
        "Equasis: %s IMO → %s чанк(ов) по ≤%s IMO, таймаут на чанк: %s",
        len(imo_list),
        len(chunks),
        cs if cs > 0 else len(imo_list),
        f"{tmo} с" if tmo is not None else "без ограничения",
    )
    logging.info(
        "Equasis: между чанками пауза ~%s с + до %s с джиттера (см. config). "
        "Массовая автоматизация может нарушать условия Equasis — держите низкую частоту.",
        cfg.equasis_sleep_between_chunks,
        cfg.equasis_sleep_jitter_seconds,
    )
    enriched: Dict[str, Dict] = {}
    for idx, chunk in enumerate(chunks):
        nch = len(chunks)
        try:
            part = _run_equasis_once(exe, mode, chunk, tmo)
            enriched.update(part)
            logging.info(
                "Чанк %s/%s: из Equasis получено %s записей (накоплено %s)",
                idx + 1,
                nch,
                len(part),
                len(enriched),
            )
        except subprocess.TimeoutExpired:
            logging.error(
                "Таймаут equasis на чанке %s/%s (%s IMO) — чанк пропущен, для этих IMO будут заглушки",
                idx + 1,
                nch,
                len(chunk),
            )
        except Exception as e:
            logging.error("Ошибка equasis на чанке %s/%s: %s", idx + 1, nch, e)
        if idx < nch - 1:
            pause = _equasis_pause_before_next_chunk(cfg)
            if pause > 0:
                if pause >= 15:
                    logging.info(
                        "Пауза %.0f с перед следующим запросом к Equasis (чанк %s/%s)",
                        pause,
                        idx + 2,
                        nch,
                    )
                time.sleep(pause)
    logging.info(
        "Сырых записей из Equasis: %s из %s IMO (остальным — заглушки при сборке выгрузки)",
        len(enriched),
        len(imo_list),
    )
    out: Dict[str, Dict] = {}
    for imo in imo_list:
        if imo in enriched:
            out[imo] = enriched[imo]
        else:
            out[imo] = _equasis_stub_record(imo)
    missing = sum(1 for imo in imo_list if imo not in enriched)
    if missing:
        logging.warning(
            "Для %s IMO нет ответа Equasis — в выгрузке заглушки (N/A)",
            missing,
        )
    return out


# ========== Локальное сохранение ==========
def save_results(imos: List[str], enriched: Dict[str, Dict]):
    """Сохраняет JSON и CSV отчёты локально."""
    cfg = get_cfg()
    now = datetime.now(timezone.utc)
    n_stub = sum(1 for imo in imos if enriched.get(imo, {}).get("_stub"))
    output = {
        "timestamp": now.isoformat(),
        "total_imos_found": len(imos),
        "enriched_count": len(enriched),
        "equasis_stub_count": n_stub,
        "vessels": {imo: enriched[imo] for imo in imos if imo in enriched},
    }
    with open(cfg.output_json, "w", encoding="utf-8") as f:
        json.dump(output, f, indent=2, ensure_ascii=False)
    logging.info(f"JSON сохранён в {cfg.output_json}")

    with open(cfg.output_csv, "w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["IMO", "Name", "Technical Manager", "Registered Owner", "Flag"])
        for imo in imos:
            info = enriched.get(imo)
            if not info:
                continue
            writer.writerow(
                [
                    imo,
                    info.get("name", ""),
                    info.get("technical_manager", ""),
                    info.get("registered_owner", ""),
                    info.get("flag", ""),
                ]
            )
    logging.info(f"CSV сохранён в {cfg.output_csv}")


# ========== Notion Helpers ==========
def _notion_primary_data_source_id(notion: Client, database_id: Optional[str]) -> Optional[str]:
    """Первый data source ID для базы (Notion API 2025-09+)."""
    if not database_id:
        return None
    try:
        db = notion.databases.retrieve(database_id=database_id)
    except Exception as e:
        logging.error("Notion: не удалось retrieve database %s: %s", database_id, e)
        return None
    sources = db.get("data_sources") or []
    if not sources:
        logging.error("Notion: у database %s пусто в data_sources", database_id)
        return None
    ds_id = sources[0].get("id")
    if not ds_id:
        return None
    logging.info("Notion: для БД %s… используется data_source %s…", database_id[:8], str(ds_id)[:8])
    return str(ds_id)


def _notion_query_pages(
    notion: Client,
    *,
    database_id: Optional[str],
    data_source_id: Optional[str],
    filter_body: Dict[str, Any],
) -> Dict[str, Any]:
    """Совместимость: notion-client 2.x — databases.query; 3.x — data_sources.query."""
    if hasattr(notion.databases, "query") and database_id:
        return notion.databases.query(database_id=database_id, filter=filter_body)
    if not data_source_id:
        raise RuntimeError(
            "Нужен NOTION_VESSEL_DATA_SOURCE_ID / NOTION_COMPANIES_DATA_SOURCE_ID "
            "или notion-client 2.x с databases.query"
        )
    return notion.data_sources.query(data_source_id=data_source_id, filter=filter_body)


def _notion_page_parent(database_id: Optional[str], data_source_id: Optional[str]) -> Dict[str, Any]:
    """Родитель страницы: API 2025+ — data_source_id; старые клиенты — database_id."""
    if data_source_id:
        return {"type": "data_source_id", "data_source_id": data_source_id}
    if database_id:
        return {"database_id": database_id}
    raise ValueError("Нет database_id и data_source_id для parent страницы Notion")


def find_page_by_imo(
    notion: Client,
    imo: str,
    *,
    vessel_data_source_id: Optional[str] = None,
) -> Optional[str]:
    """Поиск страницы судна по IMO (числовое поле)."""
    cfg = get_cfg()
    try:
        response = _notion_query_pages(
            notion,
            database_id=VESSEL_DB_ID,
            data_source_id=vessel_data_source_id,
            filter_body={
                "property": cfg.prop_imo,
                "number": {"equals": int(imo)},
            },
        )
        results = response.get("results", [])
        if results:
            return results[0]["id"]
    except Exception as e:
        logging.error(f"Ошибка поиска страницы IMO {imo}: {e}")
    return None


def get_or_create_company(
    notion: Client,
    company_name: str,
    cache: Optional[Dict[str, str]] = None,
    *,
    companies_data_source_id: Optional[str] = None,
) -> Optional[str]:
    """Находит компанию по имени или создаёт новую."""
    cfg = get_cfg()
    if not company_name or company_name == "N/A":
        return None
    if cache is not None and company_name in cache:
        return cache[company_name]
    if not COMPANIES_DB_ID and not companies_data_source_id:
        return None
    try:
        title_prop = cfg.company_name_property
        response = _notion_query_pages(
            notion,
            database_id=COMPANIES_DB_ID,
            data_source_id=companies_data_source_id,
            filter_body={
                "property": title_prop,
                "title": {"equals": company_name},
            },
        )
        results = response.get("results", [])
        if results:
            page_id = results[0]["id"]
            if cache is not None:
                cache[company_name] = page_id
            return page_id
        new_page = notion.pages.create(
            parent=_notion_page_parent(COMPANIES_DB_ID, companies_data_source_id),
            properties={
                title_prop: {"title": [{"text": {"content": company_name}}]},
            },
        )
        page_id = new_page["id"]
        if cache is not None:
            cache[company_name] = page_id
        return page_id
    except Exception as e:
        logging.error(f"Ошибка при работе с компанией '{company_name}': {e}")
        return None


def get_ship_type_from_vessel_type(vessel_type: str) -> Optional[str]:
    """Определяет основной тип судна (Tanker/Bulker) на основе полного типа."""
    vt = (vessel_type or "").lower()
    if "tanker" in vt:
        return "Tanker"
    if "bulk" in vt or "bulker" in vt:
        return "Bulker"
    return None


def _year_from_data(data: Dict[str, Any]) -> Optional[Any]:
    for key in ("year_built", "built_year", "year_of_build", "build_year"):
        v = data.get(key)
        if v is not None and v != "" and v != "N/A":
            return v
    return None


def build_properties(
    notion: Client,
    data: Dict,
    company_cache: Optional[Dict[str, str]] = None,
    *,
    companies_data_source_id: Optional[str] = None,
) -> Dict:
    """Формирует словарь свойств для Notion."""
    cfg = get_cfg()
    props = {}

    props[cfg.prop_name] = {"title": [{"text": {"content": _pick_ship_name(data)}}]}

    try:
        props[cfg.prop_imo] = {"number": int(str(data["imo"]).strip())}
    except (ValueError, TypeError, KeyError):
        props[cfg.prop_imo] = {"number": None}

    vtype = data.get("vessel_type") or data.get("type") or ""
    ship_type = get_ship_type_from_vessel_type(str(vtype))
    if ship_type:
        props[cfg.prop_ship_type] = {"multi_select": [{"name": ship_type}]}

    subtype = str(vtype).strip() if vtype else ""
    if subtype and subtype != "N/A":
        props[cfg.prop_ship_subtype] = {"multi_select": [{"name": subtype}]}

    year = _year_from_data(data)
    if year is not None and year != "N/A":
        try:
            props[cfg.prop_year_built] = {"number": int(year)}
        except (ValueError, TypeError):
            pass

    flag = data.get("flag", "")
    if flag and str(flag) != "N/A":
        props[cfg.prop_flag] = {"rich_text": [{"text": {"content": str(flag)}}]}

    tech_mgr = (
        data.get("technical_manager")
        or data.get("ism_manager")
        or data.get("technical_manager_name")
        or data.get("ism")
    )
    if tech_mgr and str(tech_mgr) != "N/A":
        mgr_id = get_or_create_company(
            notion,
            str(tech_mgr).strip(),
            company_cache,
            companies_data_source_id=companies_data_source_id,
        )
        if mgr_id:
            props[cfg.prop_company] = {"relation": [{"id": mgr_id}]}
            props[cfg.prop_ism_mgr] = {"relation": [{"id": mgr_id}]}

    com_mgr = data.get("commercial_manager", "")
    if com_mgr and str(com_mgr) != "N/A":
        com_id = get_or_create_company(
            notion,
            str(com_mgr).strip(),
            company_cache,
            companies_data_source_id=companies_data_source_id,
        )
        if com_id:
            props[cfg.prop_comm_mgr] = {"relation": [{"id": com_id}]}

    reg_owner = (
        data.get("registered_owner")
        or data.get("owner")
        or data.get("shipowner")
        or ""
    )
    if reg_owner and str(reg_owner) != "N/A":
        owner_id = get_or_create_company(
            notion,
            str(reg_owner).strip(),
            company_cache,
            companies_data_source_id=companies_data_source_id,
        )
        if owner_id:
            props[cfg.prop_reg_owner] = {"relation": [{"id": owner_id}]}

    if cfg.notion_equasis_full_dump:
        dump_body = _full_equasis_dump_text(data)
        max_c = cfg.notion_description_max_chars
        if len(dump_body) > max_c:
            dump_body = dump_body[:max_c] + "\n… [текст обрезан: увеличьте notion.description_max_chars в config.yaml]"
        props[cfg.prop_description] = {"rich_text": _notion_rich_text_chunks(dump_body)}
    else:
        description_parts = []
        class_soc = data.get("classification_society", "")
        if class_soc and str(class_soc) != "N/A":
            description_parts.append(f"Class Society: {class_soc}")
        inspections = data.get("inspections") or []
        if isinstance(inspections, list) and inspections:
            insp_text = "\n".join([f"• {insp}" for insp in inspections[:5]])
            description_parts.append(f"Inspections:\n{insp_text}")
        if description_parts:
            full_desc = "\n\n".join(description_parts)
            props[cfg.prop_description] = {"rich_text": [{"text": {"content": full_desc}}]}

    props[cfg.prop_last_updated] = {"date": {"start": datetime.now(timezone.utc).isoformat()}}

    return props


def push_to_notion(vessels: Dict[str, Dict]):
    """Создаёт/обновляет страницы судов в Notion."""
    cfg = get_cfg()
    if not NOTION_TOKEN or not VESSEL_DB_ID:
        logging.warning("Notion не настроен – пропускаем")
        return
    if not COMPANIES_DB_ID:
        logging.warning("NOTION_COMPANIES_DB_ID не задан — связи с компаниями могут не работать")
    notion = Client(auth=NOTION_TOKEN)
    vessel_ds = VESSEL_DATA_SOURCE_ID_ENV or _notion_primary_data_source_id(notion, VESSEL_DB_ID)
    companies_ds = COMPANIES_DATA_SOURCE_ID_ENV or _notion_primary_data_source_id(
        notion, COMPANIES_DB_ID
    )
    if not vessel_ds and not hasattr(notion.databases, "query"):
        logging.error(
            "Notion: задайте NOTION_VESSEL_DATA_SOURCE_ID или проверьте NOTION_VESSEL_DB_ID "
            "(нужен data_source для API 2025+)"
        )
        return
    company_cache: Dict[str, str] = {}
    for imo, data in vessels.items():
        try:
            props = build_properties(
                notion,
                data,
                company_cache,
                companies_data_source_id=companies_ds,
            )
            page_id = find_page_by_imo(notion, imo, vessel_data_source_id=vessel_ds)
            if page_id:
                notion.pages.update(page_id=page_id, properties=props)
                logging.info(f"Обновлена страница для IMO {imo}")
            else:
                notion.pages.create(
                    parent=_notion_page_parent(VESSEL_DB_ID, vessel_ds),
                    properties=props,
                )
                logging.info(f"Создана страница для IMO {imo}")
            time.sleep(cfg.notion_sleep)
        except Exception as e:
            logging.error(f"Ошибка при работе с Notion для IMO {imo}: {e}")


# ========== Main ==========
def main():
    global CFG

    default_config = Path(__file__).resolve().parent / "config.yaml"
    config_path = os.environ.get("VESSEL_MONITOR_CONFIG", str(default_config))

    try:
        CFG = load_config(config_path)
    except (OSError, FileNotFoundError, yaml.YAMLError, KeyError, ValueError, TypeError) as e:
        logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
        logging.error("Не удалось загрузить конфигурацию: %s", e)
        return

    setup_logging(CFG.log_file)
    logging.info("Используется конфиг: %s", config_path)

    if not API_KEY:
        logging.error("DATALASTIC_API_KEY не задан")
        return

    logging.info("=== Шаг 1: Поиск судов через Datalastic ===")
    imos = fetch_vessels_from_datalastic()
    logging.info(f"Найдено уникальных IMO: {len(imos)}")
    if not imos:
        save_results([], {})
        return

    logging.info("=== Шаг 2: Обогащение через Equasis ===")
    cfg = get_cfg()
    cached = (
        _load_previous_vessels_json(cfg.output_json) if cfg.equasis_reuse_previous_json else {}
    )
    if not cfg.equasis_enabled:
        logging.warning(
            "Equasis выключен (equasis.enabled: false) — CLI не вызывается. "
            "Сохранённые строки из %s подставляются там, где есть; иначе заглушки.",
            Path(cfg.output_json).name,
        )
        enriched = {}
        for imo in imos:
            if _equasis_record_is_reusable_cache(cached.get(imo)):
                enriched[imo] = cached[imo]
            else:
                enriched[imo] = _equasis_stub_record(imo)
    elif cached:
        todo = [imo for imo in imos if not _equasis_record_is_reusable_cache(cached.get(imo))]
        skipped = len(imos) - len(todo)
        if skipped:
            logging.info(
                "Equasis: пропуск %s судов (уже есть в %s), запрашиваем только %s",
                skipped,
                Path(cfg.output_json).name,
                len(todo),
            )
        enriched_partial = enrich_with_equasis(todo) if todo else {}
        enriched = {}
        for imo in imos:
            if imo in todo:
                enriched[imo] = enriched_partial[imo]
            else:
                enriched[imo] = cached[imo]
    else:
        enriched = enrich_with_equasis(imos)
    n_stub = sum(1 for imo in imos if enriched.get(imo, {}).get("_stub"))
    logging.info(
        "В выгрузке %s судов; с реальными данными Equasis: %s; заглушек (нет ответа): %s",
        len(enriched),
        len(enriched) - n_stub,
        n_stub,
    )

    logging.info("=== Шаг 3: Сохранение JSON/CSV ===")
    save_results(imos, enriched)

    logging.info("=== Шаг 4: Синхронизация с Notion ===")
    if enriched:
        push_to_notion(enriched)
    else:
        logging.warning("Нет данных для отправки в Notion (пустой список IMO)")

    logging.info("=== Завершено ===")


if __name__ == "__main__":
    main()
