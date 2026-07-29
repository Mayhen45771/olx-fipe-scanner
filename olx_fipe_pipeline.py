#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
olx_fipe_pipeline.py  —  Coletor OLX x FIPE resiliente, escala nacional.
==========================================================================
FILOSOFIA (leia): NÃO existe scraper "sem falha". O objetivo aqui é falhar de
forma CONTROLADA — retry com backoff, isolar cada fragmento, salvar progresso,
registrar o que foi pulado e SEGUIR. Um erro num fragmento nunca derruba o run.

O QUE FAZ:
  1. Fragmenta o Brasil por UF (e, se preciso, por marca) pra furar o teto de
     100 páginas/filtro do OLX. Cada fatia é coletada por MENOR PREÇO e, por
     padrão, só de anunciante PARTICULAR (onde mora o abaixo-da-FIPE).
  2. Parseia o JSON embutido do OLX (__NEXT_DATA__) — robusto — com fallback HTML.
  3. Casa cada carro com a FIPE (API Parallelum) usando cache mensal em SQLite +
     match difuso versão->código. Marca confiança; ambíguo vai pra revisão.
  4. Calcula gap vs FIPE e gap vs MEDIANA de mercado (computada dos próprios
     anúncios coletados). Aplica score de risco (sino: desconto extremo = bandeira).
  5. Persiste em SQLite com histórico de preço por anúncio (preço caindo no tempo)
     e exporta Parquet/CSV. Checkpoint por fragmento permite retomar.

LIMITES HONESTOS:
  - Teto de 100 páginas/filtro é do OLX; contornado por fragmentação, não vencido.
  - Casamento versão->FIPE é o elo frágil; revise linhas fipe_confidence='ambiguo'.
  - Estrutura do OLX/endpoints FIPE podem mudar; os pontos de ajuste estão marcados
     com  # >>> AJUSTE .

Uso:
  python olx_fipe_pipeline.py --scope brasil          # tudo (fragmentado)
  python olx_fipe_pipeline.py --scope nordeste
  python olx_fipe_pipeline.py --scope jp_recife
  python olx_fipe_pipeline.py --uf PB --uf PE          # UFs específicas (usado pela matrix)
  python olx_fipe_pipeline.py --scope brasil --max-pages 5 --dry-fipe   # calibrar
  python olx_fipe_pipeline.py --selftest               # testa lógica pura, sem rede
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import random
import re
import signal
import sqlite3
import sys
import time
import unicodedata
from contextlib import closing
from dataclasses import dataclass, field, asdict
from datetime import datetime, timezone
from typing import Iterable, Optional

# dependências de terceiros são importadas de forma tolerante: o --selftest e a
# lógica pura rodam mesmo sem elas instaladas.
try:
    import requests
    from requests.adapters import HTTPAdapter
    from urllib3.util.retry import Retry
except Exception:  # pragma: no cover
    requests = None

try:
    from bs4 import BeautifulSoup
except Exception:  # pragma: no cover
    BeautifulSoup = None

try:
    from rapidfuzz import fuzz, process
except Exception:  # pragma: no cover
    fuzz = process = None

LOG = logging.getLogger("olx_fipe")

# ============================================================================ #
# 0. CONSTANTES / CONFIG
# ============================================================================ #

OLX_BASE = "https://www.olx.com.br/autos-e-pecas/carros-vans-e-utilitarios"

# >>> AJUSTE: parâmetros de URL do OLX. Confira copiando a URL no navegador após
# clicar 'Menor Preço' e marcar 'Particular'. Se mudarem, corrija aqui.
PARAM_SORT_LOWEST = "sf=1"     # ordenar por menor preço
PARAM_ONLY_PRIVATE = "pe=1"    # apenas particular ("" desliga)
OLX_PAGE_CAP = 100             # teto físico do OLX por combinação de filtros

# 27 unidades federativas (slug OLX = estado-XX)
UFS = ["ac", "al", "am", "ap", "ba", "ce", "df", "es", "go", "ma", "mg", "ms",
       "mt", "pa", "pb", "pe", "pi", "pr", "rj", "rn", "ro", "rr", "rs", "sc",
       "se", "sp", "to"]

NORDESTE = ["al", "ba", "ce", "ma", "pb", "pe", "pi", "rn", "se"]

# fatias regionais nomeadas (sufixo de path após estado-XX)
JP_RECIFE = [("pb", "paraiba/joao-pessoa"), ("pe", "grande-recife")]

# marcas de maior volume — usadas pra sub-fragmentar quando uma UF estoura o cap.
# slug OLX. Ordem ~ por liquidez no BR.
BRAND_SLUGS = [
    "vw-volkswagen", "gm-chevrolet", "fiat", "hyundai", "toyota", "honda",
    "renault", "jeep", "nissan", "ford", "citroen", "peugeot", "mitsubishi",
    "chery", "byd", "kia-motors", "caoa-changan", "gwm", "land-rover", "bmw",
    "mercedes-benz", "audi", "volvo", "ram", "suzuki",
]

DEFAULT_UA_POOL = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.4 Safari/605.1.15",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/123.0.0.0 Safari/537.36",
]

RED_FLAGS = ["leilao", "batido", "sinistro", "sucata", "retirada de peca",
             "doc atrasada", "documentacao atrasada", "urgente", "so o motor",
             "nao pega", "para retirada", "motor fundido", "cautelar reprovada"]

FIPE_API_BASE = "https://fipe.parallelum.com.br/api/v2/cars"  # >>> AJUSTE se mudar

# aliases marca OLX/título -> nome FIPE (lowercase, sem acento tratado depois)
BRAND_ALIASES = {
    "volkswagen": "vw", "vw": "vw", "chevrolet": "gm - chevrolet", "gm": "gm - chevrolet",
    "fiat": "fiat", "hyundai": "hyundai", "toyota": "toyota", "honda": "honda",
    "renault": "renault", "nissan": "nissan", "jeep": "jeep", "ford": "ford",
    "citroen": "citroen", "peugeot": "peugeot", "mitsubishi": "mitsubishi",
    "chery": "cherry/caoa chery", "byd": "byd", "kia": "kia motors",
    "gwm": "gwm", "bmw": "bmw", "audi": "audi", "volvo": "volvo", "ram": "ram",
    "suzuki": "suzuki", "land": "land rover", "mercedes-benz": "mercedes-benz",
}

# ============================================================================ #
# 1. UTILIDADES PURAS (testáveis sem rede)
# ============================================================================ #

def strip_accents(s: str) -> str:
    return "".join(c for c in unicodedata.normalize("NFKD", s) if not unicodedata.combining(c))

def norm(s: str) -> str:
    """normaliza pra matching: minúsculo, sem acento, só alfanumérico + espaço."""
    s = strip_accents((s or "").lower())
    s = re.sub(r"[^a-z0-9]+", " ", s)
    return re.sub(r"\s+", " ", s).strip()

def to_int(v) -> Optional[int]:
    if v is None:
        return None
    if isinstance(v, (int, float)):
        return int(v)
    digits = re.sub(r"[^\d]", "", str(v))
    return int(digits) if digits else None

def ad_id_from_url(url: str) -> Optional[str]:
    """o id do anúncio OLX é o número final do slug: ...-nome-1234567890"""
    if not url:
        return None
    m = re.search(r"-(\d{6,})(?:\?|$|#)", url)
    return m.group(1) if m else None

def year_from_title(title: str) -> Optional[int]:
    m = re.findall(r"\b(19|20)\d{2}\b", title or "")
    if not m:
        return None
    # pega o ANO mais à direita (modelo costuma vir no fim: "... 5P Aut. 2022")
    yrs = re.findall(r"\b((?:19|20)\d{2})\b", title)
    return int(yrs[-1]) if yrs else None

def brand_model_from_title(title: str) -> tuple[str, str]:
    parts = (title or "").split()
    brand = norm(parts[0]) if parts else ""
    model = norm(parts[1]) if len(parts) > 1 else ""
    return brand, model

def build_fragment_url(uf: str, sub_path: str = "", brand: str = "") -> str:
    """monta a URL base de um fragmento (sem página nem params de ordenação)."""
    path = f"{OLX_BASE}"
    if brand:
        path += f"/{brand}"
    path += f"/estado-{uf}"
    if sub_path:
        path += f"/{sub_path}"
    return path

def paged_url(base: str, page: int, only_private: bool) -> str:
    params = [f"o={page}", PARAM_SORT_LOWEST]
    if only_private and PARAM_ONLY_PRIVATE:
        params.append(PARAM_ONLY_PRIVATE)
    return base + "?" + "&".join(params)

# ============================================================================ #
# 2. MODELO DE DADOS
# ============================================================================ #

@dataclass
class Ad:
    ad_id: str
    region: str
    uf: str
    title: str
    price: Optional[int]
    old_price: Optional[int] = None
    year: Optional[int] = None
    mileage_km: Optional[int] = None
    engine: Optional[str] = None
    fuel: Optional[str] = None
    neighborhood: Optional[str] = None
    is_professional: Optional[bool] = None
    url: str = ""
    # enriquecidos:
    brand_guess: str = ""
    model_norm: str = ""
    fipe_code: str = ""
    fipe_price: Optional[int] = None
    fipe_ref: str = ""
    fipe_confidence: str = ""      # ok | ambiguo | sem_match
    gap_pct: Optional[float] = None
    gap_vs_market_pct: Optional[float] = None
    risk_flags: list = field(default_factory=list)
    score: Optional[float] = None
    first_seen: str = ""
    last_seen: str = ""

# ============================================================================ #
# 3. CLIENTE HTTP RESILIENTE
# ============================================================================ #

class HttpClient:
    def __init__(self, min_delay=3.5, jitter=1.5, timeout=30, max_fail_streak=8):
        self.min_delay, self.jitter, self.timeout = min_delay, jitter, timeout
        self.max_fail_streak, self.fail_streak = max_fail_streak, 0
        self._last = 0.0
        if requests is None:
            raise RuntimeError("requests não instalado")
        self.s = requests.Session()
        retry = Retry(total=4, backoff_factor=1.5,
                      status_forcelist=[429, 500, 502, 503, 504],
                      allowed_methods=["GET"], respect_retry_after_header=True)
        ad = HTTPAdapter(max_retries=retry, pool_connections=10, pool_maxsize=10)
        self.s.mount("https://", ad); self.s.mount("http://", ad)

    def _throttle(self):
        wait = self.min_delay + random.uniform(0, self.jitter) - (time.time() - self._last)
        if wait > 0:
            time.sleep(wait)
        self._last = time.time()

    def get(self, url: str) -> Optional[str]:
        """retorna HTML ou None. Circuit breaker: se falhar demais seguido, ergue."""
        self._throttle()
        headers = {"User-Agent": random.choice(DEFAULT_UA_POOL),
                   "Accept-Language": "pt-BR,pt;q=0.9",
                   "Accept": "text/html,application/xhtml+xml"}
        try:
            r = self.s.get(url, headers=headers, timeout=self.timeout)
            if r.status_code == 200 and r.text:
                self.fail_streak = 0
                return r.text
            LOG.warning("HTTP %s em %s", r.status_code, url)
        except Exception as e:
            LOG.warning("erro req %s: %s", url, e)
        self.fail_streak += 1
        if self.fail_streak >= self.max_fail_streak:
            raise RuntimeError(f"circuit breaker: {self.fail_streak} falhas seguidas "
                               f"(provável bloqueio/rede). Abortando pra não queimar IP.")
        return None

# ============================================================================ #
# 4. PARSER OLX
# ============================================================================ #

def _find_ad_dicts(node, out):
    if isinstance(node, dict):
        k = node.keys()
        if ("subject" in k or "title" in k) and "url" in k and ("price" in k or "priceValue" in k):
            out.append(node)
        for v in node.values():
            _find_ad_dicts(v, out)
    elif isinstance(node, list):
        for v in node:
            _find_ad_dicts(v, out)

def parse_next_data(html: str, region: str, uf: str) -> list[Ad]:
    if BeautifulSoup is None:
        return []
    soup = BeautifulSoup(html, "html.parser")
    tag = soup.find("script", id="__NEXT_DATA__")
    if not tag or not tag.string:
        return _parse_html_fallback(soup, region, uf)
    try:
        data = json.loads(tag.string)
    except json.JSONDecodeError:
        return _parse_html_fallback(soup, region, uf)
    raw = []
    _find_ad_dicts(data, raw)
    ads = []
    for a in raw:
        url = a.get("url") or ""
        aid = ad_id_from_url(url)
        if not aid:
            continue
        props = {}
        for p in a.get("properties", []) or []:
            if isinstance(p, dict) and "name" in p and "value" in p:
                props[p["name"]] = p["value"]
        loc = a.get("location") or {}
        title = (a.get("subject") or a.get("title") or "").strip()
        b, m = brand_model_from_title(title)
        ads.append(Ad(
            ad_id=aid, region=region, uf=uf, title=title,
            price=to_int(a.get("price") or a.get("priceValue")),
            old_price=to_int(a.get("oldPrice")),
            year=to_int(props.get("regdate") or props.get("year")) or year_from_title(title),
            mileage_km=to_int(props.get("mileage")),
            engine=props.get("motorpower") or props.get("engine"),
            fuel=props.get("fuel"),
            neighborhood=loc.get("neighbourhood") or loc.get("municipality"),
            is_professional=(a.get("professional") if isinstance(a.get("professional"), bool) else None),
            url=url, brand_guess=b, model_norm=m))
    # dedup intra-página
    seen, uniq = set(), []
    for a in ads:
        if a.ad_id not in seen:
            seen.add(a.ad_id); uniq.append(a)
    return uniq

def _parse_html_fallback(soup, region: str, uf: str) -> list[Ad]:
    ads, seen = [], set()
    for link in soup.select("a[href*='/autos-e-pecas/carros-vans-e-utilitarios/']"):
        href = link.get("href", "")
        aid = ad_id_from_url(href)
        if not aid or aid in seen:
            continue
        title = (link.get("title") or link.get_text(" ", strip=True) or "").strip()
        if not title:
            continue
        block = link.find_parent()
        text = block.get_text(" ", strip=True) if block else ""
        mp = re.search(r"R\$\s?([\d.]+)", text)
        b, m = brand_model_from_title(title)
        seen.add(aid)
        ads.append(Ad(ad_id=aid, region=region, uf=uf, title=title,
                      price=to_int(mp.group(1)) if mp else None,
                      year=year_from_title(title), url=href, brand_guess=b, model_norm=m))
    return ads

# ============================================================================ #
# 5. FIPE (cache mensal em SQLite + API + match difuso)
# ============================================================================ #

class FipeProvider:
    def __init__(self, conn: sqlite3.Connection, http: Optional[HttpClient], enabled=True):
        self.conn, self.http, self.enabled = conn, http, enabled
        self._brands_cache = None
        self._models_cache: dict = {}

    def _api(self, path: str):
        if requests is None:
            return None
        url = f"{FIPE_API_BASE}/{path}"
        try:
            r = requests.get(url, headers={"Accept": "application/json"}, timeout=30)
            if r.status_code == 200:
                time.sleep(0.6)
                return r.json()
            LOG.warning("FIPE HTTP %s em %s", r.status_code, path)
        except Exception as e:
            LOG.warning("FIPE erro %s: %s", path, e)
        return None

    def _brands(self):
        if self._brands_cache is None:
            self._brands_cache = self._api("brands") or []
        return self._brands_cache

    def _models(self, brand_code):
        if brand_code not in self._models_cache:
            self._models_cache[brand_code] = self._api(f"brands/{brand_code}/models") or []
        return self._models_cache[brand_code]

    def _cache_get(self, key):
        cur = self.conn.execute("SELECT fipe_code, price, ref FROM fipe_cache WHERE match_key=?", (key,))
        return cur.fetchone()

    def _cache_put(self, key, fipe_code, price, ref):
        self.conn.execute(
            "INSERT OR REPLACE INTO fipe_cache(match_key, fipe_code, price, ref, fetched_at) "
            "VALUES (?,?,?,?,?)", (key, fipe_code, price, ref, datetime.now(timezone.utc).isoformat()))

    def enrich(self, ad: Ad) -> Ad:
        if not self.enabled or ad.year is None or not ad.brand_guess or process is None:
            ad.fipe_confidence = "sem_match"
            return ad
        key = f"{ad.brand_guess}|{norm(ad.title)}|{ad.year}"
        cached = self._cache_get(key)
        if cached:
            ad.fipe_code, ad.fipe_price, ad.fipe_ref = cached[0], cached[1], cached[2]
            ad.fipe_confidence = "ok" if ad.fipe_price else "sem_match"
            return ad
        try:
            target = BRAND_ALIASES.get(ad.brand_guess, ad.brand_guess)
            brands = self._brands()
            if not brands:
                ad.fipe_confidence = "sem_match"; return ad
            bmap = {x["code"]: norm(x["name"]) for x in brands}
            bm = process.extractOne(norm(target), bmap, scorer=fuzz.WRatio)
            if not bm or bm[1] < 80:
                ad.fipe_confidence = "sem_match"; self._cache_put(key, "", None, ""); return ad
            bcode = bm[2]
            models = self._models(bcode)
            mmap = {x["code"]: norm(x["name"]) for x in models}
            mm = process.extractOne(norm(ad.title), mmap, scorer=fuzz.WRatio)
            if not mm:
                ad.fipe_confidence = "sem_match"; self._cache_put(key, "", None, ""); return ad
            mcode, mscore = mm[2], mm[1]
            years = self._api(f"brands/{bcode}/models/{mcode}/years") or []
            yr = next((y for y in years if str(ad.year) in str(y.get("code", ""))), None)
            if not yr:
                ad.fipe_confidence = "sem_match"; self._cache_put(key, "", None, ""); return ad
            res = self._api(f"brands/{bcode}/models/{mcode}/years/{yr['code']}") or {}
            ad.fipe_code = res.get("codeFipe", "")
            ad.fipe_price = to_int(res.get("price"))
            ad.fipe_ref = res.get("referenceMonth", "")
            ad.fipe_confidence = "ok" if mscore >= 88 else "ambiguo"
            self._cache_put(key, ad.fipe_code, ad.fipe_price, ad.fipe_ref)
        except Exception as e:
            ad.risk_flags.append(f"fipe_erro:{type(e).__name__}")
            ad.fipe_confidence = "sem_match"
        return ad

# ============================================================================ #
# 6. SCORING
# ============================================================================ #

def compute_gaps(ad: Ad, market_median: dict) -> Ad:
    if ad.price and ad.fipe_price:
        ad.gap_pct = round(100 * (ad.fipe_price - ad.price) / ad.fipe_price, 1)
    mk = (ad.model_norm, ad.year)
    med = market_median.get(mk)
    if med and ad.price:
        ad.gap_vs_market_pct = round(100 * (med - ad.price) / med, 1)
    return ad

def score_ad(ad: Ad) -> Ad:
    flags = list(ad.risk_flags)
    t = norm(ad.title)
    if any(rf in t for rf in RED_FLAGS):
        flags.append("palavra_risco")
    if ad.mileage_km is not None and ad.year:
        if ad.mileage_km <= 500 and ad.year < 2024:
            flags.append("km_suspeito_baixo")
        age = max(1, datetime.now().year - ad.year)
        if ad.mileage_km / age > 35000:
            flags.append("km_alto")
    if ad.old_price and ad.price and ad.old_price > ad.price:
        flags.append("reduziu_preco")
    if ad.price and ad.price >= 20000 and ad.price % 1000 == 0:
        flags.append("preco_redondo")

    if ad.gap_pct is None:
        score = None
    else:
        g = ad.gap_pct
        if g < -2:      base = 10
        elif g <= 8:    base = 40 + g * 3
        elif g <= 18:   base = 70
        elif g <= 25:   base = 55 - (g - 18) * 3
        else:           base = max(0, 20 - (g - 25))
        pen = 0
        pen += 40 if "palavra_risco" in flags else 0
        pen += 35 if "km_suspeito_baixo" in flags else 0
        pen += 15 if "km_alto" in flags else 0
        pen += 5 if "preco_redondo" in flags else 0
        pen += 15 if ad.fipe_confidence == "ambiguo" else 0
        pen -= 5 if "reduziu_preco" in flags else 0
        score = max(0.0, round(base - pen, 1))
    ad.risk_flags, ad.score = flags, score
    return ad

# ============================================================================ #
# 7. STORAGE (SQLite + histórico + checkpoint + run_log)
# ============================================================================ #

SCHEMA = """
CREATE TABLE IF NOT EXISTS ads(
  ad_id TEXT PRIMARY KEY, region TEXT, uf TEXT, title TEXT, brand_guess TEXT,
  model_norm TEXT, year INTEGER, mileage_km INTEGER, engine TEXT, fuel TEXT,
  price INTEGER, old_price INTEGER, is_professional INTEGER, neighborhood TEXT,
  url TEXT, fipe_code TEXT, fipe_price INTEGER, fipe_ref TEXT, fipe_confidence TEXT,
  gap_pct REAL, gap_vs_market_pct REAL, risk_flags TEXT, score REAL,
  first_seen TEXT, last_seen TEXT);
CREATE TABLE IF NOT EXISTS price_history(
  ad_id TEXT, observed_at TEXT, price INTEGER,
  PRIMARY KEY(ad_id, observed_at));
CREATE TABLE IF NOT EXISTS fipe_cache(
  match_key TEXT PRIMARY KEY, fipe_code TEXT, price INTEGER, ref TEXT, fetched_at TEXT);
CREATE TABLE IF NOT EXISTS checkpoint(
  fragment_key TEXT PRIMARY KEY, status TEXT, last_page INTEGER, updated_at TEXT);
CREATE TABLE IF NOT EXISTS run_log(
  run_id TEXT, started_at TEXT, finished_at TEXT, scope TEXT,
  fragments_ok INTEGER, fragments_failed INTEGER, ads_seen INTEGER,
  ads_new INTEGER, errors TEXT);
CREATE INDEX IF NOT EXISTS idx_ads_score ON ads(score DESC);
CREATE INDEX IF NOT EXISTS idx_ads_gap ON ads(gap_pct DESC);
"""

class Store:
    def __init__(self, path: str):
        self.conn = sqlite3.connect(path)
        self.conn.executescript(SCHEMA)
        self.conn.commit()

    def checkpoint_done(self, key: str) -> bool:
        c = self.conn.execute("SELECT status FROM checkpoint WHERE fragment_key=?", (key,))
        row = c.fetchone()
        return bool(row and row[0] == "done")

    def mark_checkpoint(self, key: str, status: str, last_page: int):
        self.conn.execute(
            "INSERT OR REPLACE INTO checkpoint(fragment_key,status,last_page,updated_at) VALUES(?,?,?,?)",
            (key, status, last_page, datetime.now(timezone.utc).isoformat()))
        self.conn.commit()

    def upsert_ad(self, ad: Ad):
        now = datetime.now(timezone.utc).isoformat()
        cur = self.conn.execute("SELECT price FROM ads WHERE ad_id=?", (ad.ad_id,))
        row = cur.fetchone()
        first_seen = now
        if row:
            fs = self.conn.execute("SELECT first_seen FROM ads WHERE ad_id=?", (ad.ad_id,)).fetchone()
            first_seen = fs[0] if fs and fs[0] else now
        self.conn.execute("""
            INSERT OR REPLACE INTO ads VALUES
            (:ad_id,:region,:uf,:title,:brand_guess,:model_norm,:year,:mileage_km,
             :engine,:fuel,:price,:old_price,:is_professional,:neighborhood,:url,
             :fipe_code,:fipe_price,:fipe_ref,:fipe_confidence,:gap_pct,
             :gap_vs_market_pct,:risk_flags,:score,:first_seen,:last_seen)""",
            {**asdict(ad), "risk_flags": ",".join(ad.risk_flags),
             "is_professional": (None if ad.is_professional is None else int(ad.is_professional)),
             "first_seen": first_seen, "last_seen": now})
        if ad.price is not None:
            self.conn.execute(
                "INSERT OR IGNORE INTO price_history(ad_id, observed_at, price) VALUES(?,?,?)",
                (ad.ad_id, now[:10], ad.price))  # 1 registro/dia por anúncio

    def market_median(self) -> dict:
        """mediana de preço por (model_norm, year) com N>=5, dos dados já salvos."""
        q = """SELECT model_norm, year, price FROM ads
               WHERE price IS NOT NULL AND model_norm<>'' AND year IS NOT NULL"""
        buckets: dict = {}
        for m, y, p in self.conn.execute(q):
            buckets.setdefault((m, y), []).append(p)
        out = {}
        for k, vals in buckets.items():
            if len(vals) >= 5:
                vals.sort(); n = len(vals)
                out[k] = vals[n // 2] if n % 2 else (vals[n//2 - 1] + vals[n//2]) / 2
        return out

    def commit(self):
        self.conn.commit()

    def export(self, prefix: str):
        try:
            import pandas as pd
            df = pd.read_sql_query("SELECT * FROM ads ORDER BY score DESC, gap_pct DESC", self.conn)
            df.to_csv(f"{prefix}.csv", index=False, encoding="utf-8-sig")
            try:
                df.to_parquet(f"{prefix}.parquet", index=False)
            except Exception as e:
                LOG.warning("parquet indisponível (%s); só CSV gerado.", e)
            return len(df)
        except Exception as e:
            LOG.warning("export falhou: %s", e)
            return 0

# ============================================================================ #
# 8. ORQUESTRAÇÃO
# ============================================================================ #

_STOP = {"flag": False}
def _handle_sig(signum, frame):
    LOG.warning("sinal %s recebido — encerrando com segurança após o fragmento atual.", signum)
    _STOP["flag"] = True

def iter_fragments(scope: str, ufs: Optional[list[str]]):
    """gera (fragment_key, uf, base_url). Fragmenta por UF e, no brasil, por marca."""
    if scope == "jp_recife":
        for uf, sub in JP_RECIFE:
            yield (f"{uf}:{sub}", uf, build_fragment_url(uf, sub_path=sub))
        return
    target_ufs = ufs or (NORDESTE if scope == "nordeste" else UFS)
    for uf in target_ufs:
        # primeiro a UF inteira (pega os primeiros 100 páginas por menor preço);
        # depois cada marca, pra alcançar o que ficou além do teto.
        yield (f"{uf}:ALL", uf, build_fragment_url(uf))
        if scope == "brasil":
            for br in BRAND_SLUGS:
                yield (f"{uf}:{br}", uf, build_fragment_url(uf, brand=br))

def collect_fragment(http: HttpClient, store: Store, key: str, uf: str,
                     base: str, max_pages: int, only_private: bool) -> tuple[int, int]:
    seen_local, new_ads = set(), []
    last_page = 0
    for page in range(1, min(max_pages, OLX_PAGE_CAP) + 1):
        if _STOP["flag"]:
            break
        html = http.get(paged_url(base, page, only_private))
        last_page = page
        if not html:
            continue
        ads = parse_next_data(html, region=key, uf=uf)
        fresh = [a for a in ads if a.ad_id not in seen_local]
        for a in fresh:
            seen_local.add(a.ad_id)
        new_ads.extend(fresh)
        if not fresh:      # fim da lista (ou página vazia): para o fragmento
            break
    return len(new_ads), last_page, new_ads  # type: ignore

def run(scope: str, ufs, db_path: str, max_pages: int, only_private: bool,
        dry_fipe: bool, export_prefix: str):
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    store = Store(db_path)
    http = HttpClient()
    fipe = FipeProvider(store.conn, http, enabled=not dry_fipe)
    frags_ok = frags_fail = ads_seen = ads_new = 0
    errors = []

    fragments = list(iter_fragments(scope, ufs))
    LOG.info("run %s | scope=%s | %d fragmentos | max_pages=%d | private=%s",
             run_id, scope, len(fragments), max_pages, only_private)

    for key, uf, base in fragments:
        if _STOP["flag"]:
            break
        if store.checkpoint_done(key):
            LOG.info("pulando %s (checkpoint done)", key); continue
        try:
            store.mark_checkpoint(key, "running", 0)
            n_new, last_page, new_ads = collect_fragment(
                http, store, key, uf, base, max_pages, only_private)
            for a in new_ads:
                fipe.enrich(a)
            for a in new_ads:
                store.upsert_ad(a)
            store.commit()
            ads_seen += len(new_ads); ads_new += n_new; frags_ok += 1
            store.mark_checkpoint(key, "done", last_page)
            LOG.info("OK %s | +%d anúncios (pág.%d)", key, n_new, last_page)
        except Exception as e:
            frags_fail += 1
            errors.append(f"{key}:{type(e).__name__}:{e}")
            store.mark_checkpoint(key, "failed", 0)
            LOG.error("FALHOU %s: %s (segue pro próximo)", key, e)
            # se for circuit breaker, aborta o run inteiro (bloqueio provável)
            if "circuit breaker" in str(e):
                LOG.error("abortando run: bloqueio provável.")
                break

    # scoring com mediana de mercado calculada sobre TUDO que temos
    LOG.info("calculando mediana de mercado e score...")
    market = store.market_median()
    for (ad_id,) in list(store.conn.execute("SELECT ad_id FROM ads")):
        row = store.conn.execute("SELECT * FROM ads WHERE ad_id=?", (ad_id,)).fetchone()
        cols = [d[0] for d in store.conn.execute("SELECT * FROM ads LIMIT 1").description]
        d = dict(zip(cols, row))
        ad = Ad(ad_id=d["ad_id"], region=d["region"], uf=d["uf"], title=d["title"],
                price=d["price"], old_price=d["old_price"], year=d["year"],
                mileage_km=d["mileage_km"], model_norm=d["model_norm"],
                brand_guess=d["brand_guess"], fipe_price=d["fipe_price"],
                fipe_confidence=d["fipe_confidence"] or "",
                risk_flags=(d["risk_flags"].split(",") if d["risk_flags"] else []))
        compute_gaps(ad, market); score_ad(ad)
        store.conn.execute(
            "UPDATE ads SET gap_pct=?, gap_vs_market_pct=?, risk_flags=?, score=? WHERE ad_id=?",
            (ad.gap_pct, ad.gap_vs_market_pct, ",".join(ad.risk_flags), ad.score, ad.ad_id))
    store.commit()

    store.conn.execute(
        "INSERT INTO run_log VALUES(?,?,?,?,?,?,?,?,?)",
        (run_id, run_id, datetime.now(timezone.utc).isoformat(), scope,
         frags_ok, frags_fail, ads_seen, ads_new, " | ".join(errors[:50])))
    store.commit()
    n = store.export(export_prefix)
    LOG.info("FIM run %s | frags ok=%d fail=%d | anúncios novos=%d | export=%d linhas",
             run_id, frags_ok, frags_fail, ads_new, n)
    LOG.info("Revise no CSV as linhas com fipe_confidence='ambiguo'.")

# ============================================================================ #
# 9. SELFTEST (sem rede)
# ============================================================================ #

def selftest() -> int:
    ok = True
    def check(name, cond):
        nonlocal ok
        print(("PASS " if cond else "FAIL ") + name); ok = ok and cond

    check("strip_accents", strip_accents("São João") == "Sao Joao")
    check("norm", norm("Volkswagen T-Cross 1.0!") == "volkswagen t cross 1 0")
    check("to_int R$", to_int("R$ 95.900") == 95900)
    check("ad_id", ad_id_from_url(
        "https://pb.olx.com.br/x/volkswagen-t-cross-2022-1490905161") == "1490905161")
    check("year last", year_from_title("Honda Civic 2011 LXL 1.8 Aut. 2022") == 2022)
    b, m = brand_model_from_title("Nissan Kicks Advance 1.6 2022")
    check("brand/model", b == "nissan" and m == "kicks")
    url = paged_url(build_fragment_url("pb", brand="fiat"), 3, True)
    check("url params", "estado-pb" in url and "o=3" in url and "sf=1" in url and "pe=1" in url)

    # scoring: desconto moderado > desconto extremo
    a_mod = score_ad(Ad(ad_id="1", region="", uf="", title="Fiat Argo 2022",
                        price=100, fipe_price=115, fipe_confidence="ok"))  # ~13% off
    a_ext = score_ad(Ad(ad_id="2", region="", uf="", title="Fiat Argo 2022",
                        price=100, fipe_price=160, fipe_confidence="ok"))  # ~37% off
    compute_gaps(a_mod, {}); compute_gaps(a_ext, {})
    a_mod = score_ad(a_mod); a_ext = score_ad(a_ext)
    check("sino: moderado>extremo", (a_mod.score or 0) > (a_ext.score or 0))

    a_flag = compute_gaps(Ad(ad_id="3", region="", uf="", title="Gol 2010 batido",
                             price=80, fipe_price=100, fipe_confidence="ok"), {})
    a_flag = score_ad(a_flag)
    check("red flag penaliza", "palavra_risco" in a_flag.risk_flags)

    # storage em memória
    st = Store(":memory:")
    ad = Ad(ad_id="99", region="pb:ALL", uf="pb", title="Fiat Mobi 2025",
            price=60000, year=2025, model_norm="mobi")
    st.upsert_ad(ad); st.commit()
    ad2 = Ad(ad_id="99", region="pb:ALL", uf="pb", title="Fiat Mobi 2025",
             price=58000, year=2025, model_norm="mobi")
    st.upsert_ad(ad2); st.commit()
    hist = st.conn.execute("SELECT COUNT(*) FROM ads").fetchone()[0]
    check("upsert idempotente (1 linha)", hist == 1)
    st.mark_checkpoint("pb:ALL", "done", 12)
    check("checkpoint", st.checkpoint_done("pb:ALL"))

    print("\nRESULTADO:", "TUDO OK" if ok else "HÁ FALHAS")
    return 0 if ok else 1

# ============================================================================ #
# 10. CLI
# ============================================================================ #

def main(argv=None):
    p = argparse.ArgumentParser(description="Coletor OLX x FIPE resiliente")
    p.add_argument("--scope", choices=["jp_recife", "nordeste", "brasil"], default="jp_recife")
    p.add_argument("--uf", action="append", help="UF específica (repetível); usado pela matrix do Actions")
    p.add_argument("--db", default="olx_fipe.db")
    p.add_argument("--max-pages", type=int, default=OLX_PAGE_CAP)
    p.add_argument("--include-lojas", action="store_true", help="inclui anunciante profissional")
    p.add_argument("--dry-fipe", action="store_true", help="não consulta FIPE (calibração)")
    p.add_argument("--export-prefix", default="olx_fipe_ranked")
    p.add_argument("--selftest", action="store_true")
    p.add_argument("-v", "--verbose", action="store_true")
    args = p.parse_args(argv)

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s", datefmt="%H:%M:%S")

    if args.selftest:
        return selftest()

    signal.signal(signal.SIGINT, _handle_sig)
    signal.signal(signal.SIGTERM, _handle_sig)

    run(scope=args.scope, ufs=args.uf, db_path=args.db, max_pages=args.max_pages,
        only_private=not args.include_lojas, dry_fipe=args.dry_fipe,
        export_prefix=args.export_prefix)
    return 0

if __name__ == "__main__":
    sys.exit(main())
