#!/usr/bin/env python3
"""Junta os shards por UF (artifacts do Actions) num banco mestre, recalcula
mediana de mercado + score globalmente e exporta o ranking nacional."""
import glob, sqlite3, sys
from olx_fipe_pipeline import Store, Ad, compute_gaps, score_ad, LOG
import logging
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

def merge(master_path="olx_fipe_master.db", shard_glob="shards/**/*.db", prefix="olx_fipe_ranked"):
    master = Store(master_path)
    shards = glob.glob(shard_glob, recursive=True)
    LOG.info("merge de %d shards", len(shards))
    for sp in shards:
        try:
            master.conn.execute("ATTACH DATABASE ? AS s", (sp,))
            master.conn.execute("INSERT OR REPLACE INTO ads SELECT * FROM s.ads")
            master.conn.execute("INSERT OR IGNORE INTO price_history SELECT * FROM s.price_history")
            master.conn.execute("INSERT OR REPLACE INTO fipe_cache SELECT * FROM s.fipe_cache")
            master.conn.commit()
            master.conn.execute("DETACH DATABASE s")
            LOG.info("ok %s", sp)
        except Exception as e:
            LOG.error("falha em %s: %s (segue)", sp, e)
            try: master.conn.execute("DETACH DATABASE s")
            except Exception: pass

    LOG.info("recalculando mediana + score global...")
    market = master.market_median()
    cols = [d[0] for d in master.conn.execute("SELECT * FROM ads LIMIT 1").description]
    for row in list(master.conn.execute("SELECT * FROM ads")):
        d = dict(zip(cols, row))
        ad = Ad(ad_id=d["ad_id"], region=d["region"], uf=d["uf"], title=d["title"],
                price=d["price"], old_price=d["old_price"], year=d["year"],
                mileage_km=d["mileage_km"], model_norm=d["model_norm"],
                brand_guess=d["brand_guess"], fipe_price=d["fipe_price"],
                fipe_confidence=d["fipe_confidence"] or "",
                risk_flags=(d["risk_flags"].split(",") if d["risk_flags"] else []))
        compute_gaps(ad, market); score_ad(ad)
        master.conn.execute(
            "UPDATE ads SET gap_pct=?, gap_vs_market_pct=?, risk_flags=?, score=? WHERE ad_id=?",
            (ad.gap_pct, ad.gap_vs_market_pct, ",".join(ad.risk_flags), ad.score, ad.ad_id))
    master.commit()
    n = master.export(prefix)
    LOG.info("mestre pronto: %d anúncios rankeados -> %s.csv/.parquet", n, prefix)

if __name__ == "__main__":
    merge()
