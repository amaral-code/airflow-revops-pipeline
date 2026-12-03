"""Extrai do gerador (01) o que o sistema mostraria no fim de um dia: nada do futuro aparece."""
from functools import lru_cache
from pathlib import Path

import pandas as pd
from novatech.config import Config
from novatech.generate import generate

TABELAS = {"leads": ["lead_id", "channel"], "accounts": None, "products": None, "sales_reps": ["rep_id", "name", "region"],
           "opportunities": None, "opportunity_line_items": None, "subscriptions": None, "invoices": None, "tickets": None}


@lru_cache(maxsize=1)
def _gerar() -> dict:
    d = generate(Config())
    return {t: d[t] for t in [*TABELAS, "opportunity_stage_history"]}


def ate(dia: str) -> dict[str, pd.DataFrame]:
    noite = pd.Timestamp(dia) + pd.Timedelta(days=1)
    b = _gerar()
    d = {"products": b["products"], "sales_reps": b["sales_reps"]}
    for t, c in (("leads", "created_date"), ("accounts", "created_date"), ("opportunities", "created_date"),
                 ("subscriptions", "start_date"), ("invoices", "invoice_date"), ("tickets", "opened_at")):
        d[t] = b[t][b[t][c] < noite].copy()
    o = d["opportunities"]
    d["opportunity_line_items"] = b["opportunity_line_items"][
        b["opportunity_line_items"]["opportunity_id"].isin(o["opportunity_id"])]
    # a que ainda não tinha fechado volta para a última etapa em que entrou
    h = b["opportunity_stage_history"]
    etapa = h[h["entered_date"] < noite].groupby("opportunity_id")["stage"].last()
    futuro = o["closed_date"] >= noite
    o["stage"] = o["opportunity_id"].map(etapa)
    o.loc[futuro, "closed_date"], o.loc[futuro, "loss_reason"] = pd.NaT, None
    s = d["subscriptions"]
    futuro = s["end_date"] >= noite
    s.loc[futuro, "end_date"], s.loc[futuro, "status"] = pd.NaT, "ativa"
    t = d["tickets"]
    futuro = t["closed_at"] >= noite
    t.loc[futuro, "closed_at"], t.loc[futuro, "csat"], t.loc[futuro, "status"] = pd.NaT, pd.NA, "aberto"
    return {n: d[n][c or list(d[n].columns)] for n, c in TABELAS.items()}


def gravar(dia: str, pasta: Path) -> dict[str, int]:
    """Uma pasta por dia: rodar de novo troca os mesmos arquivos."""
    destino = pasta / dia
    destino.mkdir(parents=True, exist_ok=True)
    for n, d in (dados := ate(dia)).items():
        d.to_csv(destino / f"{n}.csv", index=False, lineterminator="\n")
    return {n: len(d) for n, d in dados.items()}
