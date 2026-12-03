"""Roda a DAG num Airflow de verdade e provoca as falhas. Usado pelo CI dentro do Docker.

AIRFLOW_CMD é como chamar o airflow; MAILPIT, o endereço da caixa; BANCO_PARA e BANCO_VOLTA, os comandos do banco.
"""
import json
import os
import shlex
import subprocess
import time
import urllib.request
import uuid
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import psycopg

AIRFLOW = shlex.split(os.environ.get("AIRFLOW_CMD", "airflow"))
MAILPIT = os.environ.get("MAILPIT", "http://localhost:8025")


def airflow(*a) -> str:
    r = subprocess.run([*AIRFLOW, *a], capture_output=True, text=True)
    assert r.returncode == 0, r.stdout[-1500:] + r.stderr[-1500:]
    return r.stdout


def json_de(saida: str):
    return json.loads(saida[min(i for i in (saida.find("[{"), saida.find("[]")) if i >= 0):])


def disparar(dia: str) -> str:
    run = f"teste_{dia}_{uuid.uuid4().hex[:6]}"
    airflow("dags", "trigger", "revops_diario", "--run-id", run, "--conf", json.dumps({"dia": dia}))
    return run


def tarefas(run: str) -> dict[str, str]:
    return {t["task_id"]: t["state"] for t in json_de(airflow("tasks", "states-for-dag-run", "revops_diario", run, "-o", "json"))}


def esperar(run: str, limite: int = 420) -> dict[str, str]:
    fim = time.time() + limite
    while time.time() < fim:
        runs = {r["run_id"]: r["state"] for r in json_de(airflow("dags", "list-runs", "revops_diario", "-o", "json"))}
        if runs.get(run) in ("success", "failed"):
            return tarefas(run)
        time.sleep(4)
    raise AssertionError(f"{run} não terminou: {tarefas(run)}")


def caixa() -> list[str]:
    with urllib.request.urlopen(f"{MAILPIT}/api/v1/messages?limit=100") as r:
        return [m["Subject"] for m in json.load(r)["messages"]]


def novos(desde: int) -> list[str]:
    c = caixa()
    return c[: len(c) - desde]


def sql(q: str):
    with psycopg.connect() as con:
        return con.execute(q).fetchall() if q.startswith("select") else con.execute(q)


def main() -> None:
    # ao despausar, o Airflow cria a execução agendada mais recente: é a da véspera, e vem antes das outras
    airflow("dags", "unpause", "revops_diario")
    for _ in range(60):
        agendadas = [r for r in json_de(airflow("dags", "list-runs", "revops_diario", "-o", "json")) if r["run_id"].startswith("scheduled")]
        if agendadas:
            break
        time.sleep(3)
    t = esperar(agendadas[0]["run_id"])
    vespera = datetime.fromisoformat(agendadas[0]["run_after"]).astimezone(ZoneInfo("America/Sao_Paulo")) - timedelta(days=1)
    assert set(t.values()) == {"success"} and caixa() == [f"Resumo {vespera:%Y-%m-%d}"], (t, caixa())
    print("0. agendada: processou a véspera")
    inicio = len(caixa())

    t = esperar(disparar("2026-08-31"))
    assert set(t.values()) == {"success"}, t
    assert novos(inicio) == ["Resumo 2026-08-31"], caixa()
    print("1. dia normal: 8 tarefas e um e-mail")

    t = esperar(disparar("2026-08-31"))
    assert set(t.values()) == {"success"} and novos(inicio) == ["Resumo 2026-08-31"], (t, caixa())
    print("2. mesmo dia de novo: nenhum e-mail repetido")

    sql("update controle.cargas set linhas = linhas * 2 where tabela = 'tickets'")
    t = esperar(disparar("2026-09-01"))
    assert t["conferir_volume"] == "failed" and t["carregar"] == "upstream_failed" and t["enviar_resumo"] == "upstream_failed", t
    assert len(caixa()) == inicio + 2 and caixa()[0].startswith("FALHA em conferir_volume"), caixa()
    assert sql("select count(*) from controle.cargas where dia = '2026-09-01'") == [(0,)]
    sql("update controle.cargas set linhas = linhas / 2 where tabela = 'tickets'")
    print("3. tabela encolhida: parou antes da carga e avisou uma vez, sem nova tentativa")

    subprocess.run(os.environ["BANCO_PARA"], shell=True, check=True)
    run = disparar("2026-09-01")
    for _ in range(40):
        time.sleep(3)
        if tarefas(run).get("conferir_volume") == "up_for_retry":
            break
    else:
        raise AssertionError(f"não houve nova tentativa: {tarefas(run)}")
    subprocess.run(os.environ["BANCO_VOLTA"], shell=True, check=True)
    t = esperar(run)
    assert set(t.values()) == {"success"}, t
    assert caixa()[0] == "Resumo 2026-09-01" and len(caixa()) == inicio + 3, caixa()
    print("4. banco fora do ar: tentou de novo, terminou e não deu alarme falso")


if __name__ == "__main__":
    main()
