"""Carga do schema bruto e o controle do que já foi feito. A conexão vem das variáveis PG*."""
from pathlib import Path

import psycopg

from .extrair import TABELAS


class CargaSuspeita(Exception):
    """O arquivo chegou, mas não parece certo. Tentar de novo não resolve."""


def preparar(cur) -> None:
    # duas primeiras cargas ao mesmo tempo brigariam pelo "create if not exists"
    cur.execute("select pg_advisory_xact_lock(8)")
    cur.execute("create schema if not exists bruto; create schema if not exists controle")
    cur.execute("create table if not exists controle.cargas (dia date, tabela text, linhas int, "
                "carregado_em timestamptz default now(), primary key (dia, tabela))")
    cur.execute("create table if not exists controle.resumos (dia date primary key, mrr numeric, contas int, "
                "texto text, enviado_em timestamptz)")


def conferir(linhas: dict[str, int], dia: str, queda: float = 0.01) -> None:
    """Antes de carregar: nenhuma tabela vazia, e nenhuma menor que na carga do dia anterior mais próximo."""
    with psycopg.connect() as con, con.cursor() as cur:
        preparar(cur)
        cur.execute("select tabela, linhas from controle.cargas where dia = "
                    "(select max(dia) from controle.cargas where dia < %s)", [dia])
        antes = dict(cur.fetchall())
    erros = [f"{t}: vazia" for t, n in linhas.items() if n == 0]
    erros += [f"{t}: {n} linhas, eram {antes[t]}" for t, n in linhas.items() if n and n < antes.get(t, 0) * (1 - queda)]
    if erros:
        raise CargaSuspeita("; ".join(erros))


def carregar(dia: str, pasta: Path) -> None:
    """Tudo numa transação: se uma tabela falha, o bruto fica como estava."""
    with psycopg.connect() as con, con.cursor() as cur:
        preparar(cur)
        for t in TABELAS:
            arquivo = pasta / dia / f"{t}.csv"
            with arquivo.open(encoding="utf-8") as f:
                colunas = [c.strip() for c in f.readline().split(",")]
                tipos = ", ".join(f'"{c}" text' for c in colunas)
                nomes = ", ".join(f'"{c}"' for c in colunas)
                cur.execute(f"create table if not exists bruto.{t} ({tipos})")
                cur.execute(f"truncate bruto.{t}")
                with cur.copy(f"copy bruto.{t} ({nomes}) from stdin with (format csv)") as copia:
                    while bloco := f.read(1 << 16):
                        copia.write(bloco)
            cur.execute("insert into controle.cargas (dia, tabela, linhas) select %s, %s, count(*) from bruto." + t
                        + " on conflict (dia, tabela) do update set linhas = excluded.linhas, carregado_em = now()", [dia, t])


def precisa_refazer(dia: str) -> bool:
    """Voltar no tempo: o incremental do 07 não apaga o que veio depois, então o fato é refeito."""
    with psycopg.connect() as con:
        if not con.execute("select to_regclass('estrela.fct_tickets') is not null").fetchone()[0]:
            return False
        return con.execute("select coalesce(max(atualizado_em) >= %s::date + 1, false) from estrela.fct_tickets", [dia]).fetchone()[0]
