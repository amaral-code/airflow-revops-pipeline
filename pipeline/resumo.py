"""Conferência do MRR, resumo do dia e o envio por e-mail."""
import os
import smtplib
from email.message import EmailMessage

import psycopg

from .banco import CargaSuspeita, preparar


def _reais(v) -> str:
    return f"R$ {v:,.0f}".replace(",", ".")


def medir(dia: str) -> dict:
    with psycopg.connect(options="-c search_path=estrela") as con:
        def um(sql):
            return con.execute(sql, {"dia": dia}).fetchone()
        mrr, contas = um("select coalesce(sum(mrr), 0), count(distinct conta_id) from fct_assinaturas where ativa")
        ganhas, valor = um("select count(*), coalesce(sum(valor_anual), 0) from fct_oportunidades where ganha and fechada_em = %(dia)s")
        perdidas, = um("select count(*) from fct_oportunidades where not ganha and fechada_em = %(dia)s")
        novos, = um("select count(*) from fct_tickets where aberto_dia = %(dia)s")
        abertos, = um("select count(*) from fct_tickets where status = 'aberto'")
        cancelou, = um("select coalesce(sum(mrr), 0) from fct_assinaturas where fim = %(dia)s")
    return {"mrr": mrr, "contas": contas, "ganhas": ganhas, "valor_ganho": valor, "perdidas": perdidas,
            "chamados_novos": novos, "chamados_abertos": abertos, "mrr_cancelado": cancelou}


def mrr_limpo(dia: str) -> dict:
    """O MRR da carga nova, lido da camada limpa (views sobre o bruto), antes de a estrela ser refeita.

    Conferir na estrela era tarde: quando o salto era pego, o painel já mostrava o número novo.
    """
    try:
        with psycopg.connect() as con:
            return {"mrr": con.execute("select coalesce(sum(mrr), 0) from limpo.lim_assinaturas where fim is null").fetchone()[0]}
    except psycopg.errors.DataError as e:
        # texto no lugar do valor: é o dado, não o banco
        raise CargaSuspeita(f"MRR ilegível na carga de {dia}: {e}") from e


def conferir_mrr(dia: str, m: dict, limite: float = 0.20) -> None:
    """Compara com o resumo anterior mais próximo, se ele for da última semana."""
    with psycopg.connect() as con, con.cursor() as cur:
        preparar(cur)
        cur.execute("select mrr from controle.resumos where dia < %s and dia >= %s::date - 7 order by dia desc limit 1", [dia, dia])
        antes = cur.fetchone()
    if antes and antes[0] and abs(m["mrr"] / antes[0] - 1) > limite:
        raise CargaSuspeita(f"MRR foi de {_reais(antes[0])} para {_reais(m['mrr'])}")


def escrever(dia: str, m: dict) -> str:
    return "\n".join([
        f"NovaTech, resumo de {dia}", "",
        f"MRR: {_reais(m['mrr'])} em {m['contas']} contas",
        f"MRR cancelado no dia: {_reais(m['mrr_cancelado'])}",
        f"Oportunidades ganhas: {m['ganhas']} ({_reais(m['valor_ganho'])} por ano); perdidas: {m['perdidas']}",
        f"Chamados novos: {m['chamados_novos']}; abertos: {m['chamados_abertos']}", ""])


def email(assunto: str, texto: str) -> None:
    msg = EmailMessage()
    msg["Subject"], msg["From"] = assunto, os.environ.get("AVISO_DE", "pipeline@novatech.example")
    msg["To"] = os.environ.get("AVISO_PARA", "equipe@novatech.example")
    msg.set_content(texto)
    with smtplib.SMTP(os.environ.get("SMTP_HOST", "localhost"), int(os.environ.get("SMTP_PORT", "1025")), timeout=20) as s:
        s.send_message(msg)


def enviar(dia: str, m: dict) -> bool:
    """Um e-mail por dia. Rodar de novo só reenvia se o texto mudou."""
    texto = escrever(dia, m)
    with psycopg.connect() as con, con.cursor() as cur:
        preparar(cur)
        cur.execute("select texto from controle.resumos where dia = %s and enviado_em is not null", [dia])
        if cur.fetchone() == (texto,):
            return False
        email(f"Resumo {dia}", texto)
        cur.execute("insert into controle.resumos (dia, mrr, contas, texto, enviado_em) values (%s, %s, %s, %s, now()) "
                    "on conflict (dia) do update set mrr = excluded.mrr, contas = excluded.contas, texto = excluded.texto, "
                    "enviado_em = now()", [dia, m["mrr"], m["contas"], texto])
    return True
