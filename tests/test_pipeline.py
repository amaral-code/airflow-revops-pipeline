import os
import shutil

import pandas as pd
import psycopg
import pytest

from pipeline import banco, extrair, resumo, warehouse

DIA = "2026-08-31"


@pytest.fixture(autouse=True)
def limpo():
    with psycopg.connect() as con:
        con.execute("drop schema if exists controle cascade")


@pytest.fixture
def caixa(monkeypatch):
    enviados = []
    monkeypatch.setattr(resumo, "email", lambda assunto, texto: enviados.append((assunto, texto)))
    return enviados


def rodar(dia, pasta):
    linhas = extrair.gravar(dia, pasta)
    banco.conferir(linhas, dia)
    banco.carregar(dia, pasta)
    refazer = banco.precisa_refazer(dia)
    warehouse.construir("limpo", dia)
    warehouse.construir("estrela", dia, refazer)
    m = resumo.medir(dia)
    resumo.conferir_mrr(dia, m)
    return m, resumo.enviar(dia, m)


def test_nada_do_futuro_na_extracao():
    d, noite = extrair.ate(DIA), pd.Timestamp(DIA) + pd.Timedelta(days=1)
    for t in d:
        for c in d[t].select_dtypes("datetime"):
            if c != "expected_close_date":
                assert (d[t][c].dropna() < noite).all(), (t, c)


def test_estado_do_dia_e_coerente():
    d = extrair.ate(DIA)
    o, s, t = d["opportunities"], d["subscriptions"], d["tickets"]
    assert (o["stage"].str.startswith("Fechada") == o["closed_date"].notna()).all()
    assert ((s["status"] == "cancelada") == s["end_date"].notna()).all()
    assert ((t["status"] == "aberto") == t["closed_at"].isna()).all()
    assert not t.loc[t["status"] == "aberto", "csat"].notna().any()


def test_ultimo_dia_e_igual_ao_gerador():
    d, b = extrair.ate("2026-11-30"), extrair._gerar()
    for t in ("opportunities", "subscriptions", "invoices", "opportunity_line_items"):
        pd.testing.assert_frame_equal(d[t].reset_index(drop=True), b[t].reset_index(drop=True), check_dtype=False)


def test_dias_seguidos_volta_no_tempo_e_repeticao(tmp_path, caixa):
    primeiro, enviou = rodar(DIA, tmp_path)
    assert enviou and primeiro["contas"] > 300
    assert rodar("2026-09-01", tmp_path)[1]
    # o mesmo dia de novo: mesmos números e nenhum e-mail repetido
    assert rodar("2026-09-01", tmp_path)[1] is False
    # volta: o fato incremental não pode guardar chamado do futuro
    assert banco.precisa_refazer(DIA)
    de_novo, enviou = rodar(DIA, tmp_path)
    assert de_novo == primeiro and enviou is False and len(caixa) == 2


def test_tabela_que_encolhe_ou_vem_vazia_nao_e_carregada(tmp_path):
    linhas = extrair.gravar(DIA, tmp_path)
    banco.carregar(DIA, tmp_path)
    for ruim in ({"tickets": linhas["tickets"] // 2}, {"tickets": 0}):
        with pytest.raises(banco.CargaSuspeita, match="tickets"):
            banco.conferir(linhas | ruim, "2026-09-01")
    banco.conferir(linhas, "2026-09-01")


def test_carga_pela_metade_volta_atras(tmp_path):
    extrair.gravar(DIA, tmp_path)
    banco.carregar(DIA, tmp_path)
    extrair.gravar("2026-09-01", tmp_path)
    (tmp_path / "2026-09-01" / "tickets.csv").unlink()
    with psycopg.connect() as con:
        antes = con.execute("select count(*) from bruto.leads").fetchone()
    with pytest.raises(FileNotFoundError):
        banco.carregar("2026-09-01", tmp_path)
    with psycopg.connect() as con:
        assert con.execute("select count(*) from bruto.leads").fetchone() == antes
        assert con.execute("select count(*) from controle.cargas where dia = '2026-09-01'").fetchone() == (0,)


def test_dbt_diz_qual_teste_falhou(tmp_path):
    extrair.gravar(DIA, tmp_path)
    shutil.copytree(tmp_path / DIA, tmp_path / "ruim")
    arq = tmp_path / "ruim" / "tickets.csv"
    t = pd.read_csv(arq, dtype=str)
    t.loc[0, "account_id"] = "ACC-X"
    t.to_csv(arq, index=False)
    os.replace(tmp_path / DIA, tmp_path / "bom")
    os.replace(tmp_path / "ruim", tmp_path / DIA)
    banco.carregar(DIA, tmp_path)
    with pytest.raises(warehouse.TestesFalharam, match="relationships_lim_tickets"):
        warehouse.construir("limpo", DIA)


def test_mrr_que_salta_para_o_envio(caixa):
    m = {"mrr": 1000, "contas": 1, "ganhas": 0, "valor_ganho": 0, "perdidas": 0, "chamados_novos": 0, "chamados_abertos": 0,
         "mrr_cancelado": 0}
    resumo.conferir_mrr(DIA, m)
    assert resumo.enviar(DIA, m)
    resumo.conferir_mrr("2026-09-01", m | {"mrr": 1199})
    with pytest.raises(banco.CargaSuspeita, match="MRR"):
        resumo.conferir_mrr("2026-09-01", m | {"mrr": 700})


def test_falha_no_email_nao_marca_como_enviado(monkeypatch):
    def quebra(*a):
        raise OSError("sem servidor")
    monkeypatch.setattr(resumo, "email", quebra)
    m = {"mrr": 1, "contas": 1, "ganhas": 0, "valor_ganho": 0, "perdidas": 0, "chamados_novos": 0, "chamados_abertos": 0, "mrr_cancelado": 0}
    with pytest.raises(OSError):
        resumo.enviar(DIA, m)
    # sem marca de enviado, a próxima tentativa manda
    enviados = []
    monkeypatch.setattr(resumo, "email", lambda *a: enviados.append(a))
    assert resumo.enviar(DIA, m) and len(enviados) == 1
