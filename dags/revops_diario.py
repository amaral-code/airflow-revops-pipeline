"""Todo dia às 6h de Brasília: extrai a véspera, confere, carrega, roda o dbt, confere o MRR antes de publicar e manda o resumo."""
import os
from datetime import datetime, timedelta
from pathlib import Path

import pendulum
from airflow.sdk import Param, dag, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException

FUSO = pendulum.timezone("America/Sao_Paulo")
PASTA = Path(os.environ.get("PIPELINE_DADOS", "/opt/airflow/dados"))
ESPERA = timedelta(seconds=int(os.environ.get("PIPELINE_ESPERA", "120")))


def _sem_nova_tentativa(funcao, *args):
    """Dado errado continua errado: só falha de infraestrutura merece nova tentativa."""
    from pipeline.banco import CargaSuspeita
    from pipeline.warehouse import TestesFalharam
    try:
        return funcao(*args)
    except (CargaSuspeita, TestesFalharam) as e:
        raise AirflowFailException(str(e)) from e


def avisar_falha(context) -> None:
    """Só na falha final, depois das tentativas. Se o e-mail também cair, o erro original fica no log."""
    from pipeline.resumo import email
    ti = context["task_instance"]
    erro = str(context.get("exception"))[:1500]
    try:
        email(f"FALHA em {ti.task_id} ({ti.run_id})", f"Tentativa {ti.try_number}.\n\n{erro}\n\nO resumo do dia não foi enviado.\n")
    except OSError as e:
        print("o aviso de falha não saiu:", e)


@dag(
    schedule="0 6 * * *",
    start_date=pendulum.datetime(2026, 1, 1, tz=FUSO),
    catchup=False,
    max_active_runs=1,  # dois dias ao mesmo tempo disputariam o mesmo schema bruto
    params={"dia": Param("", type="string", description="AAAA-MM-DD; vazio é a véspera da execução")},
    default_args={"retries": 3, "retry_delay": ESPERA, "retry_exponential_backoff": True,
                  "execution_timeout": timedelta(minutes=15), "on_failure_callback": avisar_falha},
    tags=["revops"],
    doc_md=__doc__,
)
def revops_diario():
    @task
    def escolher_dia() -> str:
        c = get_current_context()
        pedido = c["params"]["dia"]
        if pedido:
            try:
                return datetime.strptime(pedido, "%Y-%m-%d").strftime("%Y-%m-%d")
            except ValueError as e:
                raise AirflowFailException(f"dia inválido: {pedido!r}") from e
        return (c["dag_run"].run_after.astimezone(FUSO) - timedelta(days=1)).strftime("%Y-%m-%d")

    @task
    def extrair(dia: str) -> dict:
        from pipeline import extrair
        return extrair.gravar(dia, PASTA)

    @task
    def conferir_volume(dia: str, linhas: dict) -> None:
        from pipeline import banco
        _sem_nova_tentativa(banco.conferir, linhas, dia)

    @task
    def carregar(dia: str) -> None:
        from pipeline import banco
        banco.carregar(dia, PASTA)

    @task
    def dbt_limpo(dia: str) -> None:
        from pipeline import warehouse
        _sem_nova_tentativa(warehouse.construir, "limpo", dia)

    @task
    def dbt_estrela(dia: str) -> None:
        from pipeline import banco, warehouse
        _sem_nova_tentativa(warehouse.construir, "estrela", dia, banco.precisa_refazer(dia))

    @task
    def conferir_mrr(dia: str) -> None:
        # antes da estrela: o painel lê a estrela, e um salto pego depois já teria sido publicado
        from pipeline import resumo
        _sem_nova_tentativa(lambda: resumo.conferir_mrr(dia, resumo.mrr_limpo(dia)))

    @task
    def enviar_resumo(dia: str) -> bool:
        from pipeline import resumo
        return resumo.enviar(dia, resumo.medir(dia))

    dia = escolher_dia()
    (conferir_volume(dia, extrair(dia)) >> carregar(dia) >> dbt_limpo(dia) >> conferir_mrr(dia)
     >> dbt_estrela(dia) >> enviar_resumo(dia))


revops_diario()
