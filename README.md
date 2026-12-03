# Pipeline de RevOps com Airflow · NovaTech

[![CI](https://github.com/amaral-code/airflow-revops-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/amaral-code/airflow-revops-pipeline/actions/workflows/ci.yml) [![Release](https://github.com/amaral-code/airflow-revops-pipeline/actions/workflows/release.yml/badge.svg)](https://github.com/amaral-code/airflow-revops-pipeline/actions/workflows/release.yml)

[English below](#english)

Todo dia às 6h de Brasília, o Airflow extrai a véspera, confere, carrega, roda o [warehouse em dbt](https://github.com/amaral-code/dbt-novatech-warehouse) (07) e manda um resumo por e-mail. As falhas são provocadas de propósito, num Airflow de verdade. Os dados são sintéticos, do [gerador](https://github.com/amaral-code/novatech-data-generator) (01); a NovaTech é fictícia. É o projeto 08 da série.

## Problema

Um script agendado funciona até o dia em que o banco cai, o arquivo chega pela metade ou alguém roda duas vezes. Aí o número errado chega no painel, ou o e-mail chega dobrado.

## Solução

```mermaid
flowchart LR
    D[escolher_dia] --> E[extrair] --> V[conferir_volume] --> C[carregar] --> L[dbt_limpo] --> S[dbt_estrela] --> M[conferir_mrr] --> R[enviar_resumo]
```

| Decisão | Motivo |
| --- | --- |
| Cada tarefa pode repetir | a extração de um dia é sempre igual, e a carga é uma transação só |
| Falha de infraestrutura tenta 3 vezes, com espera crescente | banco fora do ar costuma voltar |
| Dado errado não tenta de novo | continua errado, e o aviso sai na hora |
| Conferência **antes** da carga | tabela vazia ou que encolheu mais de 1% não entra |
| `max_active_runs=1` | dois dias ao mesmo tempo disputariam o mesmo schema |
| Um e-mail por dia | só se repete se o texto mudar |
| dbt em ambiente próprio | as dependências dele brigam com as do Airflow |

## Resultado

Cinco situações, rodadas num Airflow 3.4 com [`tests/cenarios.py`](tests/cenarios.py):

| Situação | O que aconteceu |
| --- | --- |
| execução agendada | processou a véspera e mandou 1 e-mail |
| dia pedido à mão (31/08/2026) | 8 tarefas, 1 e-mail |
| o mesmo dia outra vez | 8 tarefas, **nenhum e-mail repetido** |
| tabela de chamados pela metade | parou antes da carga, 1 aviso, nenhuma nova tentativa |
| banco fora do ar | esperou, tentou de novo, terminou e **não deu alarme falso** |

Voltar no tempo também funciona: o fato incremental do 07 não apaga o que veio depois, então o pipeline percebe e o refaz. Rodar 31/08, 01/09 e 31/08 de novo dá os mesmos números do começo.

O resumo do último dia, 30/11/2026:

```text
NovaTech, resumo de 2026-11-30

MRR: R$ 929.329 em 390 contas
MRR cancelado no dia: R$ 1.290
Oportunidades ganhas: 1 (R$ 22.212 por ano); perdidas: 1
Chamados novos: 5; abertos: 4
```

## Limites

- **A extração é simulada** a partir do gerador: não há API, limite de requisição nem dado que chega atrasado.
- **O dado escrito antes da falha fica.** Se o MRR saltar, o resumo não sai, mas a estrela já foi atualizada.
- **Entre mandar o e-mail e marcar como enviado** há um instante: uma queda ali pode repetir o e-mail.
- **Se o servidor de e-mail cair, o aviso de falha também não sai.** Fica no log da tarefa.
- **`airflow standalone`** serve para uma máquina só. Em produção, cada parte do Airflow roda separada.
- **Os dados acabam em 30/11/2026:** depois disso, o resumo mostra o mesmo estado.

## CI/CD

| Workflow | Quando | O que faz |
| --- | --- | --- |
| CI | push e pull request | ruff, 9 testes com PostgreSQL e dbt, e os 5 cenários no Docker |
| Release | tag `v*` | constrói a imagem, confere a DAG e publica no GHCR com a release |
| Dependabot | todo mês | pull request de dependências, testado pelo CI |

## Como usar

```bash
docker compose up -d --build
# Airflow em http://localhost:8080 e a caixa de e-mail em http://localhost:8025
docker compose exec airflow airflow dags unpause revops_diario
docker compose exec airflow airflow dags trigger revops_diario --conf '{"dia": "2026-08-31"}'
```

As portas abrem só neste computador, e as senhas do `docker-compose.yml` são de teste: não use em servidor.

---

## English

Daily RevOps pipeline for NovaTech, a fictional B2B SaaS (synthetic data), orchestrated with **Apache Airflow 3.4**: extract the previous day, check volume, load, build the [dbt warehouse](https://github.com/amaral-code/dbt-novatech-warehouse) layer by layer, check MRR and email a summary. Project 08 of a series.

**Result.** Five situations were exercised on a real Airflow: scheduled run, manual run, the same day twice (no duplicate email), a truncated table (stopped before load, one alert, no retry) and the warehouse down (retried, finished, no false alarm). Going back in time rebuilds the incremental fact and gives the same numbers. Infrastructure failures are retried with exponential backoff; bad data is not. `docker compose up` brings everything, with a local mailbox.

## Licença · License

MIT
