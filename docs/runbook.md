# Runbook

## Rotina

Todo dia às 6h de Brasília, `revops_diario` processa a véspera: extrair, conferir volume, carregar, dbt da camada limpa,
conferir o MRR, dbt da estrela, enviar o resumo. Um e-mail de resumo por dia. Falha só avisa depois das tentativas.

## Chegou um e-mail "FALHA em ..."

| Tarefa | O que quer dizer | O que fazer |
| --- | --- | --- |
| `conferir_volume` | uma tabela veio vazia ou encolheu mais de 1% | não tente de novo: veja a origem. Se encolheu de verdade (limpeza), rode o dia à mão depois de confirmar |
| `carregar` | arquivo faltando ou banco fora, depois de 3 tentativas | a carga é uma transação: o bruto ficou como estava. Corrija e rode o dia de novo |
| `dbt_limpo` | teste da camada limpa falhou (nome no e-mail) ou dbt não rodou | teste: o dado está errado, veja o runbook do 07. Não rodou: veja o log da tarefa |
| `conferir_mrr` | o MRR da carga nova mudou mais de 20% em relação ao último resumo da semana, ou não dá para ler | a estrela **não** foi refeita: o painel mostra o dia anterior. Confirme com o financeiro antes de rodar de novo |
| `dbt_estrela` | teste da estrela, erro de dado ou dbt fora | igual ao `dbt_limpo` |
| `enviar_resumo` | servidor de e-mail fora | o resumo não foi marcado como enviado; a próxima tentativa manda |

Se o servidor de e-mail estiver fora, o aviso de falha também não sai: o erro fica no log da tarefa.

## Rodar um dia à mão

```bash
docker compose exec airflow airflow dags trigger revops_diario --conf '{"dia": "2026-08-31"}'
```

Rodar o mesmo dia de novo dá os mesmos números e não manda e-mail repetido. Voltar no tempo refaz o fato incremental.

## O MRR mudou de verdade mais de 20%

A conferência compara com o resumo anterior mais próximo da última semana. Para aceitar um salto real (uma aquisição,
por exemplo), rode o dia à mão com a mudança confirmada e registre o motivo; não mude o limite para um dia só.

## Atualizar o projeto 07

O 07 entra em versão fixa (`Dockerfile` e CI). Para trocar: mude a tag nos dois lugares, rode `pytest` e os cenários
(`python tests/cenarios.py` com o `docker compose` no ar). Uma regra nova no 07 pode mudar de camada um teste.
