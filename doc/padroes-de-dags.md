# Padrões de DAGs

Convenções para DAGs de produção e padrões de Airflow com Spark. Juntei o que usei em times de plataforma de dados com anotações de uma live sobre casos de uso de Spark e Airflow. O fluxo completo, do card à produção, está no [handbook](https://github.com/TASIO852/handbook-engenharia-de-dados/blob/main/capitulos/fluxo-de-entrega-e-sustentacao.md).

## Nome e organização

- Arquivo e `dag_id`: `dag_<contexto>_<tipo_de_carga>_<frequencia>.py`. Exemplos: `dag_vendas_incremental_diaria.py`, `dag_cadastros_full_semanal.py`.
- Pastas por time ou domínio: `dags/<time>/<dag>/dag.py`.
- Variáveis por ambiente em arquivo próprio: `variables/dev/<dag>.json` e `variables/prod/<dag>.json`. O código da DAG é o mesmo nos dois ambientes; muda só a variável (projeto, dataset, bucket).
- Deploy só pelo CI/CD: o PR publica na instância de dev; o merge, na de produção.

## Encadeamento padrão

Qualidade das origens antes de carregar, sempre:

```text
inicio >> qualidade_origens >> validacao >> carga >> fim
```

```python
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator

qualidade_origens = BigQueryInsertJobOperator(
    task_id="qualidade_origens",
    configuration={"query": {"query": """
        CALL `qualidade.sp.atualizada_dentro_da_tolerancia`('{prj}', 'vendas', 'pedidos', 1);
        CALL `qualidade.sp.sem_duplicidade_de_chave`('{prj}', 'vendas', 'pedidos', 'id_pedido,id_item');
    """.format(prj="{{ var.value.projeto_raw }}"), "useLegacySql": False}},
)

carga = BigQueryInsertJobOperator(
    task_id="prc_load_pedidos",
    configuration={"query": {
        "query": "CALL `{{ var.value.projeto_trusted }}.sp.prc_load_pedidos`()",
        "useLegacySql": False,
        "priority": "BATCH",
    }},
)
```

Regras da checagem de qualidade:
- **Atualização:** a origem tem que ter carga dentro da tolerância em dias. Senão a DAG para antes de gravar dado velho.
- **Duplicidade:** a chave declarada não pode repetir.
- **Parâmetro nulo se justifica** no comentário da tarefa.
- Os modelos de regra prontos estão no [qualidade-dados-ia](https://github.com/TASIO852/qualidade-dados-ia) (`atualizada_por_carga`, `sem_duplicidade_chave`).

## Dependência de outras DAGs

Tabelas de outros times precisam estar prontas antes da sua carga. Agendar "uma hora depois e torcer" gera erro diário em produção.

| Situação | Como resolver |
| --- | --- |
| Airflow 3, mesma instância | Assets: a DAG consumidora roda quando o asset da origem é atualizado |
| DAG de outra instância ou sistema | Sensor (`ExternalTaskSensor`, `HttpSensor`, `SqlSensor`) em modo deferrable, com `timeout` |
| Arquivo chegando no lake | `S3KeySensor` ou `GCSObjectExistenceSensor` na pasta de landing |

## Padrões com Spark

**Sensor de arquivo.** Um sensor espera o arquivo novo na landing do data lake. Só então o Spark processa. Evita rodar em vão e processar arquivo pela metade.

**Compactar antes de processar.** Arquivos pequenos (JSON e CSV de poucos KB que chegam o dia todo) deixam o Spark lento: cada arquivo vira uma tarefa. O padrão é:
1. o arquivo cai na landing em JSON ou CSV;
2. a cada 5 a 15 minutos, uma tarefa compacta o lote em Parquet (ou ORC/Avro) com arquivos perto de 128 MB, que é o tamanho padrão de partição de leitura do Spark;
3. o processamento de regra de negócio lê só a zona compactada.

**Pipeline ponta a ponta.** O Airflow agenda e orquestra; ferramentas de ingestão (Airbyte, DMS, Fivetran, NiFi) trazem os dados; o Spark aplica a lógica em escala; o resultado vai para um formato de lakehouse (Iceberg, Delta) e é servido por um motor SQL (Athena, BigQuery, Trino, Databricks SQL). O formato de lakehouse dá transações ACID, time travel e cargas incrementais sem recriar tabela.

## Antes de abrir o PR

- [ ] Nome no padrão e variáveis de dev e prod.
- [ ] Tarefa de qualidade antes da carga.
- [ ] Dependências por Asset ou sensor, sem horário "chutado".
- [ ] `retries`, `retry_delay` e `on_failure_callback` definidos.
- [ ] Rodou na instância de dev; print da execução anexado ao card.
