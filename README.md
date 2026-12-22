# Brazil Credit Intelligence

Estudo de ponta a ponta sobre o crédito agregado no Brasil. O projeto transforma séries mensais do Banco Central em tabelas analíticas, avalia a previsão de carteira e apresenta os resultados em uma API e em um relatório Power BI.

[Começar pela demonstração](docs/REPRODUCAO.md) · [Abrir os notebooks](notebooks/README.md) · [Explorar os componentes](docs/COMPONENTES.md) · [Histórico do projeto](docs/HISTORICO.md)

## Arquitetura

![Diagrama da arquitetura. Dados SGS e SCR do Banco Central passam por Bronze em Python e JSON, Silver em Parquet e Gold em dbt e DuckDB. O Airflow orquestra as etapas. Os produtos abastecem notebooks e MLflow, FastAPI e, pelo Azure Blob, Power BI.](docs/assets/infrastructure/credit-pipeline.png)

[Ver o fluxo animado](docs/assets/infrastructure/credit-pipeline.gif) · [Diagramas Mermaid e orquestração](docs/architecture/PIPELINE.md)

O processamento é local e mensal. Bronze preserva as respostas de origem, Silver valida os contratos e Gold organiza as tabelas de consumo. Os manifests registram competências, versões e hashes.

## Código e documentação

| Área | Onde explorar |
| --- | --- |
| Engenharia de dados | [Coleta SGS e SCR](src/ingestion), [validação](src/validation) e [transformações Silver](src/transformation) |
| Analytics Engineering | [Modelos dbt SGS](analytics/dbt_sgs) e [modelos dbt SCR](analytics/dbt) |
| Orquestração | [Três DAGs Airflow](airflow/dags) e [módulos de execução](src/orchestration) |
| EDA e forecasting | [Dez notebooks](notebooks/README.md), [módulos de forecasting](src/forecasting) e [resultados retrospectivos](docs/DATA_SCIENCE.md) |
| MLOps e API | [MLflow e empacotamento](src/mlops), [monitoramento](src/monitoring) e [FastAPI](src/api) |
| Business Intelligence | [Power Query](bi/power_query), [medidas DAX](bi/dax) e [preparação do lote BI](bi/validation) |
| Qualidade | [Testes](tests) e [guia dos perfis](docs/COMPONENTES.md) |

## Reproduzir o núcleo local

O perfil validado usa **Windows x64 e CPython 3.14.0**. Clone este repositório ou baixe o [ZIP da edição com fixture SGS](https://github.com/thiago9852/brazil-credit-intelligence/releases/tag/v0.1.0). O [guia de reprodução](docs/REPRODUCAO.md) cobre a instalação pelo PyPI e o comando da demonstração.

O ensaio local processa uma observação sintética do Bronze ao Gold, com **12 modelos dbt e 33 testes dbt aprovados**. A suíte básica tem **77 testes Python**, aprovados nos modos fonte e wheel. O [guia dos componentes](docs/COMPONENTES.md) detalha os requisitos dos serviços e dos notebooks históricos.

## Evidência de BI

![Página Visão geral do relatório do Power BI com os indicadores históricos de crédito agregado.](docs/assets/dashboard/02-market-overview.png)

O painel mostra resultados históricos. Os notebooks de forecasting documentam uma avaliação retrospectiva do saldo mensal da carteira, com baselines e horizontes de um a três meses. A avaliação usa dados revisados.

[Licença MIT](LICENSE) · [Proveniência e fontes do Banco Central](PROVENIENCIA.md)
