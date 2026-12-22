# Brazil Credit Intelligence

**Engenharia de dados e análise de crédito agregado no Brasil.** O projeto acompanha saldos e condições de crédito publicados pelo Banco Central. Ele demonstra como transformar fontes mensais com granularidades diferentes em produtos analíticos rastreáveis para uma instituição financeira fictícia.

[Reproduzir a demonstração](docs/REPRODUCAO.md) · [Explorar o pipeline](docs/architecture/PIPELINE.md) · [Histórico de desenvolvimento](docs/HISTORICO.md) · [Baixar a release v0.1.0](https://github.com/thiago9852/brazil-credit-intelligence/releases/tag/v0.1.0)

## Como os dados percorrem a arquitetura

![Fluxo animado do Banco Central ao Power BI. Python organiza JSON em Bronze, valida Parquet em Silver e materializa Gold com dbt e DuckDB. O Airflow orquestra as etapas e os produtos seguem para análise, API e BI.](docs/assets/infrastructure/credit-pipeline.gif)

[Versão estática do diagrama](docs/assets/infrastructure/credit-pipeline.png)

A arquitetura do estudo executa o processamento localmente. A Bronze preserva as respostas originais, a Silver valida contratos e tipos, e a Gold materializa tabelas de consumo. O Airflow coordena três DAGs manuais, e o Azure Blob armazena snapshots privados. O Power BI consome os produtos preparados para seu modelo semântico. O [diagrama editável](docs/architecture/PIPELINE.md) detalha os caminhos de dados e orquestração.

## Rode o projeto localmente

**Ambiente validado** · Windows x64 com CPython 3.14.0. O PyPI é usado na instalação. Depois, a demonstração processa uma observação sintética SGS até a Gold em DuckDB, em um diretório de saída separado.

1. Clone o repositório ou baixe o ZIP específico da [release v0.1.0](https://github.com/thiago9852/brazil-credit-intelligence/releases/tag/v0.1.0).
2. Siga o [guia de reprodução](docs/REPRODUCAO.md) para criar o ambiente, instalar o lock com hashes e executar a demonstração.
3. Confira `summary.json`. O resultado esperado tem uma observação sintética, 12 modelos, 33 testes dbt aprovados e rastreabilidade aos manifests Bronze e Silver.

A validação em ambiente limpo também aprovou **77 testes Python em modo fonte e 77 com o wheel instalado**. [Integridade e proveniência](PROVENIENCIA.md)

## O que explorar no código

| Área | Onde começar |
| --- | --- |
| Coleta e contratos | [Ingestão SGS e SCR](src/ingestion) e [validação](src/validation) |
| Transformações e modelagem | [Silver em Parquet](src/transformation), [dbt SGS](analytics/dbt_sgs) e [dbt SCR](analytics/dbt) |
| Demonstração completa | [Fixture local SGS](examples/sgs_demo.py) |
| Qualidade | [Testes e fixtures](tests) |

A edição pública cobre o núcleo reproduzível. Os dez notebooks do estudo já têm versões sanitizadas em revisão para disponibilização. Airflow, MLflow, FastAPI, Power Query e o runtime histórico fazem parte da arquitetura estudada e têm requisitos próprios para uma edição ampliada.

## Business Intelligence e Data Science

![Página Visão geral do dashboard definitivo no Power BI com os indicadores históricos de crédito agregado.](docs/assets/dashboard/02-market-overview.png)

A página mostra resultados históricos do estudo. A avaliação de forecasting analisou o saldo mensal agregado da carteira em horizontes de 1 a 3 meses, com separação temporal, baselines e avaliação retrospectiva. A fonte usa séries revisadas. A validação prospectiva exigiria dados comprovadamente disponíveis em cada origem prevista.

Código sob licença [MIT](LICENSE). [Fontes do Banco Central e atribuição](PROVENIENCIA.md).
