# Brazil Credit Intelligence

Projeto educacional de portfólio sobre análise de crédito agregado no Brasil. Esta edição traz uma demonstração local de engenharia de dados e Analytics Engineering. Uma observação sintética percorre as camadas Bronze (JSON), Silver (Parquet) e Gold (dbt e DuckDB). Os testes também cobrem ingestão SCR, revisões, contratos e rastreabilidade.

**Experimente em Windows x64 com CPython 3.14.0.** A instalação usa o PyPI. A demonstração roda localmente com dados sintéticos, sem conta na nuvem, Docker ou credenciais.

- [Instalação, demonstração e testes](docs/REPRODUCAO.md)
- [Arquitetura Medallion do estudo](docs/architecture/03-medallion.svg)
- [Proveniência, escopo e fontes](PROVENIENCIA.md)

## Evidência do estudo

![Página Visão geral do relatório definitivo do Power BI](docs/assets/dashboard/02-market-overview.png)

A página mostra resultados históricos do relatório do projeto. O ensaio local usa uma observação fictícia e gera seus próprios resultados. Airflow, MLflow, API e publicação do Power BI pertencem à arquitetura mais ampla do estudo e ficam fora deste pacote executável.

Código sob [licença MIT](LICENSE). As fontes públicas e suas condições estão indicadas na proveniência.
