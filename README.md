# Brazil Credit Intelligence

Projeto educacional de análise de crédito agregado no Brasil. A demonstração usa uma observação sintética SGS para percorrer as camadas Bronze (JSON), Silver (Parquet) e Gold (dbt e DuckDB).

## Reproduzir a demonstração

Em Windows x64 com CPython 3.14.0, baixe o ZIP nomeado na [release v0.1.0](https://github.com/thiago9852/brazil-credit-intelligence/releases/tag/v0.1.0), confira o SHA-256 e siga `docs/REPRODUCAO.md` na pasta extraída. O guia cobre a instalação pelo PyPI e os testes em modo fonte e wheel.

A extração limpa validou 12 modelos e 33 testes dbt, com 77 testes Python aprovados em cada modo. O pacote inclui o código sob licença MIT e uma apresentação do estudo. A execução local usa dados sintéticos. Os serviços Docker e os artefatos científicos oficiais ficam fora desta edição.
