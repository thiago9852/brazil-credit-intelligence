# Proveniência e escopo

O pacote é um recorte da pré-release revisada do Brazil Credit Intelligence. Preserva os contratos analíticos, os projetos SQL dbt do SGS e do SCR e os testes Python do perfil selecionado. A demonstração SGS foi adaptada para usar um diretório de saída explícito e o perfil local do DuckDB. O manifesto interno registra o SHA-256 dos arquivos incluídos.

O exercício reproduz as transformações locais a partir de uma resposta sintética. A captura do dashboard e o diagrama Medallion vêm da documentação do estudo. Pipelines oficiais, snapshots, modelos serializados e serviços da arquitetura completa ficam fora do escopo deste pacote.

O estudo usa fontes públicas do Banco Central do Brasil. O catálogo das fontes identifica a Open Database License (ODbL). A licença MIT do pacote se refere ao código e aos materiais próprios do projeto. [SGS 20539](https://dadosabertos.bcb.gov.br/dataset/20539-saldo-da-carteira-de-credito---total), [SCR.data](https://dadosabertos.bcb.gov.br/dataset/scr_data), [ODbL](https://opendatacommons.org/licenses/odbl/1-0/).

A avaliação do estudo foi retrospectiva. Alterações nas séries públicas podem mudar o resultado de uma nova coleta. A demonstração sintética verifica os contratos e a linhagem e tem elegibilidade point-in-time desativada.
