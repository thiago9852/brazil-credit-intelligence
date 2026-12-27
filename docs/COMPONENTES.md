# Perfis e condições de reprodução

| Componente | Arquivos publicados | Condição de execução |
| --- | --- | --- |
| Núcleo local | [Python](../src), [dbt](../analytics) e [demonstração SGS](../examples/sgs_demo.py) | Validado com fixture, PowerShell e CPython 3.14.0. A instalação usa o lock com hashes. |
| Airflow | [DAGs](../airflow/dags) e [orquestração](../src/orchestration) | O perfil ensaiado usou Airflow e PostgreSQL isolados. Os DAGs iniciam pausados e são manuais. Operações reais dependem da configuração e dos dados autorizados. |
| MLflow | [Tracking, pacote e consumo](../src/mlops) | Tracking e Registry passaram com dados sintéticos em ambiente isolado. O runtime científico e a inferência com o modelo oficial seguem condicionados. |
| FastAPI | [Rotas, schemas e verificações](../src/api) | O código responde com estado controlado de indisponibilidade para dependências ausentes. Os endpoints analíticos usam snapshots autorizados. |
| Notebooks | [EDA e forecasting](../notebooks/README.md) | Disponíveis para leitura. A execução integral exige snapshots e dependências do perfil histórico. |
| BI | [Power Query e DAX](../bi) | A preparação BI do estudo foi reproduzida no lote oficial ensaiado. Consultas parametrizadas foram revistas estaticamente e dependem do Power BI Service para execução. |

## Identidades do Registry

O consumidor local usa `BCI_API_TRACKING` para a URL do Tracking. A consulta do pacote oficial exige que a pessoa responsável configure `BCI_API_RUN_ID` e `BCI_API_EXPERIMENT_ID` com os identificadores autorizados para o ambiente. As verificações de versão, alias, hash e integridade do pacote continuam ativas. A ausência dos identificadores interrompe a consulta antes do acesso ao Registry.

## Escopo dos testes

O [guia de reprodução](REPRODUCAO.md) executa a suíte local de 77 testes. A pasta [tests](../tests) reúne verificações complementares. O [Compose público](../compose.public.yml) tem perfis locais para executar a atualização BCB com Airflow e iniciar o Tracking MLflow. As credenciais operacionais, os snapshots privados e os modelos serializados permanecem fora da distribuição.
