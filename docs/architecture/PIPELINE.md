# Pipeline e orquestração

## Fluxo de dados

O diagrama descreve a arquitetura do estudo. A demonstração pública percorre Bronze, Silver e Gold com uma fixture SGS, Python, dbt e DuckDB.

```mermaid
flowchart LR
    BCB["Banco Central · SGS e SCR"] --> BRONZE["Bronze · JSON original"]
    BRONZE --> SILVER["Silver · Parquet validado"]
    SILVER --> GOLD["Gold · dbt e DuckDB"]
    GOLD --> EDA["Notebooks · EDA e Statsmodels"]
    EDA --> MLFLOW["MLflow · Tracking e Registry"]
    GOLD --> API["FastAPI · consulta de artefatos"]
    GOLD --> BLOB["Azure Blob privado · snapshots"]
    BLOB --> BI["Power BI · modelo semântico"]
    MLFLOW -. "Registry oficial condicionado" .-> API
    AIRFLOW["Airflow · execução manual"] -. controle .-> BRONZE
    AIRFLOW -. controle .-> SILVER
    AIRFLOW -. controle .-> GOLD
    AIRFLOW --> POSTGRES["PostgreSQL · metadados"]
```

## Trilhas do Airflow

```mermaid
flowchart LR
    START["Disparo manual · DAG pausado por padrão"]
    START --> SCR["scr_bronze_silver"]
    SCR --> SCR_FIN["Coleta e Silver SCR · produtos Gold quando autorizados"]
    START --> SGS["sgs_bronze_silver_gold"]
    SGS --> SGS_FIN["Coleta, Silver e Gold SGS"]
    START --> FORECAST["sgs_forecast_lifecycle"]
    FORECAST --> FORECAST_FIN["Validação de insumos e ciclo de forecasting autorizado"]
```

Os três DAGs usam `schedule=None`. As setas representam a finalidade de cada trilha. O ensaio sintético dos serviços confirmou carregamento dos três DAGs, sem disparos automáticos. A reprodução do relatório histórico e a disponibilização do modelo dependem dos artefatos correspondentes. [Demonstração local](../REPRODUCAO.md) · [Proveniência](../../PROVENIENCIA.md)

## Créditos dos ícones

Os ícones identificam os componentes do fluxo. As marcas pertencem a seus respectivos titulares. [Python Software Foundation](https://www.python.org/community/logos/) · [Apache Airflow](https://airflow.apache.org/community/resources/) · [Microsoft Azure Architecture Center](https://learn.microsoft.com/en-us/azure/architecture/icons/) · [Microsoft Fabric e Power BI](https://learn.microsoft.com/en-us/fabric/fundamentals/icons) · [Kit de marca do MLflow](https://github.com/mlflow/mlflow/issues/1853) · [Ícone de FastAPI](https://fastapi.tiangolo.com/img/favicon.png)
