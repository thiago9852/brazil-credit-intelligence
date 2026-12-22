let
    Origem = AzureStorage.Blobs(StorageAccountUrl),
    Container = Origem{[Name = StorageContainerName]}[Data],
    Arquivo = Table.SelectRows(
        Container,
        each [Name] = "gold/scr/v1/incremental/65c76c56414ce857aee42ee3584e37ff2ff3035ab5557478b08c2fff5866490e/mart_data_quality_monthly.parquet"
    ),
    Navegação = Arquivo{0}[Content],
    #"Parquet Importado" = Parquet.Document(Navegação),
    #"Colunas selecionadas" = Table.SelectColumns(
        #"Parquet Importado",
        {"date_key", "competencia", "regime_risco", "registros", "residuos_nao_zero", "alertas", "residuo_liquido", "soma_residuos_absolutos", "max_residuo_absoluto", "residuos_zero", "residuos_ate_0_04", "geografia_nao_identificada", "modalidade_nao_identificada", "risco_nulo", "risco_nd", "taxa_alertas", "disponibilidade", "publication_status"}
    ),
    #"Tipos definidos" = Table.TransformColumnTypes(
        #"Colunas selecionadas",
        {
            {"date_key", type text},
            {"competencia", type date},
            {"regime_risco", type text},
            {"registros", Int64.Type},
            {"residuos_nao_zero", Int64.Type},
            {"alertas", Int64.Type},
            {"residuo_liquido", type number},
            {"soma_residuos_absolutos", type number},
            {"max_residuo_absoluto", type number},
            {"residuos_zero", Int64.Type},
            {"residuos_ate_0_04", Int64.Type},
            {"geografia_nao_identificada", Int64.Type},
            {"modalidade_nao_identificada", Int64.Type},
            {"risco_nulo", Int64.Type},
            {"risco_nd", Int64.Type},
            {"taxa_alertas", type number},
            {"disponibilidade", type text},
            {"publication_status", type text}
        }
    )
in
    #"Tipos definidos"
