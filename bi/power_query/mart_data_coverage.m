let
    Origem = AzureStorage.Blobs(StorageAccountUrl),
    Container = Origem{[Name = StorageContainerName]}[Data],
    Arquivo = Table.SelectRows(
        Container,
        each [Name] = "gold/scr/v1/incremental/65c76c56414ce857aee42ee3584e37ff2ff3035ab5557478b08c2fff5866490e/mart_data_coverage.parquet"
    ),
    Navegação = Arquivo{0}[Content],
    #"Parquet Importado" = Parquet.Document(Navegação),
    #"Colunas selecionadas" = Table.SelectColumns(
        #"Parquet Importado",
        {"competencia", "date_key", "registros", "regime_risco", "disponibilidade", "meses_disponiveis_no_ano", "ano_completo", "publication_status"}
    ),
    #"Tipos definidos" = Table.TransformColumnTypes(
        #"Colunas selecionadas",
        {
            {"competencia", type date},
            {"date_key", type text},
            {"registros", Int64.Type},
            {"regime_risco", type text},
            {"disponibilidade", type text},
            {"meses_disponiveis_no_ano", Int64.Type},
            {"ano_completo", type logical},
            {"publication_status", type text}
        }
    )
in
    #"Tipos definidos"
