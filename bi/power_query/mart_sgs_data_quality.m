let
    Origem = AzureStorage.Blobs(StorageAccountUrl),
    Container = Origem{[Name = StorageContainerName]}[Data],
    Arquivo = Table.SelectRows(
        Container,
        each [Name] = "gold/sgs/v1/e5b839833a2cb484dee514bdabd343b704de665b41f3b2270a3f9273ed6ee584/0aff48ae08da81b42af32b6bd2c6dce3d42344e8d33f4fbc178471fe18c98e48/mart_sgs_data_quality.parquet"
    ),
    Navegação = Arquivo{0}[Content],
    #"Parquet Importado" = Parquet.Document(Navegação),
    #"Tipos definidos" = Table.TransformColumnTypes(
        #"Parquet Importado",
        {
            {"series_code", Int64.Type},
            {"silver_manifest_sha256", type text},
            {"first_month", type date},
            {"last_month", type date},
            {"observations", Int64.Type},
            {"zeros", Int64.Type},
            {"nulls", Int64.Type},
            {"gap_events", Int64.Type},
            {"unknown_availability", Int64.Type},
            {"point_in_time_observations", Int64.Type}
        }
    )
in
    #"Tipos definidos"
