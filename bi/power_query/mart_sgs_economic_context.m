let
    Origem = AzureStorage.Blobs(StorageAccountUrl),
    Container = Origem{[Name = StorageContainerName]}[Data],
    Arquivo = Table.SelectRows(Container, each [Name] = "gold/sgs/v1/e5b839833a2cb484dee514bdabd343b704de665b41f3b2270a3f9273ed6ee584/0aff48ae08da81b42af32b6bd2c6dce3d42344e8d33f4fbc178471fe18c98e48/mart_sgs_economic_context.parquet"),
    Navegação = Arquivo{0}[Content],
    #"Parquet Importado" = Parquet.Document(Navegação),
    #"Período analítico" = Table.SelectRows(#"Parquet Importado",
        each [competence] >= #date(2007, 3, 1) and [competence] <= #date(2026, 10, 1)),
    #"Colunas selecionadas" = Table.SelectColumns(#"Período analítico", {"series_code", "competence", "original_value", "value", "unit", "series_key", "date_key", "interpretation"}),
    #"Tipos definidos" = Table.TransformColumnTypes(#"Colunas selecionadas", {
        {"series_code", Int64.Type},
        {"competence", type date},
        {"original_value", type text},
        {"value", type number},
        {"unit", type text},
        {"series_key", type text},
        {"date_key", type text},
        {"interpretation", type text}
    }),
    #"Taxa normalizada" = Table.AddColumn(#"Tipos definidos", "rate_decimal",
        each if [series_code] = 4390 then [value] / 100 else null, type nullable number)
in
    #"Taxa normalizada"
