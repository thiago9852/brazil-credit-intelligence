let
    Origem = AzureStorage.Blobs(
        StorageAccountUrl
    ),

    #"Navegação 1" = Origem{[Name = StorageContainerName]}[Data],

    #"Linhas filtradas" = Table.SelectRows(
        #"Navegação 1",
        each [Name] = "gold/sgs/v1/e5b839833a2cb484dee514bdabd343b704de665b41f3b2270a3f9273ed6ee584/0aff48ae08da81b42af32b6bd2c6dce3d42344e8d33f4fbc178471fe18c98e48/mart_sgs_credit_stock.parquet"
    ),

    Navegação = #"Linhas filtradas"{0}[Content],

    #"Parquet Importado" = Parquet.Document(Navegação),

    #"Período analítico" = Table.SelectRows(
        #"Parquet Importado",
        each [competence] >= #date(2007, 3, 1)
            and [competence] <= #date(2026, 10, 1)
    ),

    #"Colunas selecionadas" = Table.SelectColumns(
        #"Período analítico",
        {
            "series_code",
            "competence",
            "original_value",
            "value",
            "unit",
            "series_key",
            "date_key",
            "nominal",
            "mom",
            "yoy",
            "share_of_total",
            "use_status"
        }
    ),

    #"Tipos definidos" = Table.TransformColumnTypes(
        #"Colunas selecionadas",
        {
            {"series_code", Int64.Type},
            {"competence", type date},
            {"original_value", type text},
            {"value", type number},
            {"unit", type text},
            {"series_key", type text},
            {"date_key", type text},
            {"nominal", type logical},
            {"mom", type number},
            {"yoy", type number},
            {"share_of_total", type number},
            {"use_status", type text}
        }
    )
in
    #"Tipos definidos"
