let
    Origem = AzureStorage.Blobs(StorageAccountUrl),
    Container = Origem{[Name = StorageContainerName]}[Data],
    Arquivo = Table.SelectRows(Container, each [Name] = "gold/sgs/v1/e5b839833a2cb484dee514bdabd343b704de665b41f3b2270a3f9273ed6ee584/0aff48ae08da81b42af32b6bd2c6dce3d42344e8d33f4fbc178471fe18c98e48/mart_sgs_reconciliation.parquet"),
    Navegação = Arquivo{0}[Content],
    #"Parquet Importado" = Parquet.Document(Navegação),
    #"Colunas selecionadas" = Table.SelectColumns(#"Parquet Importado", {"competence", "value_20539", "value_20540", "value_20541", "value_20542", "value_20593", "client_residual", "resource_residual"}),
    #"Tipos definidos" = Table.TransformColumnTypes(#"Colunas selecionadas", {
        {"competence", type date},
        {"value_20539", type number},
        {"value_20540", type number},
        {"value_20541", type number},
        {"value_20542", type number},
        {"value_20593", type number},
        {"client_residual", type number},
        {"resource_residual", type number}
    })
in
    #"Tipos definidos"
