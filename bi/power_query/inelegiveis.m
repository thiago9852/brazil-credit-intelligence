let
    Origem = AzureStorage.Blobs(StorageAccountUrl),
    Container = Origem{[Name = StorageContainerName]}[Data],
    Arquivo = Table.SelectRows(
        Container,
        each [Name] = "bi/v1/34f9e8735b327c08945e56256482ac054625254bedb5161fef996f04658692da/inelegiveis.csv"
    ),
    Navegação = Arquivo{0}[Content],
    #"CSV Importado" = Csv.Document(
        Navegação,
        [Delimiter = ",", Encoding = 65001, QuoteStyle = QuoteStyle.Csv]
    ),
    #"Cabeçalhos promovidos" = Table.PromoteHeaders(
        #"CSV Importado",
        [PromoteAllScalars = true]
    ),
    #"Valores vazios tratados" = Table.TransformColumns(
        #"Cabeçalhos promovidos",
        {
            {"escore_mae", each if _ = null then null else if Text.Trim(_) = "" then null else _, type nullable text}
        }
    ),
    #"Tipos definidos" = Table.TransformColumnTypes(
        #"Valores vazios tratados",
        {
            {"escore_mae", type number},
            {"falhas", Int64.Type},
            {"h", type text},
            {"mae", type number},
            {"mase", type number},
            {"modelo", type text},
            {"n", Int64.Type},
            {"n_mase", Int64.Type},
            {"período", type text},
            {"ranking_elegível", type logical},
            {"rmse", type number},
            {"viés", type number}
        },
        "en-US"
    ),
    #"Total de tentativas" = Table.AddColumn(#"Tipos definidos", "total_tentativas", each [n] + [falhas], Int64.Type),
    #"Taxa de falhas" = Table.AddColumn(#"Total de tentativas", "taxa_falhas", each if [total_tentativas] = 0 then null else [falhas] / [total_tentativas], type number),
    #"Personalização adicionada" = Table.AddColumn(#"Taxa de falhas", "horizon_key", each Text.From([h], "en-US")),
    #"Tipo de coluna alterado" = Table.TransformColumnTypes(#"Personalização adicionada", {{"horizon_key", type text}})
in
    #"Tipo de coluna alterado"
