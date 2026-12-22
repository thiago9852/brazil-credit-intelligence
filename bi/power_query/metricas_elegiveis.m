let
    Origem = AzureStorage.Blobs(StorageAccountUrl),
    Container = Origem{[Name = StorageContainerName]}[Data],
    Arquivo = Table.SelectRows(
        Container,
        each [Name] = "bi/v1/34f9e8735b327c08945e56256482ac054625254bedb5161fef996f04658692da/metricas_elegiveis.csv"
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
            {"redução_vs_naive_pct", type number},
            {"redução_vs_seasonal_naive_pct", type number},
            {"rmse", type number},
            {"viés", type number}
        },
        "en-US"
    ),
    #"Redução Naive decimal" = Table.AddColumn(#"Tipos definidos", "reducao_vs_naive_decimal", each [redução_vs_naive_pct] / 100, type number),
    #"Redução Seasonal Naive decimal" = Table.AddColumn(#"Redução Naive decimal", "reducao_vs_seasonal_naive_decimal", each [redução_vs_seasonal_naive_pct] / 100, type number),
    Chaves = {"modelo", "h", "período"},
    Elegiveis = #"Redução Seasonal Naive decimal",
    Suavizacao = Table.SelectColumns(ForecastSmoothingMetrics, Chaves & {"vitórias_vs_naive"}),
    ElegiveisUnicos = if Table.RowCount(Elegiveis) = Table.RowCount(Table.Distinct(Elegiveis, Chaves))
        then Elegiveis else error "Chaves duplicadas em ForecastEligibleMetrics",
    SuavizacaoUnica = if Table.RowCount(Suavizacao) = Table.RowCount(Table.Distinct(Suavizacao, Chaves))
        then Suavizacao else error "Chaves duplicadas em ForecastSmoothingMetrics",
    #"Junção esquerda" = Table.NestedJoin(
        ElegiveisUnicos, Chaves, SuavizacaoUnica, Chaves, "DadosSuavizacao", JoinKind.LeftOuter
    ),
    #"Vitórias expandidas" = Table.ExpandTableColumn(
        #"Junção esquerda", "DadosSuavizacao", {"vitórias_vs_naive"}, {"vitórias_vs_naive"}
    ),
    #"Tipo final definido" = Table.TransformColumnTypes(
        #"Vitórias expandidas", {{"vitórias_vs_naive", Int64.Type}}
    ),
    #"Personalização adicionada" = Table.AddColumn(#"Tipo final definido", "horizon_key", each Text.From([h], "en-US")),
    #"Tipo de coluna alterado" = Table.TransformColumnTypes(#"Personalização adicionada", {{"horizon_key", type text}})
in
    #"Tipo de coluna alterado"
