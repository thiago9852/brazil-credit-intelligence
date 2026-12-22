let
    Origem = AzureStorage.Blobs(StorageAccountUrl),
    Container = Origem{[Name = StorageContainerName]}[Data],
    Arquivo = Table.SelectRows(
        Container,
        each [Name] = "bi/v1/34f9e8735b327c08945e56256482ac054625254bedb5161fef996f04658692da/inventario_experimental.csv"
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
    #"Tipos definidos" = Table.TransformColumnTypes(
        #"Cabeçalhos promovidos",
        {
            {"ajustes_válidos", Int64.Type},
            {"cobertura_pct", type number},
            {"diagnósticos", type text},
            {"elegível", type logical},
            {"entrega", type text},
            {"falhas", Int64.Type},
            {"modelo", type text},
            {"motivo", type text},
            {"tentativas", Int64.Type}
        },
        "en-US"
    ),
    #"Cobertura decimal" = Table.AddColumn(#"Tipos definidos", "cobertura_decimal", each [cobertura_pct] / 100, type number),
    #"Falhas de ajuste" = Table.AddColumn(#"Cobertura decimal", "falhas_ajuste", each [tentativas] - [ajustes_válidos], Int64.Type),
    #"Diagnósticos interpretados" = Table.AddColumn(#"Falhas de ajuste", "diagnostico_json", each Json.Document([diagnósticos]), type record),
    #"Diagnóstico OK" = Table.AddColumn(#"Diagnósticos interpretados", "diagnostico_ok", each Record.FieldOrDefault([diagnostico_json], "ok", 0), Int64.Type),
    #"Diagnóstico Warning" = Table.AddColumn(#"Diagnóstico OK", "diagnostico_warning", each Record.FieldOrDefault([diagnostico_json], "warning", 0), Int64.Type),
    #"Diagnóstico Convergência" = Table.AddColumn(#"Diagnóstico Warning", "diagnostico_convergence_failure", each Record.FieldOrDefault([diagnostico_json], "convergence_failure", 0), Int64.Type),
    #"Coluna auxiliar removida" = Table.RemoveColumns(#"Diagnóstico Convergência", {"diagnostico_json"})
in
    #"Coluna auxiliar removida"
