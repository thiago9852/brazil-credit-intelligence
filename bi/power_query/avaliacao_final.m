let
    Origem = AzureStorage.Blobs(StorageAccountUrl),
    Container = Origem{[Name = StorageContainerName]}[Data],
    Arquivo = Table.SelectRows(
        Container,
        each [Name] = "bi/v1/34f9e8735b327c08945e56256482ac054625254bedb5161fef996f04658692da/avaliacao_final.parquet"
    ),
    Navegação = Arquivo{0}[Content],
    #"Parquet Importado" = Parquet.Document(Navegação),
    #"Tipos definidos" = Table.TransformColumnTypes(
        #"Parquet Importado",
        {
            {"experimento", type text},
            {"modelo", type text},
            {"fold", Int64.Type},
            {"treino_início", type date},
            {"treino_fim", type date},
            {"n_treino", Int64.Type},
            {"origem", type date},
            {"h", Int64.Type},
            {"alvo", type date},
            {"observado", type number},
            {"previsto", type number},
            {"erro", type number},
            {"erro_absoluto", type number},
            {"erro_quadrático", type number},
            {"escala_mase", type text},
            {"status", type text},
            {"tipo_falha", type text}
        }
    ),
    #"Escala original preservada" = Table.RenameColumns(
        #"Tipos definidos",
        {{"escala_mase", "escala_mase_original"}}
    ),
    #"Escala numérica corrigida" = Table.AddColumn(
        #"Escala original preservada",
        "escala_mase",
        each
            if [escala_mase_original] = null then
                error "Escala MASE ausente"
            else
                let
                    Escala = Number.FromText([escala_mase_original], "en-US")
                in
                    if Escala <= 0 then
                        error "Escala MASE inválida"
                    else
                        Escala,
        type number
    ),
    #"Personalização adicionada" = Table.AddColumn(#"Escala numérica corrigida", "horizon_key", each Text.From([h], "en-US")),
    #"Tipo de coluna alterado" = Table.TransformColumnTypes(#"Personalização adicionada", {{"horizon_key", type text}})
in
    #"Tipo de coluna alterado"
