let
    Fonte = #table(
        type table [series_code = Int64.Type, series_name = text, series_short_name = text, category = text, unit = text, frequency = text, indicator_type = text, sort_order = Int64.Type],
        {
            {20539, "Carteira de crédito total", "Crédito total", "Mercado de crédito", "R$ milhões", "Mensal", "Estoque", 1},
            {20540, "Carteira de crédito - Pessoa jurídica", "Crédito PJ", "Mercado de crédito", "R$ milhões", "Mensal", "Estoque", 2},
            {20541, "Carteira de crédito - Pessoa física", "Crédito PF", "Mercado de crédito", "R$ milhões", "Mensal", "Estoque", 3},
            {20542, "Carteira de crédito com recursos livres", "Recursos livres", "Mercado de crédito", "R$ milhões", "Mensal", "Estoque", 4},
            {20593, "Carteira de crédito com recursos direcionados", "Recursos direcionados", "Mercado de crédito", "R$ milhões", "Mensal", "Estoque", 5},
            {20714, "Taxa média de juros das operações de crédito", "Taxa de juros", "Condições de crédito", "% a.a.", "Mensal", "Taxa", 6},
            {21082, "Inadimplência da carteira de crédito acima de 90 dias", "Inadimplência", "Condições de crédito", "%", "Mensal", "Taxa", 7},
            {4390, "Taxa Selic acumulada no mês", "Selic mensal", "Contexto econômico", "% a.m.", "Mensal", "Taxa", 8},
            {24364, "IBC-Br com ajuste sazonal", "IBC-Br", "Contexto econômico", "Índice (2022 = 100)", "Mensal", "Índice", 9}
        }
    ),
    #"Fonte identificada" = Table.AddColumn(Fonte, "source", each "Banco Central do Brasil - SGS", type text)
in
    #"Fonte identificada"
