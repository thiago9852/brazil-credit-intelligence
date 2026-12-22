let
    Fonte = #table(
        type table [período = text, period_label = text, period_short_label = text, is_aggregate = logical, sort_order = Int64.Type],
        {
            {"total", "Período completo", "Total", true, 0},
            {"antes de 2020", "Antes de 2020", "Pré-2020", false, 1},
            {"a partir de 2020", "A partir de 2020", "2020+", false, 2}
        }
    )
in
    Fonte
