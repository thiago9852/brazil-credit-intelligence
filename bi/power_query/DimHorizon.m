let
    Fonte = #table(
        type table [horizon_key = text, horizon_months = nullable number, horizon_label = text, horizon_short_label = text, is_aggregate = logical, sort_order = Int64.Type],
        {
            {"todos", null, "Todos os horizontes", "Consolidado", true, 0},
            {"1", 1, "1 mês à frente", "H+1", false, 1},
            {"2", 2, "2 meses à frente", "H+2", false, 2},
            {"3", 3, "3 meses à frente", "H+3", false, 3}
        }
    ),
    #"Tipo definido" = Table.TransformColumnTypes(Fonte, {{"horizon_months", Int64.Type}})
in
    #"Tipo definido"
