let
    Fonte = #table(
        type table [modelo = text, model_name = text, model_family = text, model_role = text, sort_order = Int64.Type],
        {
            {"naive", "Naive", "Baseline", "Referência", 1},
            {"seasonal_naive", "Seasonal Naive", "Baseline", "Referência", 2},
            {"ses", "Simple Exponential Smoothing", "Suavização exponencial", "Candidato", 3},
            {"holt", "Holt", "Suavização exponencial", "Candidato", 4},
            {"holt_damped", "Holt com tendência amortecida", "Suavização exponencial", "Candidato", 5},
            {"hw_add", "Holt-Winters aditivo", "Suavização exponencial", "Candidato", 6},
            {"hw_mul", "Holt-Winters multiplicativo", "Suavização exponencial", "Selecionado", 7},
            {"hw_damped_add", "Holt-Winters aditivo amortecido", "Suavização exponencial", "Candidato", 8},
            {"A01", "ARIMA A01", "ARIMA", "Candidato", 9},
            {"A02", "ARIMA A02", "ARIMA", "Candidato", 10},
            {"A03", "ARIMA A03", "ARIMA", "Candidato", 11},
            {"A04", "ARIMA A04", "ARIMA", "Candidato", 12},
            {"S01", "SARIMA S01", "SARIMA", "Candidato", 13},
            {"S02", "SARIMA S02", "SARIMA", "Candidato", 14},
            {"S03", "SARIMA S03", "SARIMA", "Candidato", 15},
            {"S04", "SARIMA S04", "SARIMA", "Candidato", 16}
        }
    ),
    #"Modelo selecionado" = Table.AddColumn(Fonte, "is_selected", each [modelo] = "hw_mul", type logical),
    #"Modelo baseline" = Table.AddColumn(#"Modelo selecionado", "is_baseline", each [model_family] = "Baseline", type logical)
in
    #"Modelo baseline"
