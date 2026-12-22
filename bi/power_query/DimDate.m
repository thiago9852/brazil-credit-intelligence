let
    DataInicial = #date(2007, 1, 1),
    DataFinal = #date(2026, 12, 31),
    QuantidadeDias = Duration.Days(DataFinal - DataInicial) + 1,
    Datas = List.Dates(DataInicial, QuantidadeDias, #duration(1, 0, 0, 0)),
    Calendario = Table.FromList(Datas, Splitter.SplitByNothing(), {"date"}),
    #"Tipo definido" = Table.TransformColumnTypes(Calendario, {{"date", type date}}),
    #"Chave da data" = Table.AddColumn(#"Tipo definido", "date_key", each Date.Year([date]) * 10000 + Date.Month([date]) * 100 + Date.Day([date]), Int64.Type),
    #"Ano" = Table.AddColumn(#"Chave da data", "year", each Date.Year([date]), Int64.Type),
    #"Semestre" = Table.AddColumn(#"Ano", "semester", each if Date.Month([date]) <= 6 then 1 else 2, Int64.Type),
    #"Trimestre" = Table.AddColumn(#"Semestre", "quarter", each Date.QuarterOfYear([date]), Int64.Type),
    #"Número do mês" = Table.AddColumn(#"Trimestre", "month_number", each Date.Month([date]), Int64.Type),
    #"Nome do mês" = Table.AddColumn(#"Número do mês", "month_name", each Date.MonthName([date], "pt-BR"), type text),
    #"Mês abreviado" = Table.AddColumn(#"Nome do mês", "month_short", each Text.Start([month_name], 3), type text),
    #"Dia" = Table.AddColumn(#"Mês abreviado", "day", each Date.Day([date]), Int64.Type),
    #"Ano mês" = Table.AddColumn(#"Dia", "year_month", each Date.ToText([date], "yyyy-MM", "en-US"), type text),
    #"Ordenação ano mês" = Table.AddColumn(#"Ano mês", "year_month_sort", each [year] * 100 + [month_number], Int64.Type),
    #"Ano trimestre" = Table.AddColumn(#"Ordenação ano mês", "year_quarter", each Text.From([year]) & "-T" & Text.From([quarter]), type text),
    #"Ordenação ano trimestre" = Table.AddColumn(#"Ano trimestre", "year_quarter_sort", each [year] * 10 + [quarter], Int64.Type),
    #"Início do mês" = Table.AddColumn(#"Ordenação ano trimestre", "month_start", each Date.StartOfMonth([date]), type date),
    #"Fim do mês" = Table.AddColumn(#"Início do mês", "month_end", each Date.EndOfMonth([date]), type date),
    #"Primeiro dia do mês" = Table.AddColumn(#"Fim do mês", "is_month_start", each [date] = [month_start], type logical)
in
    #"Primeiro dia do mês"
