with cases(current_value, prior_value, current_month, prior_month, months, current_regime, prior_regime, expected) as (
    values
        (120.00, 100.00, date '2024-12-01', date '2024-11-01', 1, 'history', 'history', 0.2),
        (120.00, 100.00, date '2024-12-01', date '2023-12-01', 12, 'history', 'history', 0.2),
        (120.00, 100.00, date '2024-12-01', date '2024-10-01', 1, 'history', 'history', null),
        (120.00, 100.00, date '2025-01-01', date '2024-12-01', 1, 'new', 'history', null),
        (120.00, 0.00, date '2024-12-01', date '2024-11-01', 1, 'history', 'history', null),
        (120.00, null, date '2024-12-01', date '2024-11-01', 1, 'history', 'history', null),
        (null, 100.00, date '2024-12-01', date '2024-11-01', 1, 'history', 'history', null)
)
select * from cases
where (case when months = 1 then
    {{ comparable_change('current_value','prior_value','current_month','prior_month',1,'current_regime','prior_regime') }}
    else {{ comparable_change('current_value','prior_value','current_month','prior_month',12,'current_regime','prior_regime') }}
    end) is distinct from expected

union all

select cast(null as decimal(5,2)), null, null, null, null, null, null, null
from (
    with stock(competencia, saldo, regime) as (
        values (date '2023-01-01', 100.00, 'history'),
               (date '2023-02-01', 200.00, 'history'),
               (date '2024-02-01', 300.00, 'history'),
               (date '2025-01-01', 400.00, 'new'),
               (date '2025-02-01', 500.00, 'new'),
               (date '2026-01-01', 600.00, 'new')
    ), periods as (
        {{ stock_period('stock', 2) }}
    ), expected(ano, mes_limite, meses_com_saldo, periodo_comparavel, saldo_fechamento, saldo_medio) as (
        values (2023, 2, 2, true, 200.00, 150.00),
               (2024, 2, 1, false, 300.00, null),
               (2025, 2, 2, true, 500.00, 450.00),
               (2026, 2, 1, false, null, null)
    )
    (select * from periods except all select * from expected)
    union all
    (select * from expected except all select * from periods)
) annual_mismatch
