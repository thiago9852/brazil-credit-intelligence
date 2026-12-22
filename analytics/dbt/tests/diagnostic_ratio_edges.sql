with cases(n, d, expected) as (
    values (1.00, 0.00, null), (1.00, null, null), (null, 2.00, null), (-1.00, 2.00, -0.50000000)
)
select * from cases
where {{ diagnostic_ratio('n', 'd') }} is distinct from expected
