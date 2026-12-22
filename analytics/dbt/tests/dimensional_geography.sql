with expected(sub_regiao, ufs) as (values
    ('68', 'AP,PA'), ('69', 'AC,AM,RR'), ('72', 'DF,GO'), ('73', 'DF,GO'), ('76', 'GO,RO')
), actual as (
    select sub_regiao, string_agg(estado, ',' order by estado) as ufs
    from {{ ref('dim_geography') }}
    group by sub_regiao
    having count(*) > 1
)
select * from expected full join actual using (sub_regiao)
where expected.ufs is distinct from actual.ufs
