select
    uf,
    modalidade_nome,
    date_trunc('month', data_publicacao_pncp)::date   as mes,
    count(*)                                            as qtd_contratacoes,
    count(distinct orgao_cnpj)                          as qtd_orgaos,
    round(sum(valor_total_estimado), 2)                as valor_estimado_total,
    round(sum(valor_total_homologado), 2)              as valor_homologado_total,
    round(avg(valor_total_estimado), 2)                as valor_estimado_medio
from {{ ref('stg_contratacoes') }}
group by
    uf,
    modalidade_nome,
    date_trunc('month', data_publicacao_pncp)
