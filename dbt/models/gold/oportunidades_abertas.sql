{{ config(materialized='view') }}

select
    numero_controle_pncp,
    uf,
    municipio_nome,
    orgao_razao_social,
    modalidade_nome,
    situacao_compra_nome,
    objeto_compra,
    translate(
        lower(objeto_compra),
        'áàâãäéèêëíìîïóòôõöúùûüç',
        'aaaaaeeeeiiiiooooouuuuc'
    )                                                              as objeto_busca,
    valor_total_estimado,
    data_abertura_proposta,
    data_encerramento_proposta,
    datediff(DAY, current_timestamp(), data_encerramento_proposta) as dias_para_encerrar,
    link_sistema_origem
from {{ ref('stg_proposta') }}
where data_encerramento_proposta > current_timestamp()
