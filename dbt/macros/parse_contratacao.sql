{% macro parse_contratacao(source_relation) %}

with parsed as (

    select
        raw:numeroControlePNCP::string             as numero_controle_pncp,
        raw:srp::boolean                           as srp,
        raw:anoCompra::int                         as ano_compra,
        raw:sequencialCompra::int                  as sequencial_compra,
        raw:numeroCompra::string                   as numero_compra,
        raw:processo::string                       as processo,
        raw:objetoCompra::string                   as objeto_compra,

        raw:modalidadeId::int                      as modalidade_id,
        raw:modalidadeNome::string                 as modalidade_nome,
        raw:modoDisputaId::int                     as modo_disputa_id,
        raw:modoDisputaNome::string                as modo_disputa_nome,
        raw:situacaoCompraId::int                  as situacao_compra_id,
        raw:situacaoCompraNome::string             as situacao_compra_nome,

        raw:orgaoEntidade.cnpj::string             as orgao_cnpj,
        raw:orgaoEntidade.razaoSocial::string      as orgao_razao_social,
        raw:orgaoEntidade.poderId::string          as orgao_poder_id,
        raw:orgaoEntidade.esferaId::string         as orgao_esfera_id,

        raw:unidadeOrgao.ufSigla::string           as uf,
        raw:unidadeOrgao.ufNome::string            as uf_nome,
        raw:unidadeOrgao.municipioNome::string     as municipio_nome,
        raw:unidadeOrgao.codigoIbge::string        as codigo_ibge,
        raw:unidadeOrgao.nomeUnidade::string       as unidade_nome,

        raw:amparoLegal.nome::string               as amparo_legal_nome,
        raw:amparoLegal.codigo::int                as amparo_legal_codigo,

        raw:valorTotalEstimado::double             as valor_total_estimado,
        raw:valorTotalHomologado::double           as valor_total_homologado,

        raw:dataInclusao::timestamp                as data_inclusao,
        raw:dataPublicacaoPncp::timestamp          as data_publicacao_pncp,
        raw:dataAtualizacao::timestamp             as data_atualizacao,
        raw:dataAberturaProposta::timestamp        as data_abertura_proposta,
        raw:dataEncerramentoProposta::timestamp    as data_encerramento_proposta,

        raw:linkSistemaOrigem::string              as link_sistema_origem,

        _loaded_at

    from {{ source_relation }}
    where raw:numeroControlePNCP is not null

),

deduplicado as (

    select
        *,
        row_number() over (
            partition by numero_controle_pncp
            order by data_atualizacao desc, _loaded_at desc
        ) as rn
    from parsed

)

select * except (rn)
from deduplicado
where rn = 1

{% endmacro %}
