from pyspark import pipelines as dp
from pyspark.sql.functions import coalesce, col, expr, lit, sum, when

_TRANSACOES = "gold.transacoes"

_SNAPSHOT = "_src_control_funnel"
_ANALYTICS = "analytics.control_funnel"

_INVESTIMENTOS = "Viver o depois"


@dp.materialized_view(name=_SNAPSHOT, private=True)
def _source():
    """Funil mensal da página "Reunião de Controle v2", em formato longo (uma linha por etapa).

    - total investimentos: apenas despesas da categoria "Viver o depois"
    - total despesas: despesas de todas as outras categorias
    - resultado: receitas - investimentos - despesas
    """
    trs = spark.read.table(_TRANSACOES)
    investimento = coalesce(col("categoria"), lit("")) == _INVESTIMENTOS
    despesa = col("natureza") == "Despesas"

    mensal = (
        trs.groupBy("ano_mes")
        .agg(
            coalesce(sum(when(col("natureza") == "Receitas", col("valor"))), lit(0.0)).alias("receitas"),
            coalesce(-sum(when(despesa & investimento, col("valor"))), lit(0.0)).alias("investimentos"),
            coalesce(-sum(when(despesa & ~investimento, col("valor"))), lit(0.0)).alias("despesas"),
        )
        .withColumn("resultado", col("receitas") - col("investimentos") - col("despesas"))
    )

    return mensal.select(
        "ano_mes",
        expr(
            "stack(4, "
            "1, 'TOTAL RECEITAS', receitas, "
            "2, 'TOTAL INVESTIMENTOS', investimentos, "
            "3, 'TOTAL DESPESAS', despesas, "
            "4, 'RESULTADO MÊS', resultado"
            ") AS (ordem, etapa, valor)"
        ),
    )


dp.create_streaming_table(name=_ANALYTICS)
dp.create_auto_cdc_from_snapshot_flow(
    source=_SNAPSHOT, target=_ANALYTICS, keys=["ano_mes", "etapa"], stored_as_scd_type=1
)
