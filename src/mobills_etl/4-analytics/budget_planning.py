from pyspark import pipelines as dp
from pyspark.sql.functions import col, lit, coalesce, sum, round, abs
from pyspark.sql.window import Window

_TRANSACOES = "gold.transacoes"
_ORCAMENTOS = "gold.orcamentos"
_CALENDARIO = "gold.calendar"
_CATEGORIAS = "gold.categorias"
_SNAPSHOT = "_src_budget_planning"
_ANALYTICS = "analytics.budget_planning"


@dp.materialized_view(name=_SNAPSHOT, private=True)
def _source():
    cat = (
        spark.read.table(_CATEGORIAS)
        .filter(col("natureza") == "Despesas")
        .select("agrupador", "categoria", "subcategoria")
    )

    cal = spark.read.table(_CALENDARIO).select("ano_mes").distinct()

    trs = (
        spark.read.table(_TRANSACOES)
        .groupBy(["ano_mes", "natureza", "agrupador", "categoria", "subcategoria"])
        .agg(abs(sum("valor")).alias("valor"))
        .select("ano_mes", "natureza", "agrupador", "categoria", "subcategoria", col("valor").alias("valor_transacao"))
    )

    receitas = (
        trs.filter((col("natureza") == "Receitas"))
        .groupBy("ano_mes")
        .agg(sum("valor_transacao").alias("total_receitas"))
    )

    despesas = (
        trs.filter((col("natureza") == "Despesas"))
        .groupBy("ano_mes")
        .agg(sum("valor_transacao").alias("total_despesas"))
    )

    orc = spark.read.table(_ORCAMENTOS).select(
        col("data_orcamento").alias("ano_mes"),
        "categoria",
        "subcategoria",
        col(
            "planejado",
        ).alias("valor_orcamento"),
        col("saldo").alias("saldo_orcamento"),
    )

    final_ds = (
        cal.join(cat, how="cross")
        .orderBy("ano_mes", "agrupador", "categoria", "subcategoria")
        .join(trs, on=["ano_mes", "agrupador", "categoria", "subcategoria"], how="left")
        .join(orc, on=["ano_mes", "categoria", "subcategoria"], how="left")
        .join(receitas, on=["ano_mes"], how="left")
        .join(despesas, on=["ano_mes"], how="left")
        .withColumn("valor_categoria", sum("valor_transacao").over(Window.partitionBy(["ano_mes", "categoria"])))
        .withColumn("prc_categoria_gasto", round(col("valor_categoria") / col("total_despesas"), 4))
        .withColumn(
            "prc_subcategoria_gasto", round(coalesce(col("valor_transacao") / col("total_despesas"), lit(0)), 4)
        )
        .withColumn("prc_categoria_ganho", round(col("valor_categoria") / col("total_receitas"), 4))
        .withColumn(
            "prc_subcategoria_ganho", round(coalesce(col("valor_transacao") / col("total_receitas"), lit(0)), 4)
        )
        .select(
            "ano_mes",
            "agrupador",
            "categoria",
            "subcategoria",
            coalesce("valor_transacao", lit(0)).alias("valor_mes_atual"),
            coalesce("valor_orcamento", lit(0)).alias("valor_orcamento"),
            coalesce("saldo_orcamento", lit(0)).alias("saldo_orcamento"),
            coalesce("valor_categoria", lit(0)).alias("valor_categoria"),
            "prc_categoria_gasto",
            "prc_subcategoria_gasto",
            "prc_categoria_ganho",
            "prc_subcategoria_ganho",
        )
    )
    return final_ds


dp.create_streaming_table(name=_ANALYTICS)

dp.create_auto_cdc_from_snapshot_flow(
    target=_ANALYTICS,
    source=_SNAPSHOT,
    keys=["ano_mes", "agrupador", "categoria", "subcategoria"],
    stored_as_scd_type=1,
)
