from pyspark import pipelines as dp
from pyspark.sql.functions import col, sum, abs, when, lit

_TRANSACOES = "gold.transacoes"

_SNAPSHOT = "_src_goals_kpi"
_ANALYTICS = "analytics.goal_kpi"


@dp.materialized_view(name=_SNAPSHOT, private=True)
def source():
    trs = spark.read.table(_TRANSACOES)

    receitas = trs.filter(col("natureza") == "Receitas").groupBy("ano_mes").agg(sum("valor").alias("valor_receitas"))

    despesas = (
        trs.filter(col("natureza") == "Despesas")
        .groupBy(["ano_mes", "agrupador"])
        .agg(abs(sum("valor")).alias("valor_despesas"))
        .join(receitas, on="ano_mes", how="left")
        .withColumn(
            "meta",
            when(col("agrupador") == "Estilo de Vida", lit(0.7))
            .when(col("agrupador") == "Compras parceladas", lit(0.1))
            .when(col("agrupador") == "Viver o depois", lit(0.1))
            .when(col("agrupador") == "Viver o agora", lit(0.1))
            .otherwise(lit(0)),
        )
        .withColumn("realizado", col("valor_despesas") / col("valor_receitas"))
        .select("ano_mes", "agrupador", "meta", "realizado")
    )

    return despesas


dp.create_streaming_table(name=_ANALYTICS)
dp.create_auto_cdc_from_snapshot_flow(
    source=_SNAPSHOT, target=_ANALYTICS, keys=["ano_mes", "agrupador"], stored_as_scd_type=1
)
