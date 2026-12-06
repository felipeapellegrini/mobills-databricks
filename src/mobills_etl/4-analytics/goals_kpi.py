from pyspark import pipelines as dp
from pyspark.sql.functions import col, sum, abs, when, lit, coalesce, max

_TRANSACOES = "gold.transacoes"

_SNAPSHOT = "_src_goals_kpi"
_ANALYTICS = "analytics.goal_kpi"
_ORCAMENTO = "gold.orcamentos"
_CATEGORIAS = "gold.categorias"


@dp.materialized_view(name=_SNAPSHOT, private=True)
def source():
    trs = spark.read.table(_TRANSACOES)

    receitas = trs.filter(col("natureza") == "Receitas").groupBy("ano_mes").agg(sum("valor").alias("valor_receitas"))

    categoria = spark.read.table(_CATEGORIAS).select("categoria", "subcategoria", "agrupador")

    orcamento = (
        spark.read.table(_ORCAMENTO)
        .join(categoria, on=["categoria", "subcategoria"], how="left")
        .groupBy(["data_orcamento", "agrupador"])
        .agg(sum("saldo").alias("saldo_orcamento"))
        .select(
            col("data_orcamento").alias("ano_mes"),
            col("agrupador"),
            col("saldo_orcamento"),
        )
    )

    despesas = (
        trs.filter(col("natureza") == "Despesas")
        .groupBy(["ano_mes", "agrupador"])
        .agg(abs(sum("valor")).alias("valor_despesas"))
        .join(orcamento, on=["ano_mes", "agrupador"], how="outer")
        .join(receitas, on="ano_mes", how="left")
        .groupBy("ano_mes", "agrupador")
        .agg(
            sum("valor_despesas").alias("valor_despesas"),
            sum("saldo_orcamento").alias("saldo_orcamento"),
            max("valor_receitas").alias("valor_receitas"),
        )
        .withColumn(
            "valor_trs",
            when(col("agrupador").isin(["Sangramento", "Compras parceladas"]), col("valor_despesas")).otherwise(
                col("valor_despesas") + col("saldo_orcamento")
            ),
        )
        .withColumn(
            "meta",
            when(col("agrupador") == "Estilo de Vida", lit(0.7))
            .when(col("agrupador") == "Compras parceladas", lit(0.1))
            .when(col("agrupador") == "Viver o depois", lit(0.1))
            .when(col("agrupador") == "Viver o agora", lit(0.1))
            .otherwise(lit(0)),
        )
        .withColumn("realizado", coalesce(col("valor_trs") / col("valor_receitas"), lit(0)))
        .select("ano_mes", "agrupador", "meta", "realizado")
    )
    return despesas


dp.create_streaming_table(name=_ANALYTICS)
dp.create_auto_cdc_from_snapshot_flow(
    source=_SNAPSHOT, target=_ANALYTICS, keys=["ano_mes", "agrupador"], stored_as_scd_type=1
)
