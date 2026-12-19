from pyspark import pipelines as dp
from pyspark.sql.functions import *

_TRANSACOES = "gold.transacoes"

_SNAPSHOT = "_src_yeraly_balance"
_ANALYTICS = "analytics.yearly_balance"


@dp.materialized_view(name=_SNAPSHOT, private=True)
def source():
    trs = spark.read.table(_TRANSACOES).withColumn("ano", to_date(date_format("data_transacao", "yyyy-01-01")))

    receitas = trs.filter(col("natureza") == "Receitas").groupBy("ano").agg(sum("valor").alias("total_receitas"))

    # despesas vêm negativas: inverte o sinal em vez de abs() para que categorias com saldo
    # positivo (estornos) abatam do total e a soma das categorias bata com despesas_ano
    despesas_ano = trs.filter(col("natureza") == "Despesas").groupBy("ano").agg((-sum("valor")).alias("despesas_ano"))

    despesas = (
        trs.filter(col("natureza") == "Despesas")
        .groupBy(["ano", "agrupador", "categoria"])
        .agg((-sum("valor")).alias("despesas"))
        .join(despesas_ano, on="ano")
    )

    final_ds = (
        despesas.join(receitas, on="ano", how="outer")
        .withColumn("prc_despesas", round(col("despesas") / col("despesas_ano"), 2))
        .withColumn("prc_receitas", round(col("despesas") / col("total_receitas"), 2))
    )

    return final_ds


dp.create_streaming_table(name=_ANALYTICS)
dp.create_auto_cdc_from_snapshot_flow(
    source=_SNAPSHOT, target=_ANALYTICS, keys=["ano", "agrupador", "categoria"], stored_as_scd_type=1
)
