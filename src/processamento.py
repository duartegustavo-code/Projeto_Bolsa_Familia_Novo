from pyspark.sql import SparkSession
from pyspark.sql.functions import count, col , avg, round, sum, regexp_replace, desc
import matplotlib.pyplot as plt

spark = SparkSession.builder \
    .master("local[*]") \
    .appName("Projeto Big Data - Spark") \
    .getOrCreate()

caminho_dados = "dados/pagamentos.csv"

df = spark.read \
.option("header", True) \
.option("inferSchema", True) \
.option("sep",";") \
.option("encoding","ISO-8859-1")\
.csv(caminho_dados)

df.show(10)
df.printSchema()

#=========================================================
#Padronização de daodos
#==========================================================

#==========================================================
#Processamento com poucas colunas
#==========================================================

df_tratado = df.withColumnRenamed(\
    "MÊS COMPETÊNCIA", "mes_competencia"
    )

df.show()

#============================================================
#Processamento com poucas colunas
#============================================================

#df_tratado = df.withColumnRenamed(\
 #   "MÊS COMPETÊNCIA", "mes_competencia")\
#.withColumnRenamed(\
  #  "MÊS REFERÊNCIA", "mes_referencia")\
#.withColumnRenamed(\
   # "UF", "uf")\
#.withColumnRenamed(\
#    "CÓDIGO MUNICÍPIO SIAFI", "codigo_municipio_siafi")\
#.withColumnRenamed(\
#    "NOME MUNICÍPIO", "nome_municipio")\
#.withColumnRenamed(\
#    "CPF FAVORECIDO", "cpf_favorecido")\
#.withColumnRenamed(\
#    "NIS FAVORECIDO", "nis_favorecido")\
#.withColumnRenamed(\
#    "NOME FAVORECIDO", "nome_favorecido")\
#.withColumnRenamed(\
#    "VALOR PARCELA", "valor_parcela")

#df_tratado.show()

#=========================================================
#Processamento com mais colunas
#=========================================================

df_tratado = df

colunas_padrao = {
    "MÊS COMPETÊNCIA": "mes_competencia",
    "MÊS REFERÊNCIA": "mes_referenca",
    "UF": "uf",
    "CÓDIGO MUNICÍPIO": "codigo_municipio",
    "NOME MUNICÍPIO": "nome_municipio",
    "CPF FAVORECIDO": "cpf_favorecido",
    "NIS FAVORECIDO": "nis_favorecido",
    "NOME FAVORECIDO": "nome_favorecido",
    "VALOR PARCELA": "valor_parcela"
}

for antiga, nova in colunas_padrao.items():
    df_tratado = df_tratado.withColumnRenamed(antiga, nova)

df_tratado.show(10)

#=======================================================
#Tratamento Automático
#========================================================

#import unicodedata
#import re

#def padronizar_nome(col):
#    col = col.lower()
#    col = unicodedata.normalize("NFD", col)
#    col = col.encore("ascii", "ignore").decode("utf-8")
#    col = re.sub(r"[^a-z0-9]+","_", col)
#    col = col.strip("_")
#   return col

#df_tratado = df_tratado.todf(
#    *[padronizar_nome(c) for c in df_tratado.columns]
#)



#df_tratado = df_tratado.dropna()

#Troca vírgula por pontos

#df_tratado = df_tratado.withColumn(
#    "valor_parcela",
#    regexp_replace(col("valor_parcela"), "," , ".")
#)

#df_tratado = df_tratado.withColumn(
#    "valor_parcela",
#    col("valor_parcela").cast("decimal(10,2)")
#)

df_tratado = (
    df_tratado
    .dropna()
    .withColumn(
        "valor_parcela",
        regexp_replace(col("valor_parcela"), "," , "."))

    .withColumn(
        "valor",
        col("valor_parcela").cast("decimal(10,2)"))
)

df_tratado.agg(
    sum("valor_parcela").alias("total_pago"),
    avg("valor_parcela").alias("media_pagamento")
).show(5)

df_tratado.groupBy("uf")\
    .agg(sum("valor_parcela").alias("total_pago"))\
    .orderBy("total_pago", ascending=False)\
    .show(5)

df_tratado.show(5)

ranking_favorecido = df_tratado.groupBy("cpf_favorecido" , "nome_favorecido")\
    .agg(
        sum("valor_parcela").alias("valor_total_acumulado"),
        count("valor_parcela").alias("quantidade_parcelas")
    )\
    .orderBy(desc("valor_total_acumulado"))

print("Ranking dos 10 primeiros com valores acumulados")
ranking_favorecido.show(10, truncate=False)

media_geral = df_tratado.agg(avg("valor_parcela")).collect()[0][0]
print(f"Para fins de comparação, a média geral de cada parcela é R$ {media_geral:.2f}")

df_uf = df_tratado.groupBy("uf") \
    .agg(sum("valor_parcela").alias("total_pago")) \
    .orderBy("total_pago", ascending=False) \
    .limit(10) \
    .toPandas()

# Gráfico
plt.figure()
plt.bar(df_uf["uf"], df_uf["total_pago"])
plt.title("Top 10 UFs - Total Pago Bolsa Família")
plt.xlabel("UF")
plt.ylabel("Total Pago")
plt.show()