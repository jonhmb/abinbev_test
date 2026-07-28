# Databricks notebook source
# MAGIC %md
# MAGIC **Slide 5 Requirement 2**
# MAGIC
# MAGIC Implement a data ingestion pipeline for the beverage sales data using dimensional data modeling. The solution must contain dimensions (at least two), fact (at least one) and especially summary tables based on the data provided. Your approach should be able to answer most of the business questions based on the KPIs provided. Implement and perform all the transformations and aggregations you find important. Make sure you can understand and explain you design decisions for the fictional team members represented by the recruiters.
# MAGIC
# MAGIC Expected result: Physical data model implemented with 100% of data provided ingested.

# COMMAND ----------

#importações
from pyspark.sql import functions as F

# COMMAND ----------

sales_df = spark.table("workspace.recrutamento_raw.sales")
group_df = spark.table("workspace.recrutamento_raw.group")

display(sales_df)
display(group_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Tratamento dos dados

# COMMAND ----------

#Limpeza de espaços em branco nos dados
for i in sales_df.columns:
    #Remove espaços em branco
    sales_df = sales_df.withColumn(i, F.expr(f"TRIM({i})"))

    #Essas colunas devem ficar maiusculas
    if i in ('BRAND_NM', 'Btlr_Org_LVL_C_Desc', 'CHNL_GROUP', 'TRADE_CHNL_DESC', 'PKG_CAT', 'Pkg_Cat_Desc', 'TSR_PCKG_NM'):
        sales_df = sales_df.withColumn(i, F.expr(f"upper({i})"))

for i in group_df.columns:
    #Remove espaços em branco
    group_df = group_df.withColumn(i, F.expr(f"TRIM({i})"))

    #textos devem ficar maiusculas
    group_df = group_df.withColumn(i, F.expr(f"upper({i})"))

#Volume de venda double
sales_df = sales_df.withColumn("usd_volume", F.col("usd_volume").cast("double"))

#Data padronizada
sales_df = sales_df.withColumn("DATE", F.to_date(F.col("DATE"), "M/d/yyyy"))

#Dropando duplicadas
sales_df = sales_df.dropDuplicates()

#Dropando nulos
sales_df = sales_df.dropna()

# COMMAND ----------

# MAGIC %md
# MAGIC ###### Separando o que vou usar
# MAGIC ###### Dimensão 1: Trade Channel
# MAGIC ###### Dimensão 2: Região
# MAGIC ###### Dimensão 3: Brand
# MAGIC ###### Fato 1: Vendas

# COMMAND ----------

#Dimensão 1: Trade Channel
dim1 = group_df #tabela já tratada
dim1 = dim1.withColumn("trade_chnl_id", F.expr("uuid()")) #gera ids 
dim1 = dim1.select(["trade_chnl_id", "TRADE_CHNL_DESC", "TRADE_GROUP_DESC"]) #seleciona o que preciso
dim1 = dim1.dropDuplicates() #tira duplicadas 

dim1.write.format("delta").mode("overwrite").saveAsTable("recrutamento_analytics.martech_slide5_req2_dim1_tradechnl") #salvando no catalog
#display(dim1)

# COMMAND ----------

#Dimensão 2: Região
dim2 = sales_df #tabela já tratada
dim2 = dim2.select(["Btlr_Org_LVL_C_Desc"])
dim2 = dim2.dropDuplicates()
dim2 = dim2.withColumn("region_id", F.expr("uuid()"))
dim2 = dim2.select(["region_id", "Btlr_Org_LVL_C_Desc"])

dim2.write.format("delta").mode("overwrite").saveAsTable("recrutamento_analytics.martech_slide5_req2_dim2_region")
#display(dim2)

# COMMAND ----------

#Dimensão 3: Brand
dim3 = sales_df #tabela já tratada
dim3 = dim3.select(["BRAND_NM"])
dim3 = dim3.dropDuplicates()
dim3 = dim3.withColumn("brand_id", F.expr("uuid()"))
dim3 = dim3.select(["brand_id", "BRAND_NM"])

dim3.write.format("delta").mode("overwrite").saveAsTable("recrutamento_analytics.martech_slide5_req2_dim3_brand")

#display(dim3)

# COMMAND ----------

#Fato 1: Vendas - Vou Trocar os nomes das dimensoes na fato vendas pelos seus ids
dimensoes = spark.table("recrutamento_analytics.martech_slide5_req1")

dim1 = spark.table("recrutamento_analytics.martech_slide5_req2_dim1_tradechnl")
dim2 = spark.table("recrutamento_analytics.martech_slide5_req2_dim2_region")
dim3 = spark.table("recrutamento_analytics.martech_slide5_req2_dim3_brand")

#Selecionando das dimensões o que vou usar
dim1 = dim1.select(["trade_chnl_id", "TRADE_CHNL_DESC"])
dim2 = dim2.select(["region_id", "Btlr_Org_LVL_C_Desc"])
dim3 = dim3.select(["brand_id", "BRAND_NM"])

#Renomeando para não dar conflito
dimensoes = dimensoes.withColumnRenamed("TRADE_CHNL_DESC", "old_TRADE_CHNL_DESC") #renomeia chave para não duplicar
dimensoes = dimensoes.withColumnRenamed("Btlr_Org_LVL_C_Desc", "old_Btlr_Org_LVL_C_Desc")
dimensoes = dimensoes.withColumnRenamed("BRAND_NM", "old_BRAND_NM")

#Faz o join das dimensoes para trazer o id 
print(dimensoes.count()) #contagem antes
dimensoes = dimensoes.join(dim1, dimensoes.old_TRADE_CHNL_DESC == dim1.TRADE_CHNL_DESC) #faz o join das dimensões
dimensoes = dimensoes.join(dim2, dimensoes.old_Btlr_Org_LVL_C_Desc == dim2.Btlr_Org_LVL_C_Desc) 
dimensoes = dimensoes.join(dim3, dimensoes.old_BRAND_NM == dim3.BRAND_NM) 
print(dimensoes.count()) #contagem depois para confirmar se está tudo ok


dimensoes = dimensoes.drop("old_TRADE_CHNL_DESC", "old_Btlr_Org_LVL_C_Desc", "old_BRAND_NM", "TRADE_CHNL_DESC", "Btlr_Org_LVL_C_Desc", "BRAND_NM") #Remove chaves usadas no join

#Renomeia colunas para substituir o nome da chave pelo id da chave
dimensoes = dimensoes.withColumnRenamed("brand_id", "BRAND_NM")
dimensoes = dimensoes.withColumnRenamed("trade_chnl_id", "TRADE_CHNL_DESC")
dimensoes = dimensoes.withColumnRenamed("region_id", "Btlr_Org_LVL_C_Desc")

dimensoes = dimensoes.withColumn("sales_id", F.expr("uuid()"))

#Seleciona na mesma ordem de antes
dimensoes = dimensoes.select(
    "sales_id",
    "DATE",
    "BRAND_NM",
    "Btlr_Org_LVL_C_Desc",
    "TRADE_CHNL_DESC",
    "usd_volume",
    "YEAR",
    "MONTH",
    "PERIOD")

#Salvando a fato
dimensoes.write.format("delta").mode("overwrite").saveAsTable("recrutamento_analytics.martech_slide5_req2_fato1_sales")

#display(dimensoes)

#dimensoes.printSchema()