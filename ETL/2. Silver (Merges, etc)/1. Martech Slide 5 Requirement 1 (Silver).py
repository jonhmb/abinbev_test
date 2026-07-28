# Databricks notebook source
# MAGIC %md
# MAGIC Exercício 1:
# MAGIC Build a data pipeline to merge the beverage channel features available in the interface #2 with the transactional sales from
# MAGIC interface #1.
# MAGIC Expected result: Data from both .CSV are merged correctly and can be grouped or transformed.

# COMMAND ----------

#Imports
from pyspark.sql import functions as F

# COMMAND ----------

#leitura das tabelas
sales_df = spark.table("workspace.recrutamento_raw.sales")
group_df = spark.table("workspace.recrutamento_raw.group")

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
# MAGIC ### Criação da tabela

# COMMAND ----------

print(sales_df.count()) #contagem antes de juntar com group_df

#União das duas tabelas pela chave trade_chnl_desc
sales_df = sales_df.withColumnRenamed("TRADE_CHNL_DESC", "old_TRADE_CHNL_DESC") #renomeia chave para não duplicar
join_df = sales_df.join(group_df, sales_df.old_TRADE_CHNL_DESC == group_df.TRADE_CHNL_DESC, 'inner')
join_df = join_df.drop("old_TRADE_CHNL_DESC") #remove a chave renomeada

print(join_df.count()) #contagem depois de juntar para confirmar se está tudo ok

#Criando a tabela 
join_df.write.format("delta").mode("overwrite").saveAsTable("recrutamento_analytics.martech_slide5_req1")