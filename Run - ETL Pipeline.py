# Databricks notebook source
# MAGIC %md
# MAGIC ####### Esse notebook executa o pipeline completo. 
# MAGIC ##### Instruções: Primeiro execute o bloco SCHEMAS CREATE
# MAGIC ##### Depois coloque os CSVs dentro do schema "recrutamento"/ no volume com o nome: "recrutamento_volume" e agora voce pode executar tudo! 

# COMMAND ----------

#SCHEMAS CREATE:
notebooks = [
    "/Workspace/Users/jonh.mb@gmail.com/ABI DENG Recrutiment Business Case 1 20210727/ETL/1. Raw (Database)/1. Schemas create"]

for notebook in notebooks:
    print(f"Executando: {notebook}")
    dbutils.notebook.run(notebook, 0)
    print(f"Concluído: {notebook}")

# COMMAND ----------

#ALL
notebooks = [
    "/Workspace/Users/jonh.mb@gmail.com/ABI DENG Recrutiment Business Case 1 20210727/ETL/1. Raw (Database)/1. Schemas create",

    "/Workspace/Users/jonh.mb@gmail.com/ABI DENG Recrutiment Business Case 1 20210727/ETL/1. Raw (Database)/2. recrutamento_raw (group)",

    "/Workspace/Users/jonh.mb@gmail.com/ABI DENG Recrutiment Business Case 1 20210727/ETL/1. Raw (Database)/3. recrutamento_raw (sales)",

    "/Workspace/Users/jonh.mb@gmail.com/ABI DENG Recrutiment Business Case 1 20210727/ETL/2. Silver (Merges, etc)/1. Martech Slide 5 Requirement 1 (Silver)",

    "/Workspace/Users/jonh.mb@gmail.com/ABI DENG Recrutiment Business Case 1 20210727/ETL/3. Gold/1. Martech Slide 5 Requirement 1 (Gold)",

    "/Workspace/Users/jonh.mb@gmail.com/ABI DENG Recrutiment Business Case 1 20210727/ETL/2. Silver (Merges, etc)/2. Martech Slide 5 Requirement 2 (Silver)",

    "/Workspace/Users/jonh.mb@gmail.com/ABI DENG Recrutiment Business Case 1 20210727/ETL/3. Gold/1. Martech Slide 6 Requirement 4 (Gold)"
]

for notebook in notebooks:
    print(f"Executando: {notebook}")
    dbutils.notebook.run(notebook, 0)
    print(f"Concluído: {notebook}")