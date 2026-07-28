# Este projeto foi criado inteiramente no Databricks
## Como iniciar:
Existem 2 maneiras de executar este projeto.
- Primeira maneira: Execute o notebook "Run - ETL Pipeline", por favor leia a instrução inicial para que tudo execute conforme o esperado.
- Segunda maneira: 
    - Execute na seguinte ordem, mas atenção, após executar o notebook (1), por favor **coloque os CSVs** dentro do schema "recrutamento"/ no volume com o nome: **"recrutamento_volume"** e agora voce pode executar todo o resto: 
        - 1. ABI DENG Recrutiment Business Case 1 20210727/ETL/1. Raw (Database)/1. Schemas create
        - 2. ABI DENG Recrutiment Business Case 1 20210727/ETL/1. Raw (Database)/2. recrutamento_raw (group)
        - 3. ABI DENG Recrutiment Business Case 1 20210727/ETL/1. Raw (Database)/3. recrutamento_raw (sales)
        - 4. ABI DENG Recrutiment Business Case 1 20210727/ETL/2. Silver (Merges, etc)/1. Martech Slide 5 Requirement 1 (Silver)
        - 5. ABI DENG Recrutiment Business Case 1 20210727/ETL/3. Gold/1. Martech Slide 5 Requirement 1 (Gold)
        - 6. ABI DENG Recrutiment Business Case 1 20210727/ETL/2. Silver (Merges, etc)/2. Martech Slide 5 Requirement 2 (Silver)
        - 7. ABI DENG Recrutiment Business Case 1 20210727/ETL/3. Gold/1. Martech Slide 6 Requirement 4 (Gold)

##O que foi feito:

- Criado um schema "recrutamento", onde tem volume de arquivos utilizados no projeto
- Criado o schema recrutamento_raw para dados brutos
- Criado o schema recrutamento_analytics para dados tratados
- Criado o schema recrutamento_gold para dados finais

Para o requirement 1, foi criado um pipeline de ingestão dos dados do CSV na camada bronze, união deles na silver, e visualização deles na gold

Para o requirement 2, foi separado os fatos e dimensões que quero usar (dimensão 1 sendo trade channel, dimensão 2 sendo regiao, dimensão 3 sendo brand e fato sendo as vendas), o pipeline criará essas tabelas na silver, com as devidas chaves para relacionar, onde depois vou poder acessar na gold para criar as visualizações do requirement 4

Para o requirement 3 foi gerado esta lista de **melhorias futuras**:
- Automatizar a ingestão dos dados
- Adicionar validações de qualidade dos dados
- Implementar processamento incremental
- Adicionar monitoramento e alertas das pipelines
- Melhorar a documentação

Para o requirement 4 foi gerado os dados solicitados pelo cliente na camada gold, sendo as tabelas:
- 1: recrutamento_gold.martech_slide6_req4_1
- 2: recrutamento_gold.martech_slide6_req4_2
- 3: recrutamento_gold.martech_slide6_req4_3

### Sumário dos dados:
- Dimensão 1: Trade Channel
    - trade_chnl_id: ID Principal
    - TRADE_CHNL_DESC: Tipo do canal de vendas 
    - TRADE_GROUP_DESC: Grupo do canal de vendas

- Dimensão 2: Região
    - region_id: ID Principal
    - Btlr_Org_LVL_C_Desc: Localização/Região

- Dimensão 3: Brand
    - brand_id: ID Principal
    - brand_nm: Nome da marca

- Fato 1: Vendas
    - sales_id: ID Principal
    - date: Data do registro
    - brand_nm: ID da dimensão Brand
    - Btlr_Org_LVL_C_Desc: ID da dimensão Região
    - trade_chnl_desc: ID da dimensão Trade Channel
    - usd_volume: Volume por $
    - year: Ano
    - month: Mês
    - period: Período

- recrutamento_gold.martech_slide6_req4_1
    - Btlr_Org_LVL_C_Desc: Região
    - TRADE_GROUP_DESC: Canal de vendas
    - total_usd_volume: Volume total de vendas em $
    - rank: Rankeamento de top 3

- recrutamento_gold.martech_slide6_req4_2
    - BRAND_NM: Produto
    - YEAR: Ano
    - MONTH: Mês
    - total_usd_volume: Volume de vendas somado pelo total em $ 

- recrutamento_gold.martech_slide6_req4_3
    - BRAND_NM: Produto
    - Btlr_Org_LVL_C_Desc: Região
    - total_usd_volume: Volume total de vendas em $

### Tratamento dos dados:
- Removido espaços em branco a direita e esquerda de todos os campos
- Campos ('BRAND_NM', 'Btlr_Org_LVL_C_Desc', 'CHNL_GROUP', 'TRADE_CHNL_DESC', 'PKG_CAT', 'Pkg_Cat_Desc', 'TSR_PCKG_NM') sempre em letra maiúscula.
- Datas foram padronizadas para YYYY-MM-DD
- Duplicadas removidas (se houvesse)
- Valores nulos removidos (se houvesse)
