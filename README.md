# Analytics Ponta a Ponta: Pipeline FakeStore e Dashboard de Inteligência de Negócio

## 1. Visão Geral da Solução
Este projeto implementa um ecossistema completo de dados, desde a extração de informações da **FakeStore API** via Python até a entrega de um dashboard estratégico no **Power BI**. A solução utiliza a arquitetura **Medallion** no **Google BigQuery**, garantindo escalabilidade, governança e uma modelagem **Star Schema** otimizada para análise de performance de vendas e rentabilidade de clientes (ARPU).



### Camadas de Dados:
* **Bronze:** Dados brutos extraídos da API com adição de metadados de ingestão (`_ingestion_at`). 
* **Silver:** Camada de visualização (Views) que realiza a limpeza, tipagem correta e a **deduplicação** de registros.
* **Gold:** Tabelas físicas estruturadas em Fatos e Dimensões com suporte a cargas incrementais (Upsert) e chaves relacionais.

---

## 2. Principais Decisões Técnicas Adotadas

* **Arquitetura ELT (Extract, Load, Transform):** O Python é utilizado para a ingestão de dados complexos (API/JSON), enquanto o SQL do BigQuery realiza as transformações e modelagem dimensional, aproveitando o poder de processamento nativo da nuvem. Seguem alguns prints das tabelas populadas neste projeto.

**Product na camada Bronze:**
![Product na camada Bronze](./data/bronze_products.png)

**Users na camada Bronze:**
![Users na camada Bronze](./data/bronze_users.png)

**Transactions na camada Bronze:**
![Transactions na camada Bronze](./data/bronze_transactions.png)

* **Idempotência com MERGE (DML):** Para evitar duplicidade na camada Gold, foi utilizado o comando `MERGE`. Ele identifica registros existentes por meio de chaves primárias e decide entre atualizar (`UPDATE`) ou inserir (`INSERT`).
* **Deduplicação na Silver:** Implementação da função de janela `ROW_NUMBER() OVER(PARTITION BY id ORDER BY _ingestion_at DESC)` para garantir que apenas a versão mais recente de um registro seja processada pela Gold, mesmo que a Bronze contenha duplicatas.
* **Star Schema Profissional:** 
    * **Dimensões:** `d_users` (com geolocalização), `d_products` (com ratings e imagens) e `d_date`.
    * **Fato:** `f_transactions` (com itens explodidos e cálculos de valor total).
* **Calendário Dinâmico:** A dimensão de data é gerada via script SQL que garante cobertura desde o início do projeto até 2 anos no futuro, eliminando manutenção manual.

**Dimensão d_date:**

![Dimensão d_date](./data/d_date.png)

**Dimensão d_users:**

![Dimensão d_users](./data/d_users.png)

**Dimensão d_products:**

![Dimensão d_products](./data/d_products.png)

**Fato f_transactions:**

![Fato f_transactions](./data/f_transactions.png)

---

## 3. Instruções de Execução Passo a Passo

### Pré-requisitos
1.  **Google Cloud Project:** Com faturamento (Billing) ativo para permitir comandos DML (`MERGE`).
2.  **Habilitar APIs:** BigQuery API e BigQuery Storage API.
3.  **Ambiente Python:** Python 3.9+ instalado.

### Configuração
1.  **Chaves de Acesso:** Salve o JSON da sua Service Account na raiz como `credentials.json`.
2.  **Variáveis de Ambiente:** Configure o arquivo `.env` com seu `BQ_PROJECT_ID`.
3.  **Dependências:** 
    ```bash 
    pip install pandas requests google-cloud-bigquery python-dotenv pyarrow
    ```

### Execução do Pipeline
1.  **Criação da Infraestrutura:** Execute os scripts SQL de DDL no console do BigQuery para criar os Datasets e as tabelas:

```sql
#Camada Bronze
CREATE SCHEMA IF NOT EXISTS `projeto-vendas-487000.bronze_fakestore`;

CREATE OR REPLACE TABLE `projeto-vendas-487000.bronze_fakestore.users` (
    id INT64, 
    email STRING, 
    username STRING, 
    password STRING, 
    phone STRING,
    name_firstname STRING, 
    name_lastname STRING, 
    address_city STRING,
    address_street STRING, 
    address_number INT64, 
    address_zipcode STRING,
    address_geolocation_lat FLOAT64, 
    address_geolocation_long FLOAT64,
    __v INT64, 
    _ingestion_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE OR REPLACE TABLE `projeto-vendas-487000.bronze_fakestore.products` (
    id INT64, 
    title STRING, 
    price FLOAT64, 
    description STRING,
    category STRING, 
    image STRING, 
    rating_rate FLOAT64, 
    rating_count INT64,
    _ingestion_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE OR REPLACE TABLE `projeto-vendas-487000.bronze_fakestore.transactions` (
    id INT64, 
    userId INT64, 
    date TIMESTAMP, 
    productId INT64,
    quantity INT64, 
    __v INT64, 
    _ingestion_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

#Camada Silver
CREATE SCHEMA IF NOT EXISTS `projeto-vendas-487000.silver_fakestore`;

-- View para Usuários
CREATE OR REPLACE VIEW `projeto-vendas-487000.silver_fakestore.v_stg_users` AS
SELECT * EXCEPT(row_num)
FROM (
    SELECT 
        id AS user_id,
        CONCAT(name_firstname, ' ', name_lastname) AS full_name,
        username,
        email,
        address_city AS city,
        address_street AS street,
        address_number AS number,
        address_zipcode AS zipcode,
        address_geolocation_lat AS latitude,
        address_geolocation_long AS longitude,
        _ingestion_at,
        ROW_NUMBER() OVER(PARTITION BY id ORDER BY _ingestion_at DESC) as row_num
    FROM `projeto-vendas-487000.bronze_fakestore.users`
)
WHERE row_num = 1;

-- View para Produtos
CREATE OR REPLACE VIEW `projeto-vendas-487000.silver_fakestore.v_stg_products` AS
SELECT * EXCEPT(row_num)
FROM (
    SELECT 
        id AS product_id,
        title,
        category,
        price AS unit_price,
        rating_rate AS rate,
        rating_count,
        image,
        _ingestion_at,
        ROW_NUMBER() OVER(PARTITION BY id ORDER BY _ingestion_at DESC) as row_num
    FROM `projeto-vendas-487000.bronze_fakestore.products`
)
WHERE row_num = 1;

-- View para Transações (Carts)
CREATE OR REPLACE VIEW `projeto-vendas-487000.silver_fakestore.v_stg_transactions` AS
SELECT * EXCEPT(row_num)
FROM (
    SELECT 
        id AS transaction_id,
        userId AS user_id,
        productId AS product_id,
        CAST(date AS DATE) AS date_id,
        quantity,
        _ingestion_at,
        -- Para transações, a combinação de ID do carrinho e ID do produto define a unicidade
        ROW_NUMBER() OVER(PARTITION BY id, productId ORDER BY _ingestion_at DESC) as row_num
    FROM `projeto-vendas-487000.bronze_fakestore.transactions`
)
WHERE row_num = 1;

#Camada Gold
-- Criar Dataset Gold
CREATE SCHEMA IF NOT EXISTS `projeto-vendas-487000.gold_fakestore`;

-- d_date: PK date_id
CREATE TABLE IF NOT EXISTS `projeto-vendas-487000.gold_fakestore.d_date` (
    date_id DATE NOT NULL,
    year INT64,
    month INT64,
    month_name STRING,
    quarter INT64,
    PRIMARY KEY (date_id) NOT ENFORCED
);

-- d_users: PK user_id
CREATE TABLE IF NOT EXISTS `projeto-vendas-487000.gold_fakestore.d_users` (
    user_id INT64 NOT NULL,
    full_name STRING,
    username STRING,
    email STRING,
    city STRING,
    street STRING,
    zipcode STRING, 
    latitude FLOAT64, 
    longitude FLOAT64, 
    _last_updated TIMESTAMP,
    PRIMARY KEY (user_id) NOT ENFORCED
);

-- d_products: PK product_id
CREATE TABLE IF NOT EXISTS `projeto-vendas-487000.gold_fakestore.d_products` (
    product_id INT64 NOT NULL,
    title STRING,
    category STRING,
    unit_price FLOAT64,
    rate FLOAT64,
    rating_count INT64,
    image STRING,
    _last_updated TIMESTAMP,
    PRIMARY KEY (product_id) NOT ENFORCED
);

-- f_transactions: PK composta + FKs
CREATE TABLE IF NOT EXISTS `projeto-vendas-487000.gold_fakestore.f_transactions` (
    transaction_id INT64 NOT NULL,
    date_id DATE NOT NULL,
    user_id INT64 NOT NULL,
    product_id INT64 NOT NULL,
    quantity INT64,
    unit_price FLOAT64,
    total_item_value FLOAT64,
    _ingested_at TIMESTAMP,
    PRIMARY KEY (transaction_id, product_id) NOT ENFORCED,
    CONSTRAINT fk_date FOREIGN KEY (date_id) REFERENCES `projeto-vendas-487000.gold_fakestore.d_date`(date_id) NOT ENFORCED,
    CONSTRAINT fk_user FOREIGN KEY (user_id) REFERENCES `projeto-vendas-487000.gold_fakestore.d_users`(user_id) NOT ENFORCED,
    CONSTRAINT fk_product FOREIGN KEY (product_id) REFERENCES `projeto-vendas-487000.gold_fakestore.d_products`(product_id) NOT ENFORCED
);
```
Obs: ajuste o nome do projeto no script acima para o seu projeto no BigQuery.

2.  **Execução do Código:**
    ```bash
    python etl.py
    ```

---

## 4. Dashboard de Performance Analítica (Power BI)

O dashboard foi desenhado sob a ótica de **Storytelling**, priorizando a hierarquia visual (**Pirâmide Invertida**) e métricas de valor para facilitar a tomada de decisão executiva.

### **Métricas Estratégicas (DAX):**
* **Receita Total:** `Receita Total = SUM(f_transactions[total_item_value])`
* **Base de Usuários:** `Total Usuarios Unicos = DISTINCTCOUNT(f_transactions[user_id])`
* **ARPU (Average Revenue Per User):** Principal KPI de saúde da base, medindo a rentabilidade média por cliente único.
* **Média Móvel (3 Meses):** Utilizada no gráfico de evolução para suavizar picos sazonais e identificar tendências reais de crescimento.
  ```dax
  Media Movel 3M = 
  AVERAGEX(
      DATESINPERIOD('d_date'[date_id], LASTDATE('d_date'[date_id]), -3, MONTH),
      [Receita Total]
  )
* **Mês Anterior:** `Receita Mes Anterior = CALCULATE([Receita Total], DATEADD('d_date'[date_id], -1, MONTH))`
* **Título Dinâmico:** Medida que contextualiza os filtros aplicados e informa o frescor (timestamp) da última carga de dados.

### **Componentes do Painel:**
* **KPI Cards:** Visão macro dos indicadores principais acompanhados de *picos* de tendência.
* **Evolução Temporal (Área):** Gráfico comparativo do histórico de faturamento vs. Média Móvel de 3 meses para suavização de ruídos.
* **Vendas:** Distribuição proporcional da receita por categoria e produto.
* **Ranking Top 5 (Barras):** Identificação visual dos 5 produtos que geram maior impacto financeiro no portfólio.
* **Geolocalização (Mapa):** Distribuição espacial das vendas e concentração de usuários utilizando os dados da cidade do usuário que foram capturados na ingestão.

![Aqui podemos ver o layout do dashobard](./data/dashboard.png)

Obs: O arquivo PBIX (Power BI Desktop) contendo o dashboard completo com todas as visualizações e medidas DAX encontra-se na pasta `dashboard/`.

## 5. Principais Desafios e Soluções

* **Duplicidade de Ingestão:** Resolvido com a técnica de Snapshot na camada Silver, permitindo que a Bronze funcione como um log histórico imutável sem poluir o modelo final.
* **Integridade Referencial:** Superado com a definição de `PRIMARY KEY` e `FOREIGN KEY` (Not Enforced) no BigQuery, permitindo que o Power BI identifique relacionamentos automaticamente.
* **Limitação do Free Tier:** Identificado o erro 403 de faturamento, resolvido com a orientação de ativação da conta de faturamento para permitir comandos de manipulação de dados (DML).
* **Consumo de Dados Aninhados:** Tratado via `pd.json_normalize` no `extrator.py`, convertendo objetos JSON complexos (como endereços e ratings) em colunas planas.
* **Storytelling:** Conversão de métricas brutas em títulos dinâmicos e intuitivos que informam o contexto dos filtros e o frescor da carga de dados.

---

## 6. Sugestões de Melhorias e Próximos Passos

1.  **Orquestração:** Migrar a execução do `etl.py` para um orquestrador como **Apache Airflow** ou **GitHub Actions** para execuções agendadas.
2.  **Data Quality:** Implementar testes de dados mais complexos antes da carga na camada Gold.
3.  **dbt (Data Build Tool):** Utilizar dbt para gerenciar as transformações na Silver e Gold, adicionando documentação e linhagem de dados nativa.
4.  **Inteligência Proativa:** Configurar alertas de queda no ARPU diretamente no Power BI Service.
5. **Enriquecimento de Massa de Dados:** Popular a base com um volume maior de dados distribuídos historicamente. Isso permitirá um teste visual mais robusto do dashboard e a validação precisa de métricas de inteligência de tempo, como a **Receita do Mês Anterior**.
6. **Análise Comparativa Visual:** Implementação de componentes visuais de "Indicadores" (KPI Cards) que apresentem a variação percentual e absoluta entre o mês atual e o anterior, facilitando a leitura imediata de crescimento ou retração.
---
**Desenvolvido por:** Alexandre Cláudio de Almeida
