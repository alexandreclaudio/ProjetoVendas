# Pipeline ETL FakeStore - Arquitetura Medallion & Star Schema

## 1. Visão Geral da Solução
Este projeto implementa um pipeline de dados robusto (ETL/ELT) que extrai informações da **FakeStore API**, processa-as utilizando Python e as armazena no **Google BigQuery** seguindo a arquitetura **Medallion**. O objetivo final é fornecer um modelo de dados dimensional (**Star Schema**) pronto para consumo analítico e integração com a ferramenta Power BI.



### Camadas de Dados:
* **Bronze:** Dados brutos extraídos da API com adição de metadados de ingestão (`_ingestion_at`). 
* **Silver:** Camada de visualização (Views) que realiza a limpeza, tipagem correta e a **deduplicação** de registros.
* **Gold:** Tabelas físicas estruturadas em Fatos e Dimensões com suporte a cargas incrementais (Upsert) e chaves relacionais.

---

## 2. Principais Decisões Técnicas Adotadas

* **Arquitetura ELT (Extract, Load, Transform):** O Python é utilizado para a ingestão de dados complexos (API/JSON), enquanto o SQL do BigQuery realiza as transformações e modelagem dimensional, aproveitando o poder de processamento nativo da nuvem. Na pasta data/ são apresentados alguns prints das tabelas populadas neste projeto.
* **Idempotência com MERGE (DML):** Para evitar duplicidade na camada Gold, foi utilizado o comando `MERGE`. Ele identifica registros existentes por meio de chaves primárias e decide entre atualizar (`UPDATE`) ou inserir (`INSERT`).
* **Deduplicação na Silver:** Implementação da função de janela `ROW_NUMBER() OVER(PARTITION BY id ORDER BY _ingestion_at DESC)` para garantir que apenas a versão mais recente de um registro seja processada pela Gold, mesmo que a Bronze contenha duplicatas.
* **Star Schema Profissional:** * **Dimensões:** `d_users` (com geolocalização), `d_products` (com ratings e imagens) e `d_date`.
    * **Fato:** `f_transactions` (com itens explodidos e cálculos de valor total).
* **Calendário Dinâmico:** A dimensão de data é gerada via script SQL que garante cobertura desde o início do projeto até 2 anos no futuro, eliminando manutenção manual.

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

## 4. Principais Desafios e Soluções

* **Duplicidade de Ingestão:** Resolvido com a técnica de Snapshot na camada Silver, permitindo que a Bronze funcione como um log histórico imutável sem poluir o modelo final.
* **Integridade Referencial:** Superado com a definição de `PRIMARY KEY` e `FOREIGN KEY` (Not Enforced) no BigQuery, permitindo que o Power BI identifique relacionamentos automaticamente.
* **Limitação do Free Tier:** Identificado o erro 403 de faturamento, resolvido com a orientação de ativação da conta de faturamento para permitir comandos de manipulação de dados (DML).
* **Consumo de Dados Aninhados:** Tratado via `pd.json_normalize` no `extrator.py`, convertendo objetos JSON complexos (como endereços e ratings) em colunas planas.

---

## 5. Sugestões de Melhorias e Próximos Passos

1.  **Orquestração:** Migrar a execução do `etl.py` para um orquestrador como **Apache Airflow** ou **GitHub Actions** para execuções agendadas.
2.  **Data Quality:** Implementar testes de dados mais complexos antes da carga na camada Gold.
3.  **dbt (Data Build Tool):** Utilizar dbt para gerenciar as transformações na Silver e Gold, adicionando documentação e linhagem de dados nativa.

---
**Desenvolvido por:** Alexandre Cláudio de Almeida