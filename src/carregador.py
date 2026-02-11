import os
import logging
from datetime import datetime
from dotenv import load_dotenv
from google.cloud import bigquery


class Carregador:
    """Classe responsável pelas cargas em BigQuery (bronze e orquestração gold)."""
    def __init__(self):
        load_dotenv()
        self.project_id = os.getenv('BQ_PROJECT_ID')
        self.dataset_bronze = f"{self.project_id}.bronze_fakestore"
        self.dataset_silver = f"{self.project_id}.silver_fakestore"
        self.dataset_gold = f"{self.project_id}.gold_fakestore"
        self.bq_client = bigquery.Client()

    def carga_bronze(self, df, tabela: str):
        table_id = f"{self.dataset_bronze}.{tabela}"
        df['_ingestion_at'] = datetime.now()
        job_config = bigquery.LoadJobConfig(write_disposition="WRITE_APPEND")
        self.bq_client.load_table_from_dataframe(df, table_id, job_config=job_config).result()
        logging.info(f"Bronze: tabela {tabela} atualizada.")

    def carga_gold_incremental(self):
        logging.info("Iniciando Transformação na Camada Gold...")

        queries = {
            "d_date": f"""
                INSERT INTO `{self.dataset_gold}.d_date` (date_id, year, month, month_name, quarter)
                SELECT d, EXTRACT(YEAR FROM d), EXTRACT(MONTH FROM d), FORMAT_DATE('%B', d), EXTRACT(QUARTER FROM d)
                FROM UNNEST(GENERATE_DATE_ARRAY('2020-01-01', DATE_ADD(CURRENT_DATE(), INTERVAL 2 YEAR))) AS d
                WHERE d NOT IN (SELECT date_id FROM `{self.dataset_gold}.d_date`)
            """,

            "d_products": f"""
                MERGE `{self.dataset_gold}.d_products` T
                USING `{self.dataset_silver}.v_stg_products` S
                ON T.product_id = S.product_id
                WHEN MATCHED AND (T.unit_price != S.unit_price OR T.title != S.title) THEN
                    UPDATE SET 
                        title = S.title, 
                        category = S.category, 
                        unit_price = S.unit_price, 
                        rate = S.rate,
                        rating_count = S.rating_count,
                        image = S.image,
                        _last_updated = CURRENT_TIMESTAMP()
                WHEN NOT MATCHED THEN
                    INSERT (product_id, title, category, unit_price, rate, rating_count, image, _last_updated)
                    VALUES (product_id, title, category, unit_price, rate, rating_count, image, CURRENT_TIMESTAMP())
            """,

            "d_users": f"""
                MERGE `{self.dataset_gold}.d_users` T
                USING `{self.dataset_silver}.v_stg_users` S
                ON T.user_id = S.user_id
                WHEN MATCHED AND (T.email != S.email OR T.city != S.city OR T.full_name != S.full_name) THEN
                    UPDATE SET 
                        full_name = S.full_name, 
                        email = S.email, 
                        city = S.city, 
                        street = S.street, 
                        zipcode = S.zipcode,
                        latitude = S.latitude,
                        longitude = S.longitude,
                        _last_updated = CURRENT_TIMESTAMP()
                WHEN NOT MATCHED THEN
                    INSERT (user_id, full_name, username, email, city, street, zipcode, latitude, longitude, _last_updated)
                    VALUES (user_id, full_name, username, email, city, street, zipcode, latitude, longitude, CURRENT_TIMESTAMP())
            """,

            "f_transactions": f"""
                MERGE `{self.dataset_gold}.f_transactions` T
                USING (
                    SELECT t.*, p.unit_price, ROUND(t.quantity * p.unit_price, 2) AS total_item_value
                    FROM `{self.dataset_silver}.v_stg_transactions` t
                    JOIN `{self.dataset_gold}.d_products` p ON t.product_id = p.product_id
                ) S
                ON T.transaction_id = S.transaction_id AND T.product_id = S.product_id
                WHEN NOT MATCHED THEN
                    INSERT (transaction_id, date_id, user_id, product_id, quantity, unit_price, total_item_value, _ingested_at)
                    VALUES (transaction_id, date_id, user_id, product_id, quantity, unit_price, total_item_value, CURRENT_TIMESTAMP())
            """,
        }

        for tabela, sql in queries.items():
            try:
                self.bq_client.query(sql).result()
                logging.info(f"Gold: {tabela} processada de forma incremental.")
            except Exception as e:
                logging.error(f"Erro ao processar a tabela {tabela}: {e}")
