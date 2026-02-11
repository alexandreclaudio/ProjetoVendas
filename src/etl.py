import logging
from dotenv import load_dotenv

from extrator import extrator
from carregador import Carregador


# Configuração de Logs
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')


class ETLOrquestrador:
    """Orquestra a execução do pipeline."""
    def __init__(self):
        load_dotenv()
        self.extrator = extrator()
        self.carregador = Carregador()

    def executar(self):

        logging.info("=== Pipeline Iniciado ===")
        # 1. Ingestão
        df_users = self.extrator.processar_usuarios()
        df_products = self.extrator.processar_produtos()
        df_carts = self.extrator.processar_carrinhos()

        # 2. Carga Bronze
        self.carregador.carga_bronze(df_users, "users")
        self.carregador.carga_bronze(df_products, "products")
        self.carregador.carga_bronze(df_carts, "transactions")

        # 3. Modelagem Gold (Processamento ELT)
        self.carregador.carga_gold_incremental()

        logging.info("=== Pipeline Finalizado com Sucesso ===")


if __name__ == "__main__":
    etl = ETLOrquestrador()
    etl.executar()