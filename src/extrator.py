import logging
import pandas as pd
import requests


class extrator:
    """Classe responsável pela extração e pré-processamento dos dados da FakeStore API."""
    def __init__(self, base_url: str = "https://fakestoreapi.com"):
        self.base_url = base_url

    def consumir_api(self, endpoint: str):
        try:
            logging.info(f"Extraindo dados de: {endpoint}")
            response = requests.get(f"{self.base_url}/{endpoint}", timeout=15)
            response.raise_for_status()
            return response.json()
        except Exception as e:
            logging.error(f"Erro na extração de {endpoint}: {e}")
            return []

    def processar_usuarios(self):
        data = self.consumir_api("users")
        df = pd.json_normalize(data, sep='_')

        df['id'] = df['id'].astype(int)
        df['address_number'] = pd.to_numeric(df.get('address_number', None), errors='coerce')
        df['address_geolocation_lat'] = pd.to_numeric(df.get('address_geolocation_lat', None), errors='coerce').astype('float64')
        df['address_geolocation_long'] = pd.to_numeric(df.get('address_geolocation_long', None), errors='coerce').astype('float64')
        return df

    def processar_produtos(self):
        data = self.consumir_api("products")
        df = pd.json_normalize(data, sep='_')

        df['price'] = pd.to_numeric(df['price'])
        df['rating_rate'] = pd.to_numeric(df['rating_rate'])
        df['rating_count'] = df['rating_count'].astype(int)
        return df

    def processar_carrinhos(self):
        data = self.consumir_api("carts")
        df = pd.json_normalize(data)

        df_exploded = df.explode('products').reset_index(drop=True)
        df_items = pd.json_normalize(df_exploded['products'])
        df_final = pd.concat([df_exploded.drop(columns=['products']), df_items], axis=1)
        df_final['date'] = pd.to_datetime(df_final['date'])
        return df_final
import logging
import pandas as pd
import requests


class Extrator:
    """Classe responsável pela extração e pré-processamento dos dados da FakeStore API."""
    def __init__(self, base_url: str = "https://fakestoreapi.com"):
        self.base_url = base_url

    def consumir_api(self, endpoint: str):
        try:
            logging.info(f"Extraindo dados de: {endpoint}")
            response = requests.get(f"{self.base_url}/{endpoint}", timeout=15)
            response.raise_for_status()
            return response.json()
        except Exception as e:
            logging.error(f"Erro na extração de {endpoint}: {e}")
            return []

    def processar_usuarios(self):
        data = self.consumir_api("users")
        df = pd.json_normalize(data, sep='_')

        df['id'] = df['id'].astype(int)
        df['address_number'] = pd.to_numeric(df.get('address_number', None), errors='coerce')
        df['address_geolocation_lat'] = pd.to_numeric(df.get('address_geolocation_lat', None), errors='coerce').astype('float64')
        df['address_geolocation_long'] = pd.to_numeric(df.get('address_geolocation_long', None), errors='coerce').astype('float64')
        return df

    def processar_produtos(self):
        data = self.consumir_api("products")
        df = pd.json_normalize(data, sep='_')

        df['price'] = pd.to_numeric(df['price'])
        df['rating_rate'] = pd.to_numeric(df['rating_rate'], errors='coerce').astype(float)
        df['rating_count'] = pd.to_numeric(df['rating_count'], errors='coerce').fillna(0).astype(int)
        return df

    def processar_carrinhos(self):
        data = self.consumir_api("carts")
        df = pd.json_normalize(data)

        df_exploded = df.explode('products').reset_index(drop=True)
        df_items = pd.json_normalize(df_exploded['products'])
        df_final = pd.concat([df_exploded.drop(columns=['products']), df_items], axis=1)
        df_final['date'] = pd.to_datetime(df_final['date'])
        return df_final
