import os
import requests
import json
import zipfile
from datetime import datetime, timezone
from tqdm import tqdm
import logging
import psycopg2

# Configuração do logging para mensagens claras e padronizadas
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

class Config:
    """Carrega e centraliza todas as configurações a partir de variáveis de ambiente."""
    def __init__(self):
        self.db_params = {
            "host": os.getenv('POSTGRES_HOST'),
            "port": os.getenv('POSTGRES_PORT', 5432),
            "database": os.getenv('POSTGRES_DB'),
            "user": os.getenv('POSTGRES_USER'),
            "password": os.getenv('POSTGRES_PASSWORD')
        }
        self.bronze_path = os.getenv('BRONZE_PATH', "/home/jovyan/work/data/datalake")
        self.unzipped_path = os.getenv('UNZIPPED_PATH', "/home/jovyan/work/data/datalake/unzipped")
        self.metadata_key = "anatel_banda_larga_etag"

class MetadataManager:
    """Gerencia a leitura e escrita de metadados do pipeline no PostgreSQL."""
    def __init__(self, db_params, metadata_key):
        self.db_params = db_params
        self.metadata_key = metadata_key
        self._ensure_metadata_table_exists()

    def _get_connection(self):
        return psycopg2.connect(**self.db_params)

    def _ensure_metadata_table_exists(self):
        """Garante que a tabela de metadados existe no banco de dados."""
        conn = None
        try:
            conn = self._get_connection()
            cur = conn.cursor()
            create_table_query = """
            CREATE TABLE IF NOT EXISTS pipeline_metadata (
                key VARCHAR(255) PRIMARY KEY,
                value VARCHAR(255) NOT NULL,
                updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
            );
            """
            cur.execute(create_table_query)
            conn.commit()
            cur.close()
            logging.info("Tabela 'pipeline_metadata' verificada/criada com sucesso.")
        except psycopg2.Error as e:
            logging.error(f"Erro ao verificar/criar a tabela de metadados: {e}")
            raise
        finally:
            if conn:
                conn.close()

    def read_last_etag(self) -> str | None:
        """Lê o último ETag salvo da tabela de metadados."""
        conn = None
        try:
            conn = self._get_connection()
            cur = conn.cursor()
            cur.execute("SELECT value FROM pipeline_metadata WHERE key = %s", (self.metadata_key,))
            result = cur.fetchone()
            cur.close()
            return result[0] if result else None
        except psycopg2.Error as e:
            logging.error(f"Erro ao ler ETag do banco de dados: {e}")
            return None
        finally:
            if conn:
                conn.close()

    def save_new_etag(self, etag: str):
        """Salva ou atualiza o novo ETag na tabela de metadados."""
        conn = None
        try:
            conn = self._get_connection()
            cur = conn.cursor()
            query = """
                INSERT INTO pipeline_metadata (key, value, updated_at)
                VALUES (%s, %s, %s)
                ON CONFLICT (key) DO UPDATE SET
                    value = EXCLUDED.value,
                    updated_at = EXCLUDED.updated_at;
            """
            utc_now = datetime.now(timezone.utc)
            cur.execute(query, (self.metadata_key, etag, utc_now))
            conn.commit()
            cur.close()
            logging.info(f"ETag no banco de dados atualizado para: {etag}")
        except psycopg2.Error as e:
            logging.error(f"Erro ao salvar ETag no banco de dados: {e}")
        finally:
            if conn:
                conn.close()

class DataDownloader:
    """Responsável por verificar, baixar e descompactar o arquivo."""
    def __init__(self):
        self.download_url = "https://www.anatel.gov.br/dadosabertos/paineis_de_dados/acessos/acessos_banda_larga_fixa.zip"
        self.headers = {'User-Agent': 'Mozilla/5.0'}

    def get_server_etag(self) -> str | None:
        """Faz uma requisição HEAD para obter o ETag do arquivo no servidor."""
        try:
            response = requests.head(self.download_url, headers=self.headers)
            response.raise_for_status()
            etag = response.headers.get('ETag', '').strip('"')
            if etag:
                logging.info(f"ETag encontrado no servidor: {etag}")
                return etag
            else:
                logging.warning("Cabeçalho ETag não encontrado no servidor.")
                return None
        except requests.exceptions.RequestException as e:
            logging.error(f"ERRO ao verificar o recurso no servidor: {e}")
            return None

    def download_file(self, destination_path: str) -> bool:
        """Baixa o arquivo completo de uma URL."""
        logging.info(f"Iniciando download de: {self.download_url}")
        try:
            with requests.get(self.download_url, stream=True, headers=self.headers) as r:
                r.raise_for_status()
                tamanho_total = int(r.headers.get('content-length', 0))
                progresso = tqdm(total=tamanho_total, unit='iB', unit_scale=True, desc="Baixando")
                with open(destination_path, 'wb') as f:
                    for chunk in r.iter_content(chunk_size=8192):
                        progresso.update(len(chunk))
                        f.write(chunk)
                progresso.close()
            logging.info("Download concluído com sucesso!")
            return True
        except requests.exceptions.RequestException as e:
            logging.error(f"Erro ao baixar o arquivo: {e}")
            return False

    def unzip_file(self, zip_path: str, extract_path: str):
        """Descompacta um arquivo .zip para um diretório de destino com uma barra de progresso."""
        logging.info(f"Iniciando descompactação de {zip_path}...")
        try:
            os.makedirs(extract_path, exist_ok=True)
            with zipfile.ZipFile(zip_path, 'r') as zip_ref:
                # Pega a lista de todos os arquivos dentro do zip
                lista_arquivos = zip_ref.infolist()
                
                # Cria a barra de progresso com base no número de arquivos
                progresso = tqdm(lista_arquivos, unit='file', desc="Descompactando")
                
                # Itera sobre cada arquivo, extraindo um por um
                for arquivo in progresso:
                    zip_ref.extract(arquivo, extract_path)

            logging.info(f"Arquivos descompactados com sucesso em: {extract_path}")
        except zipfile.BadZipFile:
            logging.error(f"Erro: O arquivo {zip_path} não é um arquivo zip válido ou está corrompido.")
        except Exception as e:
            logging.error(f"Erro inesperado ao descompactar o arquivo: {e}")

class PipelineOrchestrator:
    """Orquestra o pipeline de download e descompactação."""
    def __init__(self, config: Config):
        self.config = config
        self.metadata_manager = MetadataManager(config.db_params, config.metadata_key)
        self.downloader = DataDownloader()

    def run(self):
        """Executa a lógica principal do pipeline."""
        server_etag = self.downloader.get_server_etag()
        if not server_etag:
            print(json.dumps({"novos_dados": False, "motivo": "Falha ao verificar ETag no servidor"}))
            return

        local_etag = self.metadata_manager.read_last_etag()

        if server_etag != local_etag:
            logging.info(f"Nova versão encontrada (ETag mudou de '{local_etag}' para '{server_etag}'). Iniciando download.")
            zip_destination = os.path.join(self.config.bronze_path, "Acessos_Banda_Larga_Fixa.zip")
            
            sucesso_download = self.downloader.download_file(zip_destination)
            
            if sucesso_download:
                self.downloader.unzip_file(zip_path=zip_destination, extract_path=self.config.unzipped_path)
                self.metadata_manager.save_new_etag(server_etag)
                print(json.dumps({"novos_dados": True}))
            else:
                print(json.dumps({"novos_dados": False, "motivo": "Falha no download"}))
        else:
            logging.info("Dados já estão atualizados (ETag é o mesmo).")
            print(json.dumps({"novos_dados": False, "motivo": "Dados já atualizados"}))

if __name__ == "__main__":
    configuracoes = Config()
    pipeline = PipelineOrchestrator(config=configuracoes)
    pipeline.run()