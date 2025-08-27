import os
import logging
import datetime
from functools import reduce
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, lit, split, to_date, sha2, concat_ws, make_date, expr
from tqdm import tqdm

# Configuração do logging para mensagens claras
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

# --- CONFIGURAÇÕES CARREGADAS DO AMBIENTE ---
POSTGRES_USER = os.getenv('POSTGRES_USER')
POSTGRES_PASSWORD = os.getenv('POSTGRES_PASSWORD')
POSTGRES_DB = os.getenv('POSTGRES_DB')
POSTGRES_HOST = os.getenv('POSTGRES_HOST')
POSTGRES_PORT = os.getenv('POSTGRES_PORT', 5432)
SPARK_APP_NAME = os.getenv('SPARK_APP_NAME', 'AnatelETLProcessor')
SPARK_DRIVER_MEMORY = os.getenv('SPARK_DRIVER_MEMORY', '8g')
SPARK_JARS = os.getenv('SPARK_JARS')
UNZIPPED_PATH = os.getenv('UNZIPPED_PATH')

class AnatelETLProcessor:
    """
    Encapsula o pipeline de ETL para os dados da Anatel, com lógica para criar ou atualizar tabelas.
    """

    def __init__(self, spark: SparkSession, unzipped_path: str):
        self.spark = spark
        self.unzipped_path = unzipped_path
        self.jdbc_url = f"jdbc:postgresql://{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
        self.db_properties = {
            "user": POSTGRES_USER,
            "password": POSTGRES_PASSWORD,
            "driver": "org.postgresql.Driver"
        }

    def _table_exists(self, table_name: str) -> bool:
        """Verifica se uma tabela existe de forma otimizada."""
        query = f"(SELECT 1 FROM information_schema.tables WHERE table_schema = 'public' AND table_name = '{table_name}' LIMIT 1) as t"
        try:
            result_df = self.spark.read.jdbc(url=self.jdbc_url, table=query, properties=self.db_properties)
            return len(result_df.head(1)) > 0
        except Exception as e:
            logging.error(f"Não foi possível verificar a existência da tabela {table_name}: {e}")
            return False

    def _robust_csv_reader(self, file_paths: list, target_schema: list, description: str) -> DataFrame:
        """Lê múltiplos CSVs, garantindo que todos tenham o schema alvo."""
        harmonized_dfs = []
        for file_path in tqdm(sorted(file_paths), desc=description):
            df_temp = self.spark.read.csv(file_path, header=True, sep=';', encoding='UTF-8', inferSchema=True)
            for col_name in target_schema:
                if col_name not in df_temp.columns:
                    df_temp = df_temp.withColumn(col_name, lit(None))
            harmonized_dfs.append(df_temp.select(target_schema))
        return reduce(DataFrame.unionByName, harmonized_dfs)

    def extract(self) -> tuple[DataFrame, DataFrame]:
        """Extrai os dados dos arquivos CSV da pasta unzipped."""
        logging.info("--- Iniciando Etapa 1: Extração Robusta ---")
        all_files = os.listdir(self.unzipped_path)

        access_files = [os.path.join(self.unzipped_path, f) for f in all_files if f.endswith('.csv') and not any(k in f for k in ['Colunas', 'Total', 'Densidade'])]
        schema_access = ["Ano", "Mês", "Grupo Econômico", "Empresa", "CNPJ", "Porte da Prestadora", "UF", "Município", "Código IBGE Município", "Faixa de Velocidade", "Tecnologia", "Meio de Acesso", "Acessos"]
        df_acessos_raw = self._robust_csv_reader(access_files, schema_access, "Lendo arquivos de Acesso")

        column_files = [os.path.join(self.unzipped_path, f) for f in all_files if '_Colunas.csv' in f]
        dfs_colunas = [self.spark.read.csv(f, header=True, sep=';', encoding='UTF-8', inferSchema=True) for f in tqdm(column_files, desc="Lendo arquivos de Colunas")]
        df_colunas_raw = reduce(lambda df1, df2: df1.unionByName(df2, allowMissingColumns=True), dfs_colunas)
        
        return df_acessos_raw, df_colunas_raw

    def load_staging(self, df_acessos_raw: DataFrame, df_colunas_raw: DataFrame):
        """Carrega os dados brutos nas tabelas de staging, sempre sobrescrevendo para refletir a fonte."""
        logging.info("--- Iniciando Etapa 2: Carga para Staging ---")
        with tqdm(total=2, desc="Carregando para Staging") as pbar:
            pbar.set_description("Tabela 'staging_acessos_raw'")
            df_acessos_raw.write.jdbc(url=self.jdbc_url, table="staging_acessos_raw", mode="overwrite", properties=self.db_properties)
            pbar.update(1)
            
            pbar.set_description("Tabela 'staging_colunas_raw'")
            df_colunas_raw.write.jdbc(url=self.jdbc_url, table="staging_colunas_raw", mode="overwrite", properties=self.db_properties)
            pbar.update(1)
        logging.info("Tabelas de staging carregadas/atualizadas com sucesso.")

    def transform_and_consolidate(self, df_acessos_raw: DataFrame, df_colunas_raw: DataFrame) -> DataFrame:
        """Transforma e consolida os dados brutos em um DataFrame final (gold)."""
        logging.info("--- Iniciando Etapa 3: Transformação e Consolidação ---")
        
        df_silver = df_acessos_raw.select(
            col("Ano").cast("integer").alias("ano"), col("Mês").cast("integer").alias("mes"),
            col("Grupo Econômico").alias("grupo_economico"), col("Empresa").alias("empresa"), col("CNPJ").alias("cnpj"),
            col("Porte da Prestadora").alias("porte_prestadora"), col("UF").alias("uf"), col("Município").alias("municipio"),
            col("Código IBGE Município").alias("codigo_ibge_municipio"), col("Faixa de Velocidade").alias("faixa_velocidade"),
            col("Tecnologia").alias("tecnologia"), col("Meio de Acesso").alias("meio_acesso"),
            col("Acessos").cast("long").alias("acessos")
        ).withColumn("data_referencia", make_date(col("ano"), col("mes"), lit(1)))

        id_cols = [c for c in df_colunas_raw.columns if not c.startswith('20')]
        month_cols = [c for c in df_colunas_raw.columns if c.startswith('20')]
        stack_args_list = [f"'{m}', `{m}`" for m in month_cols]
        stack_args_str = ", ".join(stack_args_list)
        stack_expr = f"stack({len(month_cols)}, {stack_args_str}) as (mes_referencia, acessos)"
        
        df_colunas_unpivoted = df_colunas_raw.select(*id_cols, expr(stack_expr))
        df_colunas_long_silver = df_colunas_unpivoted.filter(col("acessos").isNotNull()).withColumn("acessos", col("acessos").cast("long")).withColumn("ano", split(col("mes_referencia"), "-").getItem(0).cast("integer")).withColumn("mes", split(col("mes_referencia"), "-").getItem(1).cast("integer")).withColumn("data_referencia", to_date(col("mes_referencia"), "yyyy-MM")).select("ano", "mes", "data_referencia", "acessos", col("Grupo Econômico").alias("grupo_economico"), col("Empresa").alias("empresa"), col("CNPJ").alias("cnpj"), col("Porte da Prestadora").alias("porte_prestadora"), col("UF").alias("uf"), col("Município").alias("municipio"), col("Código IBGE Município").alias("codigo_ibge_municipio"), col("Faixa de Velocidade").alias("faixa_velocidade"), col("Tecnologia").alias("tecnologia"), col("Meio de Acesso").alias("meio_acesso"), col("Tipo de Pessoa").alias("tipo_pessoa"), col("Tipo de Produto").alias("tipo_produto"))
        
        df_silver_harmonized = df_silver.withColumn("tipo_pessoa", lit(None).cast("string")).withColumn("tipo_produto", lit(None).cast("string"))
        final_cols_order = df_colunas_long_silver.columns
        df_silver_final = df_silver_harmonized.select(final_cols_order)
        df_gold_bruto = df_silver_final.unionByName(df_colunas_long_silver)
        df_gold = df_gold_bruto.distinct()

        id_cols_hash = ['data_referencia', 'cnpj', 'codigo_ibge_municipio', 'faixa_velocidade', 'tecnologia', 'meio_acesso', 'tipo_pessoa', 'tipo_produto']
        df_gold_final = df_gold.withColumn("id", sha2(concat_ws("||", *id_cols_hash), 256))
        
        logging.info("Transformação e consolidação concluídas.")
        return df_gold_final

    def load_gold(self, df: DataFrame, table_name: str):
        """Cria a tabela gold se não existir, ou anexa apenas os novos dados se já existir."""
        logging.info(f"--- Iniciando Etapa 4: Carga da Tabela Gold '{table_name}' ---")

        df_to_load = df
        mode = "overwrite"

        if self._table_exists(table_name):
            logging.info(f"Tabela '{table_name}' encontrada. Verificando dados para atualização.")
            max_date_df = self.spark.read.jdbc(
                url=self.jdbc_url,
                table=f"(SELECT MAX(data_referencia) as max_date FROM {table_name}) as t",
                properties=self.db_properties
            )
            max_date = max_date_df.collect()[0]['max_date']

            if max_date:
                logging.info(f"Última data na tabela: {max_date}. Filtrando registros mais recentes.")
                df_to_load = df.filter(col("data_referencia") > lit(max_date))
                mode = "append"
            else:
                logging.info("Tabela encontrada, mas está vazia. Será feita uma carga completa.")
        else:
            logging.info(f"Tabela '{table_name}' não encontrada. Será criada com uma carga completa.")

        # A ação .count() pode ser pesada. Verificamos se há dados de uma forma mais leve.
        if not df_to_load.head(1):
             logging.info("Nenhum registro novo para carregar.")
             return

        logging.info(f"Iniciando carga de novos registros no modo '{mode}'.")
        df_to_load.write.jdbc(url=self.jdbc_url, table=table_name, mode=mode, properties=self.db_properties)
        logging.info(f"Carga para '{table_name}' concluída. ✅")

    def run(self):
        """Orquestra a execução completa do pipeline de ETL."""
        logging.info("===== INICIANDO PIPELINE DE PROCESSAMENTO ANATEL =====")
        df_acessos_raw, df_colunas_raw = self.extract()
        self.load_staging(df_acessos_raw, df_colunas_raw)
        df_gold = self.transform_and_consolidate(df_acessos_raw, df_colunas_raw)
        self.load_gold(df_gold, "acessos_banda_larga_consolidado")
        logging.info("===== PIPELINE DE PROCESSAMENTO ANATEL CONCLUÍDO =====")

if __name__ == "__main__":
    spark_session = SparkSession.builder \
        .appName(SPARK_APP_NAME) \
        .master("local[*]") \
        .config("spark.driver.memory", SPARK_DRIVER_MEMORY) \
        .config("spark.driver.extraClassPath", SPARK_JARS) \
        .config("spark.sql.shuffle.partitions", "200") \
        .getOrCreate()

    spark_session.sparkContext.setLogLevel("WARN")

    if not UNZIPPED_PATH:
        raise ValueError("A variável de ambiente UNZIPPED_PATH não está definida.")

    processor = AnatelETLProcessor(spark=spark_session, unzipped_path=UNZIPPED_PATH)
    processor.run()
    
    spark_session.stop()
