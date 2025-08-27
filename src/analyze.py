import os
import logging
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import sum, col, when, desc

# Configuração do logging para mensagens claras
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

# --- CONFIGURAÇÕES CARREGADAS DO AMBIENTE ---
POSTGRES_USER = os.getenv('POSTGRES_USER')
POSTGRES_PASSWORD = os.getenv('POSTGRES_PASSWORD')
POSTGRES_DB = os.getenv('POSTGRES_DB')
POSTGRES_HOST = os.getenv('POSTGRES_HOST')
POSTGRES_PORT = os.getenv('POSTGRES_PORT', 5432)
SPARK_APP_NAME = os.getenv('SPARK_APP_NAME', 'AnatelAnalyzer')
SPARK_DRIVER_MEMORY = os.getenv('SPARK_DRIVER_MEMORY', '8g')
SPARK_JARS = os.getenv('SPARK_JARS')

class AnatelAnalyzer:
    """
    Realiza análises sobre os dados consolidados da Anatel, 
    replicando a lógica do notebook analise_exploratoria.ipynb.
    """

    def __init__(self):
        self.spark = self._create_spark_session()
        self.jdbc_url = f"jdbc:postgresql://{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
        self.db_properties = {
            "user": POSTGRES_USER,
            "password": POSTGRES_PASSWORD,
            "driver": "org.postgresql.Driver"
        }
        self.source_table = "acessos_banda_larga_consolidado"

    def _create_spark_session(self) -> SparkSession:
        """Cria e configura a Spark Session."""
        logging.info("Criando Spark Session para análises...")
        session = SparkSession.builder \
            .appName(SPARK_APP_NAME) \
            .master("local[*]") \
            .config("spark.driver.memory", SPARK_DRIVER_MEMORY) \
            .config("spark.driver.extraClassPath", SPARK_JARS) \
            .config("spark.sql.shuffle.partitions", "200") \
            .getOrCreate()
        session.sparkContext.setLogLevel("WARN")
        return session

    def run_analysis_by_region_uf(self):
        """
        Calcula o total de acessos por região e por UF para o último ano disponível.
        Salva os resultados em tabelas separadas.
        """
        logging.info("--- Iniciando Análise 2.1: Acessos por Região e UF (Último Ano) ---")

        logging.info("Descobrindo o último ano disponível...")
        query_max_ano = f"(SELECT MAX(ano) as max_ano FROM {self.source_table}) as t"
        ultimo_ano = self.spark.read.jdbc(url=self.jdbc_url, table=query_max_ano, properties=self.db_properties).first().max_ano
        logging.info(f"Último ano disponível nos dados: {ultimo_ano}")

        logging.info(f"Carregando dados apenas para o ano de {ultimo_ano}...")
        query_ultimo_ano = f"(SELECT * FROM {self.source_table} WHERE ano = {ultimo_ano}) as dados_filtrados"
        df_ultimo_ano = self.spark.read.jdbc(url=self.jdbc_url, table=query_ultimo_ano, properties=self.db_properties)
        
        # Análise por Região
        logging.info("Analisando total de acessos por Região...")
        mapeamento_regioes = {
            'Norte': ['AC', 'AP', 'AM', 'PA', 'RO', 'RR', 'TO'],
            'Nordeste': ['AL', 'BA', 'CE', 'MA', 'PB', 'PE', 'PI', 'RN', 'SE'],
            'Centro-Oeste': ['DF', 'GO', 'MT', 'MS'],
            'Sudeste': ['ES', 'MG', 'RJ', 'SP'],
            'Sul': ['PR', 'SC', 'RS']
        }
        when_clause = None
        for regiao, ufs in mapeamento_regioes.items():
            when_clause = when(col("uf").isin(ufs), regiao) if when_clause is None else when_clause.when(col("uf").isin(ufs), regiao)
        
        df_com_regiao = df_ultimo_ano.withColumn("regiao", when_clause.otherwise("Não Identificada"))
        resultado_regiao = df_com_regiao.groupBy("regiao").agg(sum("acessos").alias("total_acessos")).orderBy(desc("total_acessos"))
        
        # Análise por UF
        logging.info("Analisando total de acessos por UF...")
        resultado_uf = df_ultimo_ano.groupBy("uf").agg(sum("acessos").alias("total_acessos")).orderBy(desc("total_acessos"))

        # Salvar resultados
        logging.info("Salvando resultados das análises...")
        resultado_regiao.write.jdbc(url=self.jdbc_url, table="analise_acessos_por_regiao_ultimo_ano", mode="overwrite", properties=self.db_properties)
        resultado_uf.write.jdbc(url=self.jdbc_url, table="analise_acessos_por_uf_ultimo_ano", mode="overwrite", properties=self.db_properties)
        
        logging.info("Análise por Região e UF concluída. ✅")

    def run_analysis_by_technology_evolution(self):
        """
        Calcula a evolução do número de acessos por tecnologia nos últimos 3 anos.
        Salva o resultado em uma tabela.
        """
        logging.info("--- Iniciando Análise 2.2: Evolução por Tecnologia (Últimos 3 Anos) ---")

        logging.info("Descobrindo os últimos 3 anos disponíveis...")
        query_ultimos_anos = f"(SELECT DISTINCT ano FROM {self.source_table} ORDER BY ano DESC LIMIT 3) as t"
        ultimos_tres_anos_rows = self.spark.read.jdbc(url=self.jdbc_url, table=query_ultimos_anos, properties=self.db_properties).collect()
        ultimos_tres_anos = [row.ano for row in ultimos_tres_anos_rows]
        logging.info(f"Analisando a evolução para os anos: {ultimos_tres_anos}")

        anos_para_filtro = ", ".join(map(str, ultimos_tres_anos))
        query_dados_filtrados = f"(SELECT ano, tecnologia, acessos FROM {self.source_table} WHERE ano IN ({anos_para_filtro})) as dados_filtrados"
        df_dados_filtrados = self.spark.read.jdbc(url=self.jdbc_url, table=query_dados_filtrados, properties=self.db_properties)

        logging.info("Analisando evolução por tecnologia...")
        resultado_tecnologia = df_dados_filtrados \
            .groupBy("ano", "tecnologia") \
            .agg(sum("acessos").alias("total_acessos")) \
            .orderBy("ano", desc("total_acessos"))
            
        logging.info("Salvando resultado da análise...")
        resultado_tecnologia.write.jdbc(url=self.jdbc_url, table="analise_evolucao_tecnologia_3_anos", mode="overwrite", properties=self.db_properties)
        
        logging.info("Análise de evolução por tecnologia concluída. ✅")

    def run_all(self):
        """Orquestra a execução de todas as análises."""
        logging.info("===== INICIANDO SCRIPT DE ANÁLISE DE DADOS DA ANATEL =====")
        self.run_analysis_by_region_uf()
        self.run_analysis_by_technology_evolution()
        logging.info("===== SCRIPT DE ANÁLISE CONCLUÍDO COM SUCESSO =====")

    def stop(self):
        """Encerra a Spark Session."""
        if self.spark:
            logging.info("Encerrando a Spark Session.")
            self.spark.stop()

if __name__ == "__main__":
    analyzer = None
    try:
        analyzer = AnatelAnalyzer()
        analyzer.run_all()
    except Exception as e:
        logging.error(f"Ocorreu um erro fatal durante a execução das análises: {e}", exc_info=True)
    finally:
        if analyzer:
            analyzer.stop()
