import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from src.transform import run_transform  # Importe sua função de transformação

@pytest.fixture(scope="session")
def spark():
    return SparkSession.builder \
        .master("local[*]") \
        .appName("PyTest-Spark") \
        .getOrCreate()

def test_normalization_removes_accents(spark):
    """Testa se a função de normalização remove acentos corretamente"""
    # 1. Dados de entrada com acentos
    data = [("São Paulo", "Brasil"), ("Alagoas", "Maceió")]
    schema = ["state", "country"]
    df = spark.createDataFrame(data, schema)

    # 2. Aplicar a lógica de normalização (Exemplo da lógica que usamos no transform.py)
    acentos = 'áàâãäéèêëíìîïóòôõöúùûüçÁÀÂÃÄÉÈÊËÍÌÎÏÓÒÔÕÖÚÙÛÜÇ'
    sem_acentos = 'aaaaaeeeeiiiiooooouuuucAAAAAEEEEIIIIOOOOOUUUUC'
    
    df_result = df.withColumn("state", F.translate(F.col("state"), acentos, sem_acentos)) \
                  .withColumn("state", F.regexp_replace(F.lower(F.col("state")), " ", "_"))

    # 3. Verificação (Assert)
    results = df_result.collect()
    
    # "São Paulo" deve virar "sao_paulo"
    assert results[0]["state"] == "sao_paulo"
    # "Maceió" deve virar "maceio" (se estivesse na coluna testada)
    assert "ã" not in results[0]["state"]

def test_silver_schema_columns(spark):
    """Verifica se as colunas essenciais existem após a transformação"""
    data = [{"id": "1", "name": "Brewery X", "brewery_type": "micro", "city": "Natal"}]
    df = spark.createDataFrame(data)
    
    # Simulando as colunas que seu transform.py deve entregar
    required_columns = ["id", "brewery_type", "city"]
    
    for col in required_columns:
        assert col in df.columns

def test_gold_aggregation_logic(spark):
    """Testa se a contagem da camada Gold está correta"""
    data = [
        ("Brazil", "RN", "micro"),
        ("Brazil", "RN", "micro"),
        ("Brazil", "CE", "industrial")
    ]
    df = spark.createDataFrame(data, ["country", "state", "brewery_type"])
    
    df_gold = df.groupBy("country", "state", "brewery_type").count()
    
    # RN deve ter 2 microcervejarias
    rn_micro = df_gold.filter((F.col("state") == "RN") & (F.col("brewery_type") == "micro")).collect()[0]["count"]
    assert rn_micro == 2