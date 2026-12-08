from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType
from pyspark.sql.window import Window

import argparse

INPUT_PATH = "s3a://startde-raw/raw_items"
OUTPUT_PATH = "s3a://startde-project/aleksej-izmodenov-lhl8773/seller_items"
APP_NAME = "spark-job-aleksej-izmodenov-lhl8773-items"

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--input-paths",
        required=True,
    )
    parser.add_argument(
        "--output-path",
        required=True,
    )
    return parser.parse_args()


def build_spark_session(app_name: str) -> SparkSession:
    spark = (
        SparkSession.builder
        .appName(app_name)
        .config("spark.hadoop.fs.s3a.endpoint", "https://hb.bizmrg.com")
        .config("spark.hadoop.fs.s3a.access.key", "r7LX3wSCP5ZK1yXupKEVVG")
        .config("spark.hadoop.fs.s3a.secret.key", "3UnRR8kC8Tvq7vNXibyjW5XxS38dUwvojkKzZWP5p6Uw")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )

    return spark

def load_data(spark: SparkSession, input_paths: list[str]) -> DataFrame:
    return (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .parquet(input_paths)
    )


def transform_data(df: DataFrame) -> DataFrame:
    #колнонка подсчета количесвта товаров на которые оформлен возврат
    df = (df.withColumn
          ('returned_items_count',
           F.round(F.col('ordered_items_count') *
           (F.lit(100) - F.col('avg_percent_to_sold') )
           / F.lit(100), 0).cast(IntegerType()))
          )


    #колнка подсчета потенциального дохода от остатков товаров и товаров в заказе
    df = df.withColumn('potential_revenue',
                       (F.col('availability_items_count') + F.col('ordered_items_count')) *
                       F.col('item_price').cast('long')

                       )

    #доход от выполненных заказов с учетом возвратов
    df = df.withColumn(
        'total_revenue',
        F.round(
            F.col('goods_sold_count') * F.col('item_price') * (F.col('avg_percent_to_sold') / 100),
            0
        ).cast('long')
    )
    #среднее количество продаж(в день) с момента запуска
    df = df.withColumn('avg_daily_sales',
                       F.when(F.col('days_on_sell') > 0,
                              F.col('goods_sold_count') / F.col('days_on_sell'))
                       .otherwise(F.lit(0.0)).cast('double')
                       )

    #количество дней которое потребуется для продажи всех доступных остатков товара

    df = df.withColumn('days_to_sold',
                       F.when(F.col('avg_daily_sales') > 0, F.col('availability_items_count')
                              / F.col('avg_daily_sales')).otherwise(F.lit(0.0)).cast('double')
                       )

    #Расчет percent_rank относительно рейтинга товара
    window_spec = Window.orderBy(F.col("item_rate"))

    df = df.withColumn(
        "item_rate_percent",
        F.percent_rank().over(window_spec).cast('double')
    )

    # Имя исходного файла для партиционирования при dynamic overwrite
    df = df.withColumn(
        "source_file",
        F.element_at(F.split(F.input_file_name(), "/"), -1)
    )

    return df


def main():
    args = parse_args()
    spark = build_spark_session(APP_NAME)
    try:
        df_source = load_data(spark, INPUT_PATH)

        df_res = transform_data(df_source)
        (
            df_res.write
            .mode("overwrite")
            .partitionBy("source_file")
            .parquet(args.output_path)
        )

        df_res.write.mode("overwrite").parquet(OUTPUT_PATH)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()





