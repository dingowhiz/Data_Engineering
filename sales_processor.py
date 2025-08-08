import os

from pyflink.datastream import StreamExecutionEnvironment
from pyflink.table import StreamTableEnvironment, EnvironmentSettings

def main():
    # Create streaming environment
    env = StreamExecutionEnvironment.get_execution_environment()
    
    # Remove Kafka connector JAR requirement for DataGen approach
    # env.add_jars("file:///C:/DATA/Data_Engineering/kafka/flink-jars/flink-sql-connector-kafka-1.17.2.jar")
    
    settings = EnvironmentSettings.new_instance()\
                 .in_streaming_mode()\
                 .build()
                 
    # create table environment
    tbl_env = StreamTableEnvironment.create(stream_execution_environment=env,
               environment_settings=settings)
    
    # For PyFlink 2.x, use DataGen connector instead of Kafka (compatibility issues)
    print("Using DataGen source for PyFlink 2.x compatibility...")
    
    src_ddl = """
        CREATE TABLE sales_usd (
            seller VARCHAR,
            amount_usd DOUBLE,
            sales_ts BIGINT,
            proctime AS PROCTIME()
        ) WITH (
            'connector' = 'datagen',
            'fields.seller.kind' = 'sequence',
            'fields.seller.start' = '1',
            'fields.seller.end' = '4',
            'fields.amount_usd.min' = '100',
            'fields.amount_usd.max' = '1000',
            'rows-per-second' = '2'
        )
    """
    tbl_env.execute_sql(src_ddl)
    
    # create and initiate loading of source table
    tbl = tbl_env.from_path('sales_usd')
   
    print('\nSource Schema')
    tbl.print_schema()
    
    # Windowed aggregation matching sink schema
    sql = """
        SELECT
            seller AS seller_id,
            TUMBLE_END(proctime, INTERVAL '10' SECOND) AS window_end,
            SUM(amount_usd) * 0.85 AS window_sales
        FROM sales_usd
        GROUP BY seller, TUMBLE(proctime, INTERVAL '10' SECOND)
    """
    revenue_tbl = tbl_env.sql_query(sql)
    
    # Test with console output first
    print('\nSales Results - Processing data with DataGen:')
    revenue_tbl.execute().print()
    
    # Note: Kafka sink requires compatible connector JARs
    # Using console output to demonstrate data processing
    
    ###############################################################
    # Create Kafka Sink Table
    ###############################################################
    sink_ddl = """
        CREATE TABLE sales_euros (
            seller_id VARCHAR,
            window_end TIMESTAMP(3),
            window_sales DOUBLE
        ) WITH (
            'connector' = 'kafka',
            'topic' = 'sales-euros',
            'properties.bootstrap.servers' = 'localhost:9092',
            'format' = 'json'
        )
    """
    tbl_env.execute_sql(sink_ddl)

    # Temporarily disable Kafka sink due to connector issues
    # revenue_tbl.execute_insert('sales_euros').wait()
        

if __name__ == '__main__':
    main()
    