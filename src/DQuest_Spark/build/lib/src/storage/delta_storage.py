from config.configuration import CONF
import logging

class DeltaStorage:
    def __init__(self):
        self.spark = CONF.spark

    def write_to_delta(self, tables_df, table_name):
        """
        Write the processed data to the Delta table.

        Args:
            tables_df (DataFrame): DataFrame containing the processed data.
            table_name (str): The name of the Delta table to which data will be written.
        """
        try:
            print(f"Writing data to the {table_name} table.")
            tables_df.write.mode("append").saveAsTable(f'{table_name}')
            print(f"Data successfully written to {table_name}.")
        except Exception as e:
            print(f"Error writing data to {table_name}: {e}")
            raise

    