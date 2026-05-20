from dquest_pkg.config.configuration import CONF
from dquest_pkg.table_definitions.table_ddls import DQ_DDLs

def create_metadata_tables(catalog_name):
    # Initialize table parameters
    dq_db = CONF.dq_schema

    # Create DQuest related input or ouput tables if not exists
    ddl_obj = DQ_DDLs(catalog_name, dq_db)
    ddl_obj.execute_ddls()

# if __name__ == "__main__":
#     create_metadata_tables(CONF.dq_catalog)