# Importing configuration settings and RuleEngine class  
from dquest_pkg.config.configuration import CONF  
from dquest_pkg.processor.dq_rule_engine import RuleEngine  

class DQuest:  
    """
    DQuest class responsible for triggering the rule engine for a specific object.
    
    Attributes:
        catalog (str): The catalog name.
        dq_db (str): The data quality database name.
        dq_rule_table (str): The table containing data quality rules.
        source_system (str): The source system identifier.
        spark (SparkSession): The Spark session obtained from the configuration.
    """  

    def __init__(self, catalog, dq_db, dq_rule_table, source_system):  
        """
        Initializes the DQuest class with required parameters.
        
        Args:
            catalog (str): The catalog name.
            dq_db (str): The data quality database name.
            dq_rule_table (str): The table containing data quality rules.
            source_system (str): The source system identifier.
        """
        self.catalog = catalog  
        self.dq_db = dq_db  
        self.dq_rule_table = dq_rule_table  
        self.source_system = source_system  
        self.spark = CONF.spark  # Get Spark session from configuration  

    def trigger_rule_engine(self, object_name, src_temp_view, source_system):  
        """
        Triggers the rule engine execution for a given table (object_name).
        
        Args:
            object_name (str): The name of the table for which the rule engine should be executed.
            src_temp_view (str): The name of the source table temp view for which the rule engine should be executed.
            source_system (str): The source system identifier.
        
        Returns:
            status (any): The execution status returned by RuleEngine.
        
        Raises:
            Exception: If execution fails, the error is printed and re-raised.
        """
        try:  
            print(f"Running rule engine for table: {object_name} (Source System: {source_system})")  
            
            # Initialize RuleEngine with necessary parameters
            run_obj = RuleEngine(self.catalog, self.dq_db, self.dq_rule_table, object_name, src_temp_view, source_system)  
            
            # Execute the rule engine and retrieve the execution status
            status = run_obj.execute()  
            return status  
        
        except Exception as e:  
            print(f"Failed to execute rule engine for table {object_name}: {e}")  
            raise  # Re-raise the exception to handle it in the caller  
