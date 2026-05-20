from dquest_pkg.config.configuration import CONF
from dquest_pkg.processor.dq_rule_config import DQRules

def populate_rule_table(catalog_name, rule_list_table, rule_assignment_table):
    """
    Populates final DQ Rule table from source rule tables.
    Reads from manually maintained rule_list_table and rule_assignment_table.
    """
    dq_db = CONF.dq_schema
    dq_rule_table = CONF.dq_rule_table

    # Instantiate DQRules object
    dq_rules = DQRules()

    # Build fully qualified table paths
    rule_list_fqdn = f"{catalog_name}.{dq_db}.{rule_list_table}"
    rule_assign_fqdn = f"{catalog_name}.{dq_db}.{rule_assignment_table}"
    dq_rule_fqdn = f"{catalog_name}.{dq_db}.{dq_rule_table}"

    # Populate DQ Rule Table
    dq_rules.load_final_dq_table(rule_list_fqdn, rule_assign_fqdn, dq_rule_fqdn)


# Example entry point (uncomment if running standalone)
# if __name__ == "__main__":
#     populate_rule_table(CONF.dq_catalog, "rule_list_src", "rule_assign_src")
