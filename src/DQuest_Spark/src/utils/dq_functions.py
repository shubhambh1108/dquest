from dquest_pkg.config.configuration import CONF
import re

def get_stack_clause_and_logic(col_dict):
    
    stack_cols = list(col_dict.keys())
    stack_pairs = ",\n            ".join([f"'{col}', cast({col} as STRING)" for col in stack_cols])
    # Count of columns to validate
    num_cols = len(stack_cols)

    # Generate the final STACK clause
    stack_clause = f"STACK(\n            {num_cols}, \n            {stack_pairs}\n        )"

    # print(stack_clause)

    sql_logic = list(set(col_dict.values()))
    # print("sql_logic", sql_logic)
    
    return stack_clause, sql_logic

def replace_logical_table(sql: str, target_table: str, replacement_table: str) -> str:
    """
    Replaces fully qualified table names ending with `target_table` (e.g., orders or schema.orders)
    used in FROM clauses with the `replacement_table`, respecting subqueries and CTEs.

    Args:
        sql (str): The original SQL query string.
        target_table (str): The base table name to replace (e.g., "orders").
        replacement_table (str): Fully qualified replacement (e.g., "dquest.schema_name.orders_temp").

    Returns:
        str: The updated SQL string.
    """
    # Matches FROM [optional_catalog.]?[optional_schema.]?orders [alias]
    # Handles cases like:
    # FROM orders o
    # FROM schema.orders o
    # FROM catalog.schema.orders AS o
    pattern = rf'\bFROM\s+((?:[a-zA-Z_][a-zA-Z0-9_]*\.){{0,2}}){re.escape(target_table)}\b(\s+[a-zA-Z_][a-zA-Z0-9_]*)?'

    def replacer(match):
        alias = match.group(2) if match.group(2) else ''
        return f"FROM {replacement_table}{alias}"

    return re.sub(pattern, replacer, sql, flags=re.IGNORECASE)

def dq_pk_check(src_catalog, src_schema, object_name,src_object,table_rule_lst, col_dict):
    # print("In dq_pk check")

    prep_cte = ""
    full_table_name = src_catalog + '_' + src_schema + '_' + object_name
    global_v_name = full_table_name+'_'+'PRIMARY_KEY'

    query_list = []
    pk_union_list = []
    query = ""

    for column_name in col_dict.keys():

        # if len(column_name.split(",")) > 1:
        #     err_desc = f"'Primary key columns {' and '.join(column_name.split(','))} are not unique'"
        #     cast_col = [f"cast({col} as STRING)" for col in column_name.split(",")]
        #     concat_col_val = "CONCAT(" + ', \'_\', '.join(cast_col) + ')'
        #     group_by_cols = ", ".join(column_name.split(",") + ["__key"])
        # else:
        #     err_desc = f"'Primary key column {column_name} is not unique'"
        #     cast_col = f"cast({column_name} as STRING)"
        #     concat_col_val = cast_col
        #     group_by_cols = f"{column_name}, __key"

        if len(column_name.split(",")) > 1:
            err_desc = f"'Primary key columns {' and '.join(column_name.split(','))} are not unique'"
            cast_col = [f"cast({col} as STRING)" for col in column_name.split(",")]
            concat_col_val = "CONCAT(" + ', \'_\', '.join(cast_col) + ')'
            group_by_cols = ", ".join(column_name.split(","))  # Removed __key
        else:
            err_desc = f"'Primary key column {column_name} is not unique'"
            cast_col = f"cast({column_name} as STRING)"
            concat_col_val = cast_col
            group_by_cols = f"{column_name}"

        # query = f"""
        #     SELECT 
        #         {concat_col_val} AS value,
        #         __key,
        #         '{src_catalog}' AS catalog_name,
        #         '{src_schema}' AS schema_name,
        #         '{object_name}' AS table_name,
        #         '{column_name}' AS column_name,
        #         'PRIMARY_KEY' AS error_code,
        #         {err_desc} AS error_desc
        #     FROM {src_object}
        #     GROUP BY {group_by_cols}
        #     HAVING COUNT(1) > 1
        # """
        query = f"""
            SELECT 
                CAST({concat_col_val} AS STRING) AS value,
                __key,
                '{src_catalog}' AS catalog_name,
                '{src_schema}' AS schema_name,
                '{object_name}' AS table_name,
                '{column_name}' AS column_name,
                'PRIMARY_KEY' AS error_code,
                {err_desc} AS error_desc
            FROM (
                    SELECT 
                    *,
                    COUNT(*) OVER (PARTITION BY {group_by_cols}) AS dup_count
                    FROM {src_object}
                 ) src
            WHERE dup_count > 1
        """
        pk_union_list.append(query)

    if pk_union_list:
        query_tmp = '\n UNION ALL \n'.join(pk_union_list)

        query =f"{global_v_name} AS ( {query_tmp} ) " 

    # print("query==> ", query)
    query_list.append(query)

    if len(query_list) > 0:
        table_rule_lst.append(global_v_name)
        # print(f"Global temp view CREATED - {global_v_name}")
        prep_cte = ', \n'.join(query_list)
    return prep_cte
    # print("=========================================================================================================================================")

def dq_null_check(src_catalog, src_schema,object_name,src_object,table_rule_lst, col_dict):
    # print("In dq_null check")        
    full_table_name = src_catalog + '_' + src_schema + '_' + object_name
    global_v_name = full_table_name+'_'+'NULL_CHECK'
    prep = ""

    query_list = []

    # Function to get stack clause and logic
    stack_clause, sql_logic = get_stack_clause_and_logic(col_dict)

    query = f"""
        UNPIVOTED_DATA_NULL_CHECK AS (
            SELECT 
            __key,
            '{src_catalog}' AS catalog_name,
            '{src_schema}' AS schema_name,
            '{object_name}' AS table_name,
            C AS column_name,
            CAST(V AS STRING) AS value
            FROM {src_object}
            LATERAL VIEW {stack_clause} 
            AS C, V
        ),
        {global_v_name} AS (
            SELECT
            __key,
            value,
            catalog_name,
            schema_name,
            table_name,
            column_name,
            'NULL_CHECK' AS error_code,
            CONCAT(column_name, ' is null') AS error_desc
        FROM
            UNPIVOTED_DATA_NULL_CHECK
        WHERE
            value IS NULL
        )
        
    """

    # print("query==> ", query)
    query_list.append(query)

    if len(query_list) > 0:
        table_rule_lst.append(global_v_name)
        # print(f"Global temp view CREATED - {global_v_name}")
        prep_cte = ', \n'.join(query_list)
    return prep_cte

    # print("=========================================================================================================================================")

def dq_date_check(src_catalog, src_schema,object_name,src_object,table_rule_lst, col_dict):
    # print("In dq_date check")
    full_table_name = src_catalog + '_' + src_schema + '_' + object_name
    global_v_name = full_table_name+'_'+'DATE'
    prep_cte = ""

    query_list = []

    # Function to get stack clause and logic
    stack_clause, rule_logic = get_stack_clause_and_logic(col_dict)

    # prepare where logic
    logic_list = []
    for col, logic in col_dict.items():
        if logic:
            logic_list.append(f" (column_name = '{col}' and value NOT RLIKE '{logic}') ")

    # print("logic_list==> ", logic_list)

    filter_logic = ' OR '.join(logic_list)

    # print("filter_logic==> ", filter_logic)

    if filter_logic:

        query = f"""
            UNPIVOTED_DATA_DATE AS (
                SELECT 
                __key,
                '{src_catalog}' AS catalog_name,
                '{src_schema}' AS schema_name,
                '{object_name}' AS table_name,
                C AS column_name,
                CAST(V AS STRING) AS value
                FROM {src_object}
                LATERAL VIEW {stack_clause} 
                AS C, V
            ),
            {global_v_name} AS (
                SELECT
                __key,
                value,
                catalog_name,
                schema_name,
                table_name,
                column_name,
                'DATE' AS error_code,
                CONCAT(column_name, ' is invalid date format') AS error_desc
            FROM
                UNPIVOTED_DATA_DATE
            WHERE 
                {filter_logic}
            )      
        """

        # print("query==> ", query)
        query_list.append(query)
    
    if len(query_list) > 0:
        table_rule_lst.append(global_v_name)
        # print(f"Global temp view CREATED - {global_v_name}")
        prep_cte = ', \n'.join(query_list)
    return prep_cte
    
    # print("=========================================================================================================================================")

def dq_numeric_check(src_catalog, src_schema,object_name,src_object,table_rule_lst, col_dict):
    # print("In dq_numeric check")
    full_table_name = src_catalog + '_' + src_schema + '_' + object_name
    global_v_name = full_table_name+'_'+'NUMERIC_CHECK'
    prep_cte = ""

    query_list = []

    # Function to get stack clause and logic
    stack_clause, sql_logic = get_stack_clause_and_logic(col_dict)

    query = f"""
        UNPIVOTED_DATA_NUMERIC_CHECK AS (
            SELECT 
            __key,
            '{src_catalog}' AS catalog_name,
            '{src_schema}' AS schema_name,
            '{object_name}' AS table_name,
            C AS column_name,
            CAST(V AS STRING) AS value
            FROM {src_object}
            LATERAL VIEW {stack_clause} 
            AS C, V
        ),
        {global_v_name} AS (
            SELECT
            __key,
            value,
            catalog_name,
            schema_name,
            table_name,
            column_name,
            'NUMERIC_CHECK' AS error_code,
            CONCAT(column_name, ' is not numeric') AS error_desc
        FROM
            UNPIVOTED_DATA_NUMERIC_CHECK
        WHERE
            nvl(try_cast(value as DOUBLE),-999911112222.012345678) = -999911112222.012345678
        )      
    """

    # print("query==> ", query)
    query_list.append(query)
    
    if len(query_list) > 0:
        table_rule_lst.append(global_v_name)
        # print(f"Global temp view CREATED - {global_v_name}")
        prep_cte = ', \n'.join(query_list)
    return prep_cte
    
    # print("=========================================================================================================================================")

def dq_range_check(src_catalog, src_schema,object_name,src_object,table_rule_lst, col_dict):
    # print("In dq_range check")
    prep_cte = ''
    full_table_name = src_catalog + '_' + src_schema + '_' + object_name
    global_v_name = full_table_name+'_'+'RANGE_CHECK'

    query_list = []

    range_union_list = []    
    for col, logic in col_dict.items(): 
        if logic:              
            query = f"""
                    select 
                    __key,
                    CAST({col} AS STRING) AS value,
                    '{src_catalog}' AS catalog_name,
                    '{src_schema}' AS schema_name,
                    '{object_name}' AS table_name,
                    '{col}' as column_name,
                    'RANGE_CHECK' as error_code,
                    '{col} is not in defined range' as error_desc  
                    from {src_object}
                    where NOT( {logic} )  
            """
            # print("individual query==> ", query)

            range_union_list.append(query)

    if range_union_list:
        query_tmp = '\n UNION ALL \n'.join(range_union_list)

        query =f"{global_v_name} AS ( {query_tmp} ) "
    
        query_list.append(query)
    
    if len(query_list) > 0:
        table_rule_lst.append(global_v_name)
        # print(f"Global temp view CREATED - {global_v_name}")
        prep_cte = ', \n'.join(query_list)
    
    return prep_cte

    # print("=========================================================================================================================================")

def dq_integer_check(src_catalog, src_schema,object_name,src_object,table_rule_lst, col_dict):
    # print("In dq_integer check")
    
    prep_cte = ''
    full_table_name = src_catalog + '_' + src_schema + '_' + object_name
    global_v_name = full_table_name+'_'+'INTEGER_CHECK'

    query_list = []

    # Function to get stack clause and logic
    stack_clause, sql_logic = get_stack_clause_and_logic(col_dict)

    query = f"""
        UNPIVOTED_DATA_INTEGER_CHECK AS (
            SELECT 
            __key,
            '{src_catalog}' AS catalog_name,
            '{src_schema}' AS schema_name,
            '{object_name}' AS table_name,
            C AS column_name,
            CAST(V AS STRING) AS value
            FROM {src_object}
            LATERAL VIEW {stack_clause} 
            AS C, V
        ),
        {global_v_name} AS (
            SELECT
            __key,
            value,
            catalog_name,
            schema_name,
            table_name,
            column_name,
            'INTEGER_CHECK' AS error_code,
            CONCAT(column_name, ' is not integer') AS error_desc
        FROM
            UNPIVOTED_DATA_INTEGER_CHECK
        WHERE
            nvl((try_cast(value as BIGINT) -  try_cast(value as double)),1) != 0
        )      
    """

    # print("query==> ", query)
    query_list.append(query)
    
    if len(query_list) > 0:
        table_rule_lst.append(global_v_name)
        # print(f"Global temp view CREATED - {global_v_name}")
        prep_cte = ', \n'.join(query_list)
    return prep_cte

    # print("=========================================================================================================================================")

# Need to check
def dq_ri_check(src_catalog, src_schema,object_name,src_object,column_name,rule_logic,table_rule_lst, dq_db):
    # print("In dq_ri check")
    # print(object_name,src_object,column_name,rule_logic)
    full_table_name = src_catalog + '_' + src_schema + '_' + object_name
    # global_v_name = full_table_name
    
    if '.' in column_name:
        # print('has .')
        upd_column_name = column_name.split('.')[1]
        # print(f"updated column name is {column_name}")
    else:
        upd_column_name = column_name
    
    table_rule_lst.append(object_name+'_'+upd_column_name+'_'+'RI')

    # print(f"CREATE OR REPLACE GLOBAL TEMP VIEW {object_name}_{upd_column_name}_RI as select * from (select *,'RI' as error_code,'{column_name} RI mismatch' \
    # as error_desc  from {dq_db}.{src_object} src where not exists (select 1 from {column_name} ref where {rule_logic}))"  )
    
    spark.sql(f"""CREATE OR REPLACE GLOBAL TEMP VIEW {object_name}_{upd_column_name}_RI as 
              select * from 
              (
                  select __key, CAST({column_name} AS STRING) AS value,'{object_name}' as table_name,'{column_name}' as column_name,'RI' as error_code,'{column_name} RI mismatch' as error_desc  
                  from {src_object} src 
                  where not exists (
                      select 1 from {column_name} ref where {rule_logic}
                      )
                    )"""  )

def dq_lov_check(src_catalog, src_schema,object_name,src_object,table_rule_lst, col_dict):
    # print("In dq_lov check")
    full_table_name = src_catalog + '_' + src_schema + '_' + object_name
    global_v_name = full_table_name+'_'+'LOV_CHECK'
    prep_cte = ''

    query_list = []

    # Function to get stack clause and logic
    stack_clause, sql_logic = get_stack_clause_and_logic(col_dict)

    # prepare where logic
    logic_list = []
    for col, logic in col_dict.items():
        if logic:
            lov = logic.split("|")
            lov_in_list = "'" + "','".join(lov) + "'"
            logic_list.append(f" (column_name = '{col}' and value NOT IN ({lov_in_list})) ")

    # print("logic_list==> ", logic_list)

    filter_logic = ' OR '.join(logic_list)

    # print("filter_logic==> ", filter_logic) 

    if filter_logic:
        query = f"""
            UNPIVOTED_DATA_LOV_CHECK AS (
                SELECT 
                __key,
                '{src_catalog}' AS catalog_name,
                '{src_schema}' AS schema_name,
                '{object_name}' AS table_name,
                C AS column_name,
                CAST(V AS STRING) AS value
                FROM {src_object}
                LATERAL VIEW {stack_clause} 
                AS C, V
            ),
            {global_v_name} AS (
                SELECT
                __key,
                value,
                catalog_name,
                schema_name,
                table_name,
                column_name,
                'LOV_CHECK' AS error_code,
                CONCAT(column_name, ' list of value mismatch') AS error_desc
            FROM
                UNPIVOTED_DATA_LOV_CHECK
            WHERE
                {filter_logic}
            )      
        """

        # print("query==> ", query)
        query_list.append(query)
    
    if len(query_list) > 0:
        table_rule_lst.append(global_v_name)
        # print(f"Global temp view CREATED - {global_v_name}")
        prep_cte = ', \n'.join(query_list)
    return prep_cte

    # print("=========================================================================================================================================")

def dq_err_lov_check(src_catalog, src_schema,object_name,src_object,table_rule_lst, col_dict):
    # print("In dq_err_lov check")

    full_table_name = src_catalog + '_' + src_schema + '_' + object_name
    global_v_name = full_table_name+'_'+'ERROR_LOV_CHECK'
    prep_cte = ''

    query_list = []

    # Function to get stack clause and logic
    stack_clause, sql_logic = get_stack_clause_and_logic(col_dict)

    # prepare where logic
    logic_list = []
    for col, logic in col_dict.items():
        if logic:
            lov = logic.split(",")
            lov_in_list = "'" + "','".join(lov) + "'"
            logic_list.append(f" (column_name = '{col}' and value IN ({lov_in_list})) ")

    # print("logic_list==> ", logic_list)

    filter_logic = ' OR '.join(logic_list)

    # print("filter_logic==> ", filter_logic) 

    if filter_logic:

        query = f"""
            UNPIVOTED_DATA_ERROR_LOV_CHECK AS (
                SELECT 
                __key,
                '{src_catalog}' AS catalog_name,
                '{src_schema}' AS schema_name,
                '{object_name}' AS table_name,
                C AS column_name,
                CAST(V AS STRING) AS value
                FROM {src_object}
                LATERAL VIEW {stack_clause} 
                AS C, V
            ),
            {global_v_name} AS (
                SELECT
                __key,
                value,
                catalog_name,
                schema_name,
                table_name,
                column_name,
                'ERROR_LOV_CHECK' AS error_code,
                CONCAT(column_name, ' error list of values mismatch') AS error_desc
            FROM
                UNPIVOTED_DATA_ERROR_LOV_CHECK
            WHERE
                {filter_logic}
            )      
        """

        # print("query==> ", query)
        query_list.append(query)
    
    if len(query_list) > 0:
        table_rule_lst.append(global_v_name)
        # print(f"Global temp view CREATED - {global_v_name}")
        prep_cte = ', \n'.join(query_list)
    return prep_cte
    
    # print("=========================================================================================================================================")

def dq_invalid_char_check(src_catalog, src_schema,object_name,src_object,table_rule_lst, col_dict):
    # print("In dq_invalid_char_check check")
    # Check if there is a column with invalid characters such as spaces, special characters etc. This can be applied to columns codes.
    prep_cte = ''
    full_table_name = src_catalog + '_' + src_schema + '_' + object_name
    global_v_name = full_table_name+'_'+'INVALID_CHARACTER'

    query_list = []

    # Function to get stack clause and logic
    stack_clause, sql_logic = get_stack_clause_and_logic(col_dict)

    query = f"""
        UNPIVOTED_DATA_INVALID_CHARACTER AS (
            SELECT 
            __key,
            '{src_catalog}' AS catalog_name,
            '{src_schema}' AS schema_name,
            '{object_name}' AS table_name,
            C AS column_name,
            CAST(V AS STRING) AS value
            FROM {src_object}
            LATERAL VIEW {stack_clause} 
            AS C, V
        ),
        {global_v_name} AS (
            SELECT
            __key,
            value,
            catalog_name,
            schema_name,
            table_name,
            column_name,
            'INVALID_CHARACTER' AS error_code,
            CONCAT(column_name, ' contains Invalid Characters') AS error_desc
        FROM
            UNPIVOTED_DATA_INVALID_CHARACTER
        WHERE
            value not rlike '^[a-zA-Z0-9]*$'
        )      
    """

    # print("query==> ", query)
    query_list.append(query)
    
    if len(query_list) > 0:
        table_rule_lst.append(global_v_name)
        # print(f"Global temp view CREATED - {global_v_name}")
        prep_cte = ', \n'.join(query_list)
    return prep_cte
    
    # print("=========================================================================================================================================")

def dq_length_check(src_catalog, src_schema,object_name,src_object,table_rule_lst, col_dict):
    # print("In length check")

    prep_cte = ''
    full_table_name = src_catalog + '_' + src_schema + '_' + object_name
    global_v_name = full_table_name+'_'+'LENGTH'

    query_list = []

    # Function to get stack clause and logic
    stack_clause, rule_logic = get_stack_clause_and_logic(col_dict)

    # prepare where logic
    logic_list = []
    for col, logic in col_dict.items():
        if logic:
            min_val = int((logic.partition(':')[0]).strip())
            max_val = int((logic.partition(':')[2]).strip())

            logic_list.append(f" (column_name = '{col}' and length(value) NOT BETWEEN {min_val} AND {max_val}) ")

    # print("logic_list==> ", logic_list)

    filter_logic = ' OR '.join(logic_list)

    # print("filter_logic==> ", filter_logic) 

    if filter_logic:

        query = f"""
            UNPIVOTED_DATA_LENGTH AS (
                SELECT 
                __key,
                '{src_catalog}' AS catalog_name,
                '{src_schema}' AS schema_name,
                '{object_name}' AS table_name,
                C AS column_name,
                CAST(V AS STRING) AS value
                FROM {src_object}
                LATERAL VIEW {stack_clause} 
                AS C, V
            ),
            {global_v_name} AS (
                SELECT
                __key,
                value,
                catalog_name,
                schema_name,
                table_name,
                column_name,
                'LENGTH' AS error_code,
                CONCAT(column_name, ' LENGTH ERROR') AS error_desc
            FROM
                UNPIVOTED_DATA_LENGTH
            WHERE
                 {filter_logic}
            )      
        """

        # print("query==> ", query)
        query_list.append(query)
    
    if len(query_list) > 0:
        table_rule_lst.append(global_v_name)
        # print(f"Global temp view CREATED - {global_v_name}")
        prep_cte = ', \n'.join(query_list)
    return prep_cte

    # print("=========================================================================================================================================")

import re

def dq_custom_check(src_catalog, src_schema, object_name, src_object, table_rule_lst, col_dict):
    prep_cte = ''
    full_table_name = src_catalog + '_' + src_schema + '_' + object_name
    global_v_name = full_table_name + '_' + 'CUSTOM'

    query_list = []

    for column_name, rule_logic in col_dict.items():
        if rule_logic:
            # replace table references in rule logic
            modified_query = replace_logical_table(sql=rule_logic, target_table=object_name, replacement_table=src_object)

            # --- extract WHERE clause ---
            where_condition = ""
            m = re.search(r"\bwhere\b(.*)", modified_query, flags=re.IGNORECASE | re.DOTALL)
            if m:
                where_condition = m.group(1).strip()
                # trim outer parentheses if present
                if where_condition.startswith("(") and where_condition.endswith(")"):
                    where_condition = where_condition[1:-1].strip()
                # remove single & double quotes
                where_condition = where_condition.replace("'", "").replace('"', "")

            query = f"""
                SELECT src.__key,
                       CAST(src.{column_name} AS STRING) AS value,
                       '{src_catalog}' AS catalog_name,
                       '{src_schema}' AS schema_name,
                       '{object_name}' AS table_name,
                       '{column_name}' AS column_name,
                       'CUSTOM' AS error_code,
                       'Custom error: {where_condition}' AS error_desc
                FROM ({modified_query}) src
            """
            query_list.append(query)

    if len(query_list) > 0:
        table_rule_lst.append(global_v_name)
        prep_cte = f"{global_v_name} AS \n (\n " + ' UNION ALL '.join(query_list) + " \n) "

    return prep_cte

    # print("=========================================================================================================================================")
    
def dq_date_range_check(src_catalog, src_schema, object_name, src_object, table_rule_lst, col_dict):
       # Define a regex pattern to capture the date in the format 'YYYY-MM-DD'
       pattern = r"'(\d{4}-\d{2}-\d{2})'"

       prep_cte = ''
       full_table_name = src_catalog + '_' + src_schema + '_' + object_name
       global_v_name = full_table_name+'_'+'DATE_RANGE'

       query_list = []

       # Function to get stack clause and logic
       stack_clause, sql_logic = get_stack_clause_and_logic(col_dict)

       # prepare where logic
       logic_list = []
       err_desc_list = []
       for col, logic in col_dict.items():
              if logic:
                     start_date, end_date = logic.split(',')   
                     err_desc_list.append(f" WHEN column_name = '{col}' THEN CONCAT(column_name, ' is not within the date range {start_date} to {end_date}') ")
                     logic_list.append(f" (column_name = '{col}' and value NOT BETWEEN TO_DATE('{start_date}') AND TO_DATE('{end_date}')) ")

    #    print("logic_list==> ", logic_list)

       filter_logic = ' OR '.join(logic_list)
       err_desc_logic = '  '.join(err_desc_list) 

    #    print("filter_logic==> ", filter_logic) 

       # # Sample Rule Logic: "2023-01-01,2023-12-31"
       # start_date, end_date = sql_logic.split(',')

       if filter_logic:

              query = f"""
              UNPIVOTED_DATA_DATE_RANGE AS (
                     SELECT 
                     __key,
                     '{src_catalog}' AS catalog_name,
                     '{src_schema}' AS schema_name,
                     '{object_name}' AS table_name,
                     C AS column_name,
                     CAST(V AS STRING) AS value
                     FROM {src_object}
                     LATERAL VIEW {stack_clause} 
                     AS C, V
              ),
              {global_v_name} AS (
                     SELECT
                     __key,
                     value,
                     catalog_name,
                     schema_name,
                     table_name,
                     column_name,
                     'DATE_RANGE' AS error_code,
                     CASE {err_desc_logic}
                     END AS error_desc
              FROM
                     UNPIVOTED_DATA_DATE_RANGE
              WHERE
                     {filter_logic}
              )      
              """

            #   print("query==> ", query)
              query_list.append(query)
       
       if len(query_list) > 0:
              table_rule_lst.append(global_v_name)
            #   print(f"Global temp view CREATED - {global_v_name}")
              prep_cte = ', \n'.join(query_list)
       return prep_cte
    
def dq_email_check(src_catalog, src_schema, object_name, src_object, table_rule_lst, col_dict):

    full_table_name = src_catalog + '_' + src_schema + '_' + object_name
    global_v_name = full_table_name+'_'+'EMAIL_CHECK'
    prep_cte = ''
    pattern = r'^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\\.[A-Za-z]{2,}$'

    query_list = []

    # Function to get stack clause and logic
    stack_clause, sql_logic = get_stack_clause_and_logic(col_dict)

    query = f"""
        UNPIVOTED_DATA_EMAIL_CHECK AS (
            SELECT 
            __key,
            '{src_catalog}' AS catalog_name,
            '{src_schema}' AS schema_name,
            '{object_name}' AS table_name,
            C AS column_name,
            CAST(V AS STRING) AS value
            FROM {src_object}
            LATERAL VIEW {stack_clause} 
            AS C, V
        ),
        {global_v_name} AS (
            SELECT
            __key,
            value,
            catalog_name,
            schema_name,
            table_name,
            column_name,
            'EMAIL_CHECK' AS error_code,
            CONCAT(column_name, ' is not in a valid email format') AS error_desc
        FROM
            UNPIVOTED_DATA_EMAIL_CHECK
        WHERE
            value not REGEXP '{pattern}'
        )      
    """

    # print("query==> ", query)
    query_list.append(query)
    
    if len(query_list) > 0:
        table_rule_lst.append(global_v_name)
        # print(f"Global temp view CREATED - {global_v_name}")
        prep_cte = ', \n'.join(query_list)
    return prep_cte
    
def dq_phone_check(src_catalog, src_schema, object_name, src_object, table_rule_lst, col_dict):
    # rule logic: lenght of phone number
    full_table_name = src_catalog + '_' + src_schema + '_' + object_name
    global_v_name = full_table_name+'_'+'PHONE_CHECK'
    prep_cte = ''
    pattern = r'^\\+?\\d{1,3}[-\\s]?\\d{10}$'

    query_list = []

    # Function to get stack clause and logic
    stack_clause, sql_logic = get_stack_clause_and_logic(col_dict)

    query = f"""
        UNPIVOTED_DATA_PHONE_CHECK AS (
            SELECT 
            __key,
            '{src_catalog}' AS catalog_name,
            '{src_schema}' AS schema_name,
            '{object_name}' AS table_name,
            C AS column_name,
            CAST(V AS STRING) AS value
            FROM {src_object}
            LATERAL VIEW {stack_clause} 
            AS C, V
        ),
        {global_v_name} AS (
            SELECT
            __key,
            value,
            catalog_name,
            schema_name,
            table_name,
            column_name,
            'PHONE_CHECK' AS error_code,
            CONCAT(column_name, ' is not a valid phone number') AS error_desc
        FROM
            UNPIVOTED_DATA_PHONE_CHECK
        WHERE
            value not RLIKE '{pattern}'
        )      
    """

    # print("query==> ", query)
    query_list.append(query)
    
    if len(query_list) > 0:
        table_rule_lst.append(global_v_name)
        # print(f"Global temp view CREATED - {global_v_name}")
        prep_cte = ', \n'.join(query_list)
    return prep_cte

def dq_special_char_check(src_catalog, src_schema, object_name, src_object, table_rule_lst, col_dict):
    full_table_name = src_catalog + '_' + src_schema + '_' + object_name
    global_v_name = full_table_name+'_'+'SPECIAL_CHARACTER_CHECK'
    prep_cte = ''
    query_list = []

    # Function to get stack clause and logic
    stack_clause, sql_logic = get_stack_clause_and_logic(col_dict)

    query = f"""
        UNPIVOTED_DATA_SPECIAL_CHARACTER_CHECK AS (
            SELECT 
            __key,
            '{src_catalog}' AS catalog_name,
            '{src_schema}' AS schema_name,
            '{object_name}' AS table_name,
            C AS column_name,
            CAST(V AS STRING) AS value
            FROM {src_object}
            LATERAL VIEW {stack_clause} 
            AS C, V
        ),
        {global_v_name} AS (
            SELECT
            __key,
            value,
            catalog_name,
            schema_name,
            table_name,
            column_name,
            'SPECIAL_CHARACTER_CHECK' AS error_code,
            CONCAT(column_name, ' contains special characters') AS error_desc
        FROM
            UNPIVOTED_DATA_SPECIAL_CHARACTER_CHECK
        WHERE
            value rlike '[^A-Za-z0-9]'
        )
        
    """

    # print("query==> ", query)
    query_list.append(query)
    
    if len(query_list) > 0:
        table_rule_lst.append(global_v_name)
        # print(f"Global temp view CREATED - {global_v_name}")
        prep_cte = ', \n'.join(query_list)
    return prep_cte

def dq_percentage_check(src_catalog, src_schema, object_name, src_object, table_rule_lst, col_dict):

    prep_cte = ""
    full_table_name = src_catalog + '_' + src_schema + '_' + object_name
    global_v_name = full_table_name+'_'+'PERCENTAGE_CHECK'
    pattern = r'^\\d+(\\.\\d+)?%$'

    query_list = []

    # Function to get stack clause and logic
    stack_clause, sql_logic = get_stack_clause_and_logic(col_dict)

    query = f"""
        UNPIVOTED_DATA_PERCENTAGE_CHECK AS (
            SELECT 
            __key,
            '{src_catalog}' AS catalog_name,
            '{src_schema}' AS schema_name,
            '{object_name}' AS table_name,
            C AS column_name,
            CAST(V AS STRING) AS value
            FROM {src_object}
            LATERAL VIEW {stack_clause} 
            AS C, V
        ),
        {global_v_name} AS (
            SELECT
            __key,
            value,
            catalog_name,
            schema_name,
            table_name,
            column_name,
            'PERCENTAGE_CHECK' AS error_code,
            CONCAT(column_name, ' is not a valid percentage') AS error_desc
        FROM
            UNPIVOTED_DATA_PERCENTAGE_CHECK
        WHERE
            value not RLIKE '{pattern}'
        )      
    """

    # print("query==> ", query)
    query_list.append(query)
    
    if len(query_list) > 0:
        table_rule_lst.append(global_v_name)
        # print(f"Global temp view CREATED - {global_v_name}")
        prep_cte = ', \n'.join(query_list)
    return prep_cte

def dq_value_count_check(src_catalog, src_schema, object_name, src_object, value_column, count_column, table_rule_lst, dq_db):
    table_rule_lst.append(object_name + '_' + value_column + '_' + 'VALUE_COUNT')
    
    query = f"""
    CREATE OR REPLACE GLOBAL TEMP VIEW {object_name}_{value_column}_VALUE_COUNT AS
    SELECT src.__key, CAST({value_column} AS STRING) AS value,'{object_name}' as table_name, '{value_column}' as column_name,'VALUE_COUNT' AS error_code, 
           '{value_column} count does not match {count_column}' AS error_desc
    FROM {dq_db}.{src_object} src
    LEFT JOIN (
        SELECT {value_column}, COUNT(*) AS actual_count
        FROM {dq_db}.{src_object}
        GROUP BY {value_column}
    ) cnt 
        ON src.{value_column} = cnt.{value_column}
    WHERE cnt.actual_count != src.{count_column}
    """
    
    spark.sql(query)

def dq_foreign_key_check(src_catalog, src_schema, object_name, src_object, table_rule_lst, col_dict):

    prep_cte = ''
    full_table_name = src_catalog + '_' + src_schema + '_' + object_name
    global_v_name = full_table_name+'_'+'FK_INTEGRITY'
   
    query_list = []
    pk_union_list = []
    query = ''
    for column_name, rule_logic in col_dict.items():
        # print("d==> ", column_name, rule_logic)
        
        if rule_logic:
            try:
                ref_tbl = rule_logic.split(';')[0]
                ref_col = rule_logic.split(';')[1]
                
                query = f"""                    
                    SELECT src.__key, CAST(src.{column_name} AS STRING) AS value, 
                    '{src_catalog}' AS catalog_name,
                    '{src_schema}' AS schema_name,
                    '{object_name}' AS table_name,
                    '{column_name}' AS column_name,
                    'FK_INTEGRITY' AS error_code,
                    '{column_name} is NOT present in reference table {ref_tbl}' AS error_desc
                    FROM {src_object} src
                    LEFT JOIN {ref_tbl} ref 
                        ON src.{column_name} = ref.{ref_col}
                    WHERE ref.{ref_col} IS NULL                  
                """
            except:
                query = ''
            
            query_list.append(query)
   
    if len(query_list) > 0:
        table_rule_lst.append(global_v_name)
        # print(f"Global temp view CREATED - {global_v_name}")
        prep_cte = f"{global_v_name} AS \n (\n "+ ' UNION ALL '.join(query_list) + " \n) "

    return prep_cte

def dq_pattern_check(src_catalog, src_schema, object_name, src_object, table_rule_lst, col_dict):

    prep_cte = ''
    full_table_name = src_catalog + '_' + src_schema + '_' + object_name
    global_v_name = full_table_name+'_'+'PATTERN_CHECK'
   
    query_list = []

    # Function to get stack clause and logic
    stack_clause, sql_logic = get_stack_clause_and_logic(col_dict)

    # prepare where logic
    logic_list = []
    for col, logic in col_dict.items():
        if logic: 
            logic_list.append(f" (column_name = '{col}' and value NOT RLIKE '{logic}' ) ")

    # print("logic_list==> ", logic_list)

    filter_logic = ' OR '.join(logic_list)

    # print("filter_logic==> ", filter_logic)

    if filter_logic:

        query = f"""
            UNPIVOTED_DATA_PATTERN_CHECK AS (
                SELECT 
                __key,
                '{src_catalog}' AS catalog_name,
                '{src_schema}' AS schema_name,
                '{object_name}' AS table_name,
                C AS column_name,
                CAST(V AS STRING) AS value
                FROM {src_object}
                LATERAL VIEW {stack_clause} 
                AS C, V
            ),
            {global_v_name} AS (
                SELECT
                __key,
                value,
                catalog_name,
                schema_name,
                table_name,
                column_name,
                'PATTERN_CHECK' AS error_code,
                CONCAT(column_name, ' contains values that does not follow the defined pattern') AS error_desc
            FROM
                UNPIVOTED_DATA_PATTERN_CHECK
            WHERE
                {filter_logic}
            )      
        """

        # print("query==> ", query)
        query_list.append(query)
        
        if len(query_list) > 0:
            table_rule_lst.append(global_v_name)
            # print(f"Global temp view CREATED - {global_v_name}")
            prep_cte = ', \n'.join(query_list)
    return prep_cte

def dq_space_check(src_catalog, src_schema, object_name, src_object, table_rule_lst, col_dict):
    # Add the rule information to the table_rule_lst
    prep_cte = ''
    full_table_name = src_catalog + '_' + src_schema + '_' + object_name
    global_v_name = full_table_name+'_'+'UNWANTED_SPACE_CHECK'
    pattern = r'^\s+|\s+$|\s{2,}'

    query_list = []

    # Function to get stack clause and logic
    stack_clause, sql_logic = get_stack_clause_and_logic(col_dict)

    query = f"""
        UNPIVOTED_DATA_UNWANTED_SPACE_CHECK AS (
            SELECT 
            __key,
            '{src_catalog}' AS catalog_name,
            '{src_schema}' AS schema_name,
            '{object_name}' AS table_name,
            C AS column_name,
            CAST(V AS STRING) AS value
            FROM {src_object}
            LATERAL VIEW {stack_clause} 
            AS C, V
        ),
        {global_v_name} AS (
            SELECT
            __key,
            value,
            catalog_name,
            schema_name,
            table_name,
            column_name,
            'UNWANTED_SPACE_CHECK' AS error_code,
            CONCAT(column_name, ' contains unwanted or extra spaces') AS error_desc
        FROM
            UNPIVOTED_DATA_UNWANTED_SPACE_CHECK
        WHERE
            value RLIKE '{pattern}'
        )      
    """

    # print("query==> ", query)
    query_list.append(query)

    if len(query_list) > 0:
        table_rule_lst.append(global_v_name)
        # print(f"Global temp view CREATED - {global_v_name}")
        prep_cte = ', \n'.join(query_list)
    return prep_cte
