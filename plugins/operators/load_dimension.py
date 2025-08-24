from airflow.hooks.postgres_hook import PostgresHook
from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults


class LoadDimensionOperator(BaseOperator):
    """
    Custom Airflow Operator to:
    - Drop and recreate a dimension table in Redshift.
    - Load it with data using a provided SQL `INSERT` statement.

    This operator is typically used in a data warehouse pipeline to manage
    dimension tables by fully replacing them with fresh data each run.
    """

    ui_color = '#80BD9E'

    sql_stmt_delete_load = """
        DROP TABLE IF EXISTS dim_{destination_table};
        CREATE TABLE dim_{destination_table} AS 
        {insert_sql_stmt};
    """

    sql_stmt_append_only = """
        INSERT INTO dim_{destination_table}
        {insert_sql_stmt};
    """

    @apply_defaults
    def __init__(self,
                 redshift_conn_id="redshift",  # Airflow connection ID for Redshift
                 destination_table="",  # Name of the dimension table (without "dim_" prefix)
                 insert_sql_stmt="",  # SQL SELECT statement used to load data into the table
                 append_only=False,  # Flag to determine if existing data should be deleted before adding new data
                 *args, **kwargs):

        # Call the parent constructor and store input parameters
        super(LoadDimensionOperator, self).__init__(*args, **kwargs)
        self.redshift_conn_id = redshift_conn_id
        self.destination_table = destination_table
        self.insert_sql_stmt = insert_sql_stmt
        self.append_only = append_only

    def execute(self, context):
        """
        Main execution logic for the operator:
        - Connect to Redshift
        - Drop the existing dimension table (if any)
        - Recreate the table using the user-defined SQL
        """

        # Create a PostgresHook for interacting with Redshift
        redshift = PostgresHook(postgres_conn_id=self.redshift_conn_id)

        # Log the operation and format the SQL query
        self.log.info(
            "Clearing data from destination table and loading table again...")

        if self.append_only:
            formatted_sql = LoadDimensionOperator.sql_stmt_append_only.format(
                destination_table=self.destination_table,
                insert_sql_stmt=self.insert_sql_stmt
            )
        else:
            formatted_sql = LoadDimensionOperator.sql_stmt_delete_load.format(
                destination_table=self.destination_table,
                insert_sql_stmt=self.insert_sql_stmt
            )

        # Execute the SQL on the Redshift cluster
        redshift.run(formatted_sql)
