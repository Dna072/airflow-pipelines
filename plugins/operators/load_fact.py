from airflow.hooks.postgres_hook import PostgresHook
from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults


class LoadFactOperator(BaseOperator):
    """
    Custom Airflow Operator to:
    - Drop an existing fact table in Redshift
    - Recreate it using a user-defined SQL statement
    Typically used to load transformed data into a fact table.
    """
    ui_color = '#F98866'

    sql_stmt = """
        DROP TABLE IF EXISTS fact_{destination_table};
        CREATE TABLE fact_{destination_table} AS
        {insert_sql_stmt};
    """

    @apply_defaults
    def __init__(self,
                 redshift_conn_id="redshift",  # Airflow connection ID for Redshift
                 destination_table="",         # Name of the fact table to be created
                 insert_sql_stmt="",           # SQL statement used to populate the fact table
                 *args, **kwargs):

        # Initialize the base class and store input parameters
        super(LoadFactOperator, self).__init__(*args, **kwargs)
        self.redshift_conn_id = redshift_conn_id
        self.destination_table = destination_table
        self.insert_sql_stmt = insert_sql_stmt

    def execute(self, context):
        """
        Main execution method:
        - Connects to Redshift
        - Constructs and executes SQL to drop and recreate the fact table
        """

        # Establish connection to Redshift
        redshift = PostgresHook(postgres_conn_id=self.redshift_conn_id)

        # Log the operation and prepare the formatted SQL
        self.log.info(
            "Clearing data from destination table and loading table again...")
        formatted_sql = LoadFactOperator.sql_stmt.format(
            destination_table=self.destination_table,
            insert_sql_stmt=self.insert_sql_stmt
        )

        # Execute the SQL on Redshift
        redshift.run(formatted_sql)
