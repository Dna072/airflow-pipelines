from airflow.hooks.postgres_hook import PostgresHook
from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults
from airflow.secrets.metastore import MetastoreBackend


class StageToRedshiftOperator(BaseOperator):
    """
    Custom Airflow Operator to:
    - Drop and recreate a Redshift table
    - Copy data from S3 into the table using the Redshift COPY command
    """
    ui_color = '#358140'

    copy_sql = """
           COPY {}
           FROM '{}'
           ACCESS_KEY_ID '{}'
           SECRET_ACCESS_KEY '{}'
           IGNOREHEADER {}
           DELIMITER '{}'
       """

    copy_sql_json = """
           COPY {}
           FROM '{}'
           ACCESS_KEY_ID '{}'
           SECRET_ACCESS_KEY '{}'
           FORMAT AS JSON '{}'
       """

    @apply_defaults
    def __init__(self,
                 redshift_conn_id="redshift",  # Airflow connection ID for Redshift
                 aws_credential_id="aws_credentials",  # Airflow connection ID for AWS credentials
                 table="",  # Destination Redshift table name
                 table_create_sql="",  # SQL to create the destination table
                 s3_bucket="",  # S3 bucket name
                 s3_key="",  # S3 object key or path template
                 delimiter=",",  # CSV delimiter (if applicable)
                 is_json=False,  # Whether the source data is in JSON format
                 json_format="auto",  # JSON format ('auto' or path to JSONPaths file)
                 ignore_headers=1,  # Flag to ignore headers, 1-true, 0-false
                 *args, **kwargs):

        # Initialize parent class with args and kwargs
        super(StageToRedshiftOperator, self).__init__(*args, **kwargs)

        self.redshift_conn_id = redshift_conn_id
        self.aws_credential_id = aws_credential_id
        self.table = table
        self.table_create_sql = table_create_sql
        self.s3_bucket = s3_bucket
        self.s3_key = s3_key
        self.delimiter = delimiter
        self.is_json = is_json
        self.json_format = json_format
        self.ignore_headers = ignore_headers

    def execute(self, context):
        """
        Executes the ETL process:
        - Retrieves AWS credentials from Airflow metastore
        - Connects to Redshift
        - Drops and recreates the target table
        - Constructs and runs a Redshift COPY command to load data from S3
        """

        # Get AWS credentials from Airflow secret backend
        metastore_backend = MetastoreBackend()
        aws_connection = metastore_backend.get_connection(
            self.aws_credential_id)

        # Connect to Redshift using PostgresHook
        redshift = PostgresHook(postgres_conn_id=self.redshift_conn_id)

        # Clear existing data by dropping the target table
        self.log.info("Clearing data at destination Redshift table")
        redshift.run("DROP TABLE IF EXISTS {}".format(self.table))

        # Create the table using provided SQL
        self.log.info("Creating table...")
        redshift.run(self.table_create_sql)

        # Format S3 key using execution context (e.g., to use execution date)
        self.log.info("Copying data from S3 to Redshift")

        # Unpack the context and use in the s3 string, allows for time partitioned s3 uri creation and backfills
        rendered_key = self.s3_key.format(**context)
        s3_path = "s3://{}/{}".format(self.s3_bucket, rendered_key)

        # Build the appropriate COPY command depending on data format
        if self.is_json:
            formatted_sql = StageToRedshiftOperator.copy_sql_json.format(
                self.table,
                s3_path,
                aws_connection.login,
                aws_connection.password,
                self.json_format
            )
        else:
            formatted_sql = StageToRedshiftOperator.copy_sql.format(
                self.table,
                s3_path,
                aws_connection.login,
                aws_connection.password,
                self.ignore_headers,
                self.delimiter
            )

        # Run the COPY command on Redshift
        redshift.run(formatted_sql)
