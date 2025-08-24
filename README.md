# Data Pipelines with Airflow

## Introduction
A music streaming company, Sparkify, has decided that it is time to introduce more automation and monitoring
to their data warehouse ETL pipelines and come to the conclusion that the best tool to achieve this is Apache
Airflow.

They have decided to bring you into the project and expect you to create high grade data pipelines that are dynamic
and build from reusable tasks, can be monitored, and allow easy backfills. They have also noted that data quality 
plays a big part when analyses are executed on top the data warehouse and want to run tests against their datasets
after the ETL steps have been executed to catch any discrepancies in the datasets.

The source data resides in S3 and needs to be processed in Sparkify's data warehouse in Amazon Redshift.
The source datasets consist of JSON logs that tell about user activity in the application and JSON metadata
about the songs the users listen to.

### Project Datasets
Two datasets stored in S3
- Song data: `s3://udacity-dend/song-data`
- Log data: `s3://udacity-dend/log_data`

To properly read log data `s3://udacity-dend/log_data`, we use the metadata file
- Log metadata: `s3://udacity-dend/log_json_path.json`

#### Song Dataset
This a subset of real data from the [Million Song Dataset](http://millionsongdataset.com/). 
Each file is in JSON format and contains metadata about a song and the artist of that song.
The files are partitioned by the first three letters of each song's track ID, like this:
```
song_data/A/B/C/TRABCEI128F424C983.json
song_data/A/A/B/TRAABJL12903CDCF1A.json
```
A single song file e.g. `TRAABJL12903CDCF1A.json` looks like this:
```json
{ "num_songs": 1, 
  "artist_id": "ARJIE2Y1187B994AB7", 
  "artist_latitude": null, 
  "artist_longitude": null, 
  "artist_location": "", 
  "artist_name": "Line Renaud", 
  "song_id": "SOUPIRU12A6D4FA1E1", 
  "title": "Der Kleine Dompfaff", 
  "duration": 152.92036, 
  "year": 0}
```

#### Log Dataset
The log dataset consists of log files in JSON format generated
by this [event simulator](https://github.com/Interana/eventsim) based
on the songs in the dataset above. These simulate app activity logs from
an imaginary music streaming app based on configuration settings.

The log files in the dataset you'll be working with are partitioned by year and
month. For example:
```
log_data/2018/11/2018-11-12-events.json
log_data/2018/11/2018-11-13-events.json
```
Here's an example of data in the log file:
```json
{
  "artist":null,
  "auth":"Logged In",
  "firstName":"Adler",
  "gender":"M",
  "itemInSession":0,
  "lastName":"Barrera",
  "length":null,
  "level":"free",
  "location":"New York-Newark-Jersey City, NY-NJ-PA",
  "method":"GET",
  "page":"Home",
  "registration":1540835983796.0,
  "sessionId":248,
  "song":null,
  "status":200,
  "ts":1541470364796,
  "userAgent":"\\"Mozilla\\/5.0 (Macintosh; Intel Mac OS X 10_9_4) AppleWebKit\\/537.78.2 (KHTML, like Gecko) Version\\/7.0.6 Safari\\/537.78.2\\"",
  "userId":"100"
} 
```

#### Log JSON Metadata
The `log_json_path.json` file is used when loading JSON data into Redshift.
It specifies the structure of the JSON data so Redshift can properly parse and load it into
staging tables.

Here's the content of the `log_json_path.json`
```json
{
  "jsonpaths": [
    "$.artist",
    "$.auth",
    "$.firstName",
    "$.lastName",
    "$.gender",
    "$.itemInSession",
    "$.length",
    "$.level",
    "$.location",
    "$.method",
    "$.page",
    "$.registration",
    "$.sessionId",
    "$.song",
    "$.status",
    "$.ts",
    "$.userAgent",
    "$.userId"
  ]
}
```

## Setting up Cloud Infrastructure in AWS for the Data Warehouse
This sections requires some AWS knowledge and an account. 

### Creating an IAM User
We will create an IAM user with permissions IAMFullAccess, S3ReadOnly and RedshiftFullAccess. 
Visit [Create an IAM user in your AWS account](https://docs.aws.amazon.com/IAM/latest/UserGuide/id_users_create.html) to
learn to users and attach permission policies to the user. The user does not need to have
access to the AWS management console. 

Once you have your AWS user created and permissions attached, we need to generate access keys.
The access key and secret is set in the file `.env`. Create a `.env` file with content from
template file `env.template`
Under the [AWS] section input `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`
```properties
AWS_ACCESS_KEY_ID=xxxx
AWS_SECRET_ACCESS_KEY=xxxx
```

### Configure AWS Redshift Serverless
Visit [Get started with Amazon Redshift Serverless data warehouses](https://docs.aws.amazon.com/redshift/latest/gsg/new-user-serverless.html#serverless-console-resource-creation)
 to set up a Redshift Serverless cluster

### Copy S3 Data
The data for the project is stored in Udacity's S3 bucket. This bucket is in the US West Region.
To simply things, copy the data to your bucket in the same AWS Region as your Redshift serverless cluster
to reduce data transfer costs.

Create an S3 bucket using the AWS Cloudshell in the AWS Console. Here's an example command
```commandline
aws s3 mb s3://<your-bucket-name>
```

Copy the data from the udacity bucket to the home cloudshell directory:
```commandline
aws s3 cp s3://udacity-dend/log-data/ ~/log-data/ --recursive
aws s3 cp s3://udacity-dend/song-data/ ~/song-data/ --recursive
aws s3 cp s3://udacity-dend/log_json_path.json ~/
```

Copy the data from home cloudshell to your own bucket --this is an example
```commandline
aws s3 cp ~/log-data/ s3://<your-bucket-name>/log-data/ --recursive
aws s3 cp ~/song-data/ s3://<your-bucket-name>/song-data/ --recursive
aws s3 cp ~/log_json_path.json s3://<your-bucket-name>/
```

List the data in your bucket to be sure it copied over
```commandline
aws s3 ls s3://<your-bucket-name>/log-data/
aws s3 ls s3://<your-bucket-name>/song-data/
aws s3 ls s3://<your-bucket-name>/log_json_path.json
```

## Initiating the Airflow Web Server
Ensure [Docker Desktop](https://www.docker.com/products/docker-desktop/) is installed before proceeding.

To bring up the entire app stack up, we use [docker-compose](https://docs.docker.com/engine/reference/commandline/compose_up/) as shown below
In the `.env` file you can specify airflow variables e.g. port to listen for airflow webserver, default is 8080. 
```bash
docker-compose --env-file .env up -d
```
Visit http://localhost:8080 once all containers are up and running.

### Airflow connections and variables
Use the file `set_connections_and_variables.template` to create the script `set_connections_and_variables.sh`.
Enter your AWS user credentials, Redshift connection details and S3 bucket name in this file to have an easy setup of 
Airflow connections and variables.

Once all containers are up run
```commandline
docker compose exec --user airflow airflow-webserver sh set_connections_and_variables.sh
```

## Configuring Connections in the Airflow Web Server UI
![Airflow Web Server UI. Credentials: `airflow`/`airflow`.](assets/login.png)

On the Airflow web server UI, use `airflow` for both username and password.
* Post-login, navigate to **Admin > Connections** to add required connections - specifically, `aws_credentials` and `redshift`. You can also add this by running `sh set_connections_and_variables.sh`
* Don't forget to start your Redshift cluster via the AWS console.
* After completing these steps, run the DAG, `final_project`, to ensure all tasks are successfully executed.

## Getting Started with the Project
1. The project template package comprises three key components:
   * The **DAG template** includes imports and task templates with task dependencies.
   * The **operators** folder with operator templates.
   * A **helper class** for SQL transformations.


## DAG Configuration
In the DAG, `default parameters` are added based on these guidelines:
* No dependencies on past runs.
* Tasks are retried three times on failure.
* Retries occur every five minutes.
* Catchup is turned off.
* No email on retry.

Additionally, task dependencies are configured to match the flow depicted in the image below:
![Working DAG with correct task dependencies](assets/final_project_dag_graph2.png)

## Developing Operators
To complete the project, build four operators for staging data, transforming data, and performing data quality checks. While you can reuse code from Project 2, leverage Airflow's built-in functionalities like connections and hooks whenever possible to let Airflow handle the heavy lifting.

### Stage Operator
Load any JSON-formatted files from S3 to Amazon Redshift using the stage operator. The operator should create and run a SQL COPY statement based on provided parameters, distinguishing between JSON files. It should also support loading timestamped files from S3 based on execution time for backfills.

### Fact and Dimension Operators
Utilize the provided SQL helper class for data transformations. These operators take a SQL statement, target database, and optional target table as input. For dimension loads, implement the truncate-insert pattern, allowing for switching between insert modes. Fact tables should support append-only functionality.

### Data Quality Operator
Create the data quality operator to run checks on the data using SQL-based test cases and expected results. The operator should raise an exception and initiate task retry and eventual failure if test results don't match expectations.

## Reviewing Code
Before diving into development, familiarize yourself with the following files:
- [plugins/operators/data_quality.py](plugins/operators/data_quality.py)
- [plugins/operators/load_fact.py](plugins/operators/load_fact.py)
- [plugins/operators/load_dimension.py](plugins/operators/load_dimension.py)
- [plugins/operators/stage_redshift.py](plugins/operators/stage_redshift.py)
- [plugins/helpers/sql_queries.py](plugins/helpers/sql_queries.py)
- [dags/final_project.py](dags/final_project.py)


