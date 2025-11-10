import boto3
import datetime
import os
import time
import json

def get_last_year():
    """Calculate the previous year."""
    return datetime.datetime.now().year - 1

def get_environment_variables():
    """Retrieve required environment variables."""
    try:
        database = os.environ['DATABASE_NAME']
        output_location = os.environ['OUTPUT_LOCATION']
        aws_region = os.environ['AWS_REGION']
        sns_topic_name = os.environ.get('SNS_TOPIC_NAME', 'dehtopic')
    except KeyError as e:
        raise ValueError(f"Missing required environment variable: {str(e)}")
    return database, output_location, aws_region, sns_topic_name

def get_aws_account_id():
    """Retrieve the AWS account ID using STS."""
    sts_client = boto3.client('sts')
    return sts_client.get_caller_identity()['Account']

def construct_query(year):
    """Construct the Athena query using the given year."""
    return f"""
    INSERT INTO new_parquet
    SELECT id,
           date,
           element,
           datavalue,
           mflag,
           qflag,
           sflag,
           obstime,
           substr(date, 1, 4) AS year
    FROM original_csv
    WHERE cast(substr(date, 1, 4) AS bigint) = {year}
    """

def start_athena_query(client, query, database, output_location):
    """Start the Athena query execution and return the query execution ID."""
    response = client.start_query_execution(
        QueryString=query,
        QueryExecutionContext={'Database': database},
        ResultConfiguration={'OutputLocation': output_location}
    )
    return response['QueryExecutionId']

def wait_for_query_to_complete(client, query_execution_id, timeout=300):
    """Wait for the Athena query to complete, with timeout."""
    start_time = time.time()
    while True:
        result = client.get_query_execution(QueryExecutionId=query_execution_id)
        status = result['QueryExecution']['Status']['State']
        if status in ['SUCCEEDED', 'FAILED', 'CANCELLED']:
            return status
        if time.time() - start_time > timeout:
            return 'TIMEOUT'
        time.sleep(5)

def run_msck_repair_table(client, database, table, output_location):
    """Run MSCK REPAIR TABLE to update partitions."""
    query = f"MSCK REPAIR TABLE {table};"
    query_execution_id = start_athena_query(client, query, database, output_location)
    return wait_for_query_to_complete(client, query_execution_id)

def send_sns_notification(sns_client, sns_topic_arn, subject, message):
    """Send an SNS notification."""
    print(f"Sending SNS notification: {subject}")
    sns_client.publish(TopicArn=sns_topic_arn, Subject=subject, Message=message)

def lambda_handler(event, context):
    print("Lambda started.")
    last_year = event.get('year', get_last_year())
    print(f"Processing data for year: {last_year}")

    client = boto3.client('athena')
    sns_client = boto3.client('sns')

    try:
        database, output_location, aws_region, sns_topic_name = get_environment_variables()
        aws_account_id = get_aws_account_id()
    except Exception as e:
        print(f"Initialization error: {e}")
        return {'statusCode': 500, 'body': f'Init error: {str(e)}'}

    sns_topic_arn = f"arn:aws:sns:{aws_region}:{aws_account_id}:{sns_topic_name}"

    try:
        query = construct_query(last_year)
        query_execution_id = start_athena_query(client, query, database, output_location)
        print(f"Started Athena query ID: {query_execution_id}")

        status = wait_for_query_to_complete(client, query_execution_id)
        print(f"Athena query status: {status}")
    except Exception as e:
        send_sns_notification(sns_client, sns_topic_arn, 'Athena Query Error', str(e))
        return {'statusCode': 500, 'body': f'Athena query error: {str(e)}'}

    if status != 'SUCCEEDED':
        msg = f"Athena query failed with status: {status}"
        send_sns_notification(sns_client, sns_topic_arn, 'Athena Query Failed', msg)
        return {'statusCode': 500, 'body': msg}

    try:
        repair_status = run_msck_repair_table(client, database, 'new_parquet', output_location)
        print(f"Repair table status: {repair_status}")
    except Exception as e:
        send_sns_notification(sns_client, sns_topic_arn, 'Repair Table Error', str(e))
        return {'statusCode': 500, 'body': f'Repair table error: {str(e)}'}

    if repair_status == 'SUCCEEDED':
        msg = f"✅ Athena query succeeded and table repaired for year {last_year}. QueryExecutionId: {query_execution_id}"
        send_sns_notification(sns_client, sns_topic_arn, 'Athena Job Succeeded', msg)
        return {
            'statusCode': 200,
            'body': json.dumps({'year': last_year, 'queryExecutionId': query_execution_id, 'repairStatus': repair_status})
        }
    else:
        msg = f"Query succeeded but table repair failed: {repair_status}"
        send_sns_notification(sns_client, sns_topic_arn, 'Table Repair Failed', msg)
        return {'statusCode': 500, 'body': msg}
