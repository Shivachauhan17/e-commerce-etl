import boto3
from botocore.exceptions import NoCredentialsError, ClientError
from datetime import datetime


BUCKET_NAME = "e-commerce-pipeline-shiva"  
LOCAL_FILE  = "data/orders_raw.csv"


today=datetime.today()
S3_KEY=f"raw/year={today.year}/month={today.month:02d}/day={today.day:02d}/orders_raw.csv"


def upload_to_s3(local_file,bucket,s3_key):

    try:
        s3_client=boto3.client("s3")
        print(f"full path:s3://{s3_key} ")

        s3_client.upload_file(local_file,bucket,s3_key)
    
    except FileNotFoundError:
        print(f"Error: local file not found: {local_file}")
        print("before running this script did you ran generate_data.py")
    
    except NoCredentialsError:
        print("ERROR: AWS credentials not found.")
        print("Run: aws configure")
    
    except ClientError as e:
        error_code=e.response["Error"]["Code"]
        print(f"Aws Error ({error_code}):{e}")
    
if __name__ == "__main__":
    upload_to_s3(LOCAL_FILE, BUCKET_NAME, S3_KEY)