"""Ham veri setini indirip RustFS dataops-bronze bucket'ına yükler."""
import os
import urllib.request

import boto3
from botocore.config import Config

URL = ("https://raw.githubusercontent.com/erkansirin78/datasets/"
       "refs/heads/master/dirty_store_transactions.csv")
BUCKET, KEY = "dataops-bronze", "raw/dirty_store_transactions.csv"

s3 = boto3.client(
    "s3",
    endpoint_url=os.environ["S3_ENDPOINT"],
    aws_access_key_id=os.environ["S3_ACCESS_KEY"],
    aws_secret_access_key=os.environ["S3_SECRET_KEY"],
    region_name="us-east-1",
    config=Config(s3={"addressing_style": "path"}),
)
if BUCKET not in {b["Name"] for b in s3.list_buckets()["Buckets"]}:
    s3.create_bucket(Bucket=BUCKET)
body = urllib.request.urlopen(URL, timeout=60).read()
s3.put_object(Bucket=BUCKET, Key=KEY, Body=body, ContentType="text/csv")
size = s3.head_object(Bucket=BUCKET, Key=KEY)["ContentLength"]
print(f"Yüklendi: s3://{BUCKET}/{KEY} ({size:,} bayt)")
