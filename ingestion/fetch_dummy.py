import requests
import pandas as pd
import boto3
from io import BytesIO
import datetime
        
# 1. Gọi API DummyJSON
print("Đang gọi API DummyJSON...")
response = requests.get('https://dummyjson.com/products?limit=0') # limit=0 để lấy hết data
data = response.json()['products']
        
# 2. Chuyển thành Pandas DataFrame
df = pd.DataFrame(data)
        
# 3. Chuyển Dataframe thành định dạng Parquet (chuẩn Lakehouse) nằm trong RAM (BytesIO)
parquet_buffer = BytesIO()
df.to_parquet(parquet_buffer, index=False)
parquet_buffer.seek(0)

# 4. Kết nối tới MinIO qua boto3 (giả lập S3)
s3_client = boto3.client(
    's3',
    endpoint_url='http://minio:9000',
    aws_access_key_id='admin',
    aws_secret_access_key='password123',
    region_name='us-east-1'
)

# 5. Upload lên MinIO
today = datetime.datetime.now().strftime("%Y%m%d")
file_key = f'products/products_{today}.parquet'
bucket_name = 'raw-data'

s3_client.upload_fileobj(parquet_buffer, bucket_name, file_key)
print(f"Đã upload thành công lên s3://{bucket_name}/{file_key}")