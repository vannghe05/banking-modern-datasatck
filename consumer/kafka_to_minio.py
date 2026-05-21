import boto3
from kafka import KafkaConsumer
import json
import pandas as pd
from datetime import datetime
import os
import uuid
import pytz  # Đảm bảo đã chạy: pip install pytz
from dotenv import load_dotenv

# -----------------------------
# Load secrets from .env
# -----------------------------
load_dotenv()

# Định nghĩa múi giờ Việt Nam
VN_TZ = pytz.timezone('Asia/Ho_Chi_Minh')

# Kafka consumer settings
consumer = KafkaConsumer(
    'banking_server.public.customers',
    'banking_server.public.accounts',
    'banking_server.public.transactions',
    bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP"),
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    group_id=os.getenv("KAFKA_GROUP"),
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

# MinIO client
s3 = boto3.client(
    's3',
    endpoint_url=os.getenv("MINIO_ENDPOINT"),
    aws_access_key_id=os.getenv("MINIO_ACCESS_KEY"),
    aws_secret_access_key=os.getenv("MINIO_SECRET_KEY")
)

bucket = os.getenv("MINIO_BUCKET")

# Create bucket if not exists
if bucket not in [b['Name'] for b in s3.list_buckets()['Buckets']]:
    s3.create_bucket(Bucket=bucket)

# Consume and write function
def write_to_minio(table_name, records):
    if not records:
        return
    
    file_path = None
    try:
        df = pd.DataFrame(records)
        
        # Lấy thời gian hiện tại theo múi giờ Việt Nam
        now_vn = datetime.now(VN_TZ)
        date_str = now_vn.strftime('%Y-%m-%d')
        time_str = now_vn.strftime('%H%M%S%f')
        unique_id = uuid.uuid4().hex[:6] # Tạo chuỗi ngẫu nhiên 6 ký tự chống ghi đè
        
        # Tạo file tạm cục bộ (sử dụng engine mặc định pyarrow hoặc fastparquet)
        file_path = f'{table_name}_{date_str}_{unique_id}.parquet'
        df.to_parquet(file_path, engine='auto', index=False)
        
        # Đường dẫn s3 key chuẩn hóa phân vùng theo ngày giờ VN
        s3_key = f'{table_name}/date={date_str}/{table_name}_{time_str}_{unique_id}.parquet'
        
        # Upload lên MinIO
        s3.upload_file(file_path, bucket, s3_key)
        print(f'   Uploaded {len(records)} records to s3://{bucket}/{s3_key}')
        
    except Exception as e:
        print(f'❌ LỖI KHI GHI HOẶC UPLOAD MINIO: {str(e)}')
        print("💡 Gợi ý: Hãy thử chạy 'pip install pyarrow fastparquet' nếu thiếu engine ghi parquet.")
    finally:
        # Đảm bảo xóa file tạm trên ổ đĩa máy tính sau khi xử lý xong
        if file_path and os.path.exists(file_path):
            os.remove(file_path)

# Batch consume - ĐÃ ĐỔI THÀNH 1 ĐỂ TEST BẢN GHI MỚI NGAY LẬP TỨC
batch_size = 1 
buffer = {
    'banking_server.public.customers': [],
    'banking_server.public.accounts': [],
    'banking_server.public.transactions': []
}

print("✅ Connected to Kafka. Listening for messages...")

for message in consumer:
    topic = message.topic
    event = message.value
    payload = event.get("payload", {})
    record = payload.get("after")  # Lấy dữ liệu dòng sau khi thay đổi

    if record:
        buffer[topic].append(record)
        print(f"[{topic}] -> {record}")  # Debugging log ra màn hình

    # Nếu gom đủ hoặc vượt quá batch_size thì đẩy ngay lên MinIO
    if len(buffer[topic]) >= batch_size:
        table_name_clean = topic.split('.')[-1]
        write_to_minio(table_name_clean, buffer[topic])
        buffer[topic] = []  # Làm rỗng bộ đệm của topic đó