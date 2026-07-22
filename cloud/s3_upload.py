import boto3
import os

s3 = boto3.client("s3", region_name="ap-south-1")
BUCKET = "de-learning-reshma-2024"

OUTPUT_DIR = r"C:\Users\Public\PycharmProjects\ecommerce_pipeline\data\processed"

def upload_processed_files():
    files = [
        "revenue_by_category.csv",
        "monthly_revenue.csv",
        "state_analysis.csv"
    ]

    print("Uploading processed files to S3...")
    for file in files:
        local_path = os.path.join(OUTPUT_DIR, file)
        s3_key     = f"olist/processed/{file}"

        s3.upload_file(local_path, BUCKET, s3_key)
        print(f"✅ Uploaded {file} → s3://{BUCKET}/{s3_key}")

    print("\nVerifying uploads:")
    response = s3.list_objects_v2(Bucket=BUCKET, Prefix="olist/processed/")
    for obj in response["Contents"]:
        size_kb = obj["Size"] / 1024
        print(f"  {obj['Key']} ({size_kb:.1f} KB)")

if __name__ == "__main__":
    upload_processed_files()