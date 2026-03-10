import requests
import json
import boto3
from datetime import datetime

# ==============================
# CONFIGURATION
# ==============================

BASE_URL = "https://gorest.co.in/public/v2"
USERS_API = f"{BASE_URL}/users"
POSTS_API = f"{BASE_URL}/posts"
COMMENTS_API = f"{BASE_URL}/comments"

FIREHOSE_STREAM = "need_to_implement"

# Initialize Kinesis Firehose Client
firehose = boto3.client("firehose")


# ==============================
# TIME UTILITY FUNCTIONS
# ==============================

def generate_time_columns():
    now = datetime.utcnow()

    date_id = int(now.strftime("%Y%m%d"))
    date_hour_id = int(now.strftime("%Y%m%d%H"))

    minute = now.minute
    hour = now.hour

    # 15 min bucket
    start_15 = (minute // 15) * 15
    end_15 = start_15 + 15

    # 30 min bucket
    start_30 = (minute // 30) * 30
    end_30 = start_30 + 30

    fifteen_bucket = f"{hour:02d}:{start_15:02d}-{hour if end_15<60 else (hour+1)%24:02d}:{end_15%60:02d}"
    thirty_bucket = f"{hour:02d}:{start_30:02d}-{hour if end_30<60 else (hour+1)%24:02d}:{end_30%60:02d}"

    return {
        "utc_timestamp": now.strftime("%Y-%m-%d %H:%M:%S"),
        "date_id": date_id,
        "date_hour_id": date_hour_id,
        "fifteen_min_bucket": fifteen_bucket,
        "thirty_min_bucket": thirty_bucket
    }


# ==============================
# FIREHOSE SENDER
# ==============================

def send_to_firehose(data):
    response = firehose.put_record(
        DeliveryStreamName=FIREHOSE_STREAM,
        Record={
            'Data': json.dumps(data) + "\n"
        }
    )
    return response


# ==============================
# API CALL FUNCTION
# ==============================

def call_api(url):
    response = requests.get(url)
    if response.status_code == 200:
        return response.json()
    else:
        print("API Error:", response.status_code)
        return []


# ==============================
# PROCESS USERS API
# ==============================

def process_users():
    users = call_api(USERS_API)

    for user in users:
        if user["status"] == "active":

            time_cols = generate_time_columns()

            user_record = {**user, **time_cols}

            send_to_firehose(user_record)

    print("Users data sent to Firehose")


# ==============================
# PROCESS POSTS API
# ==============================

def process_posts():
    posts = call_api(POSTS_API)

    for post in posts:

        # Trim body if >150 characters
        if len(post["body"]) > 150:
            post["body"] = post["body"][:150]

        time_cols = generate_time_columns()

        post_record = {**post, **time_cols}

        send_to_firehose(post_record)

    print("Posts data sent to Firehose")


# ==============================
# PROCESS COMMENTS API
# ==============================

def process_comments():
    comments = call_api(COMMENTS_API)

    for comment in comments:

        time_cols = generate_time_columns()

        comment_record = {**comment, **time_cols}

        send_to_firehose(comment_record)

    print("Comments data sent to Firehose")


# ==============================
# MAIN PIPELINE
# ==============================

def main():

    print("Starting Data Pipeline...")

    process_users()
    process_posts()
    process_comments()

    print("Pipeline execution completed")


# ==============================
# ENTRY POINT
# ==============================

if __name__ == "__main__":
    main()