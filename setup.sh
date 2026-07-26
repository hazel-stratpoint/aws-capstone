# run this file using: source setup.sh

export BUCKET="s3://bea-aws-capstone"
export LANDING="$BUCKET/00-landing"
export BRONZE="$BUCKET/01-bronze"
export ECOMM="$LANDING/ecommerce_data"

# find any file in the landing zone
s3find() {
    aws s3 ls $LANDING/ --recursive | grep $1
}

echo "AWS S3 shortcuts loaded successfully."

# to use the commands, use:
# aws s3 ls $LANDING/ --don't forget the $ and /
# aws s3 ls $LANDING/ --recursive --human-readable --summarize