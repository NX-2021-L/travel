#!/bin/bash
# FLY-TSK-099 (cost rule 5): retention for the Lambda@Edge function's log groups.
#
# Why a script and not the template: Lambda@Edge writes its logs in whichever region served the request, to a group
# named /aws/lambda/us-east-1.<function> in THAT region. A template deploys to one region (us-east-1, edge-401-header.yaml)
# and cannot declare groups in the others. Lambda makes each group itself on first use, with no retention.
#
# What it does, per region:
#   - a region where the group exists: set the retention period on it;
#   - a region where Lambda@Edge runs but the group does not exist yet (the CloudFront regional edge cache regions
#     listed below): create it empty with the period already set, so its first logs are kept for the period and no
#     later run is needed. An empty group is not billed. --existing-only skips this.
# Idempotent. Re-running it is safe, and is the way to cover any region a future request first reaches.
#
# DELETES DATA: applying a period expires events older than that period the first time it applies. The default run
# is a read-only report (what exists, what would be set); nothing changes without --apply. An approval of io's.
#
# Usage: AWS_PROFILE=<admin> infra/cloudfront/set-edge-log-retention.sh [--apply] [--existing-only] [--days N] [FUNCTION_NAME]
set -euo pipefail
APPLY=0; PRECREATE=1; DAYS=90; FN="io-travel-edge-401-header"
while [ $# -gt 0 ]; do
  case "$1" in
    --apply) APPLY=1 ;;
    --existing-only) PRECREATE=0 ;;
    --days) DAYS="${2:?--days needs a number}"; shift ;;
    -*) echo "unknown option $1" >&2; exit 2 ;;
    *) FN="$1" ;;
  esac
  shift
done
GROUP="/aws/lambda/us-east-1.${FN}"
# CloudFront regional edge cache regions (the regions Lambda@Edge executes in).
EDGE_REGIONS="us-east-1 us-east-2 us-west-1 us-west-2 ap-south-1 ap-northeast-1 ap-northeast-2 ap-southeast-1 ap-southeast-2 eu-central-1 eu-west-1 eu-west-2 sa-east-1"
# Every region where the group exists today, wherever it is (read-only), plus the edge regions to pre-create.
ALL_REGIONS=$(aws ec2 describe-regions --query 'Regions[].RegionName' --output text)
mode="REPORT ONLY (add --apply to change anything)"; [ "$APPLY" = 1 ] && mode="APPLY"
echo "log group ${GROUP}, period ${DAYS} days, ${mode}"
for r in $ALL_REGIONS; do
  row=$(aws logs describe-log-groups --region "$r" --log-group-name-prefix "$GROUP" \
        --query "logGroups[?logGroupName=='${GROUP}'].[retentionInDays,storedBytes]" --output text 2>/dev/null || true)
  if [ -n "$row" ]; then
    cur=$(echo "$row" | awk '{print $1}'); bytes=$(echo "$row" | awk '{print $2}')
    if [ "$cur" = "$DAYS" ]; then echo "$r: exists, already ${DAYS} days (${bytes} bytes)"; continue; fi
    echo "$r: exists, retention ${cur}, ${bytes} bytes -> set ${DAYS} days"
    if [ "$APPLY" = 1 ]; then aws logs put-retention-policy --region "$r" --log-group-name "$GROUP" --retention-in-days "$DAYS"; fi
  elif [ "$PRECREATE" = 1 ] && echo " $EDGE_REGIONS " | grep -q " $r "; then
    echo "$r: absent -> create empty with ${DAYS} days"
    if [ "$APPLY" = 1 ]; then
      aws logs create-log-group --region "$r" --log-group-name "$GROUP"
      aws logs put-retention-policy --region "$r" --log-group-name "$GROUP" --retention-in-days "$DAYS"
    fi
  fi
done
