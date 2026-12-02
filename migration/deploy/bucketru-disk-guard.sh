#!/bin/sh
set -eu
available=$(df -PB1 /var/lib/mysql | awk 'NR==2 {print $4}')
case "$available" in ''|*[!0-9]*) exit 1;; esac
mysql ow_dedup_bucketru -e "UPDATE ow_dedup_control SET disk_paused=CASE WHEN $available < 8589934592 THEN TRUE WHEN $available > 10737418240 THEN FALSE ELSE disk_paused END, updated_at=CURRENT_TIMESTAMP() WHERE id=1"
