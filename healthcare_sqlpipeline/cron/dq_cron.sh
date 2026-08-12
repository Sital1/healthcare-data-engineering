#!/bin/bash
# DQ checks cron job
# Schedule: every day at 12:40pm
# Add to crontab with: crontab -e
#
# Crontab entry:
# 40 12 * * * /Users/sitalsitoula/Desktop/dataeng/cron/dq_cron.sh >> /Users/sitalsitoula/Desktop/dataeng/dq_cron.log 2>&1

PGPASSWORD=pipeline /opt/homebrew/opt/libpq/bin/psql \
    -h localhost \
    -p 5432 \
    -U pipeline \
    -d enrollment \
    -c "CALL dq.run_checks();"
