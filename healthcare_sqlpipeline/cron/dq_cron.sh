#!/bin/bash
# DQ checks cron job
# Schedule: every day at 12:40pm
# Add to crontab with: crontab -e
#
# Crontab entry:
# 40 12 * * * /path/to/repo/healthcare_sqlpipeline/cron/dq_cron.sh >> /path/to/repo/dq_cron.log 2>&1

PGPASSWORD=pipeline /opt/homebrew/opt/libpq/bin/psql \
    -h localhost \
    -p 5432 \
    -U pipeline \
    -d enrollment \
    -c "CALL dq.run_checks();"
