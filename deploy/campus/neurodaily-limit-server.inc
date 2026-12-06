# Include inside the HTTPS server only. Use dry-run during a pilot if needed.
limit_req zone=neurodaily_auth_client burst=127 nodelay;
limit_req zone=neurodaily_auth_total burst=255 nodelay;
limit_req_status 429;
limit_req_log_level notice;
