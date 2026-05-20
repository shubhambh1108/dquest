import json
import os
from datetime import datetime
from dquest_pkg.config.environment import spark

class Configuration:
    def __init__(self, config_path=None):
        # --- Step 1: Determine config file location safely ---
        if config_path is None:
            # Try to locate the config.json that was packaged inside dquest_pkg/config/
            base_dir = os.path.dirname(os.path.abspath(__file__))
            config_path = os.path.join(base_dir, "config.json")

        # --- Step 2: Validate path ---
        if not os.path.exists(config_path):
            raise FileNotFoundError(f"Config file not found at: {config_path}")

        # --- Step 3: Load config.json ---
        with open(config_path, "r") as f:
            config_data = json.load(f)

        # --- Step 4: Assign configuration values ---
        self.rule_list_path = config_data["rule_list_path"]
        self.rule_assign_path = config_data["rule_assign_path"]
        self.dq_catalog = config_data["dq_catalog"]
        self.dq_schema = config_data["dq_schema"]
        self.dq_rule_table = config_data["dq_rule_table"]
        self.max_parallel_threads = config_data["max_parallel_threads"]
        self.email_subject = config_data["email_subject"]
        self.email_template = config_data["email_template"]
        self.is_notification_enabled = config_data["is_notification_enabled"]

        # --- Step 5: Runtime attributes ---
        self.job_started_date = datetime.today().strftime("%Y-%m-%dT%H:%M:%S")
        self.dq_run_date = datetime.today().strftime("%Y-%m-%d")
        self.dq_run_time = datetime.today().strftime("%H:%M:%S")
        self.spark = spark

        # --- Step 6: Emailer configs (customize as needed) ---
        self.url = "<paste the logic app url>"
        self.emailer_api_key = "<paste the emailer api key for logic app>"
        self.recipients_email_list = ["<paste the email id's>"]


# --- Step 7: Global configuration instance ---
CONF = Configuration()