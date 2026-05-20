import subprocess
subprocess.check_call(["pip", "install", "openpyxl"])
import pandas as pd
import requests
import openpyxl
import io
import base64

from config.configuration import CONF

class EmailAlert():
    def __init__(self):        
        self.email_header = CONF.email_template
        self.email_subject = CONF.email_subject
        self.to_list = CONF.recipients_email_list
        self.logic_app_url = CONF.url
        self.emailer_api_key = CONF.emailer_api_key

    def send_email(self, table_desc, attachment_table, table_df, attachment_df):
        # generate email body-
        email_body = self.generate_email_body(table_desc, table_df)

        # Generate attachments
        attachments = self.generate_attachments(attachment_table, attachment_df)

        # logic app url-
        url = self.logic_app_url

        # headers-
        headers = { "Content-Type": "application/json" }
        
        for email_id in self.to_list:
            # payload-
            payload = {
                "to": email_id,
                "subject": self.email_subject,
                "body": email_body,
                "attachments": attachments,
                "api_key" : self.emailer_api_key
            }

            # Send POST request to send the email-
            response = requests.post(url, json=payload, headers=headers)
            print("Email sent successfully! ", response.text)

        # if response.status_code == 200:
        #     print("Email sent successfully!")
        # else:
        #     print(f"Failed to send email. Status code: {response.status_code}")
        #     print(f"Response: {response.text}")

    def generate_email_body(self, table_desc, email_df):
        # Header of the email body
        email_body = self.email_header
        description = table_desc

        # Fetch the table using Spark SQL
        pdf = email_df.toPandas()

        # Round dq_pct and threshold_dq_pct to 2 decimal places
        pdf['dq_pct'] = pdf['dq_pct'].round(2)
        pdf['threshold_dq_pct'] = pdf['threshold_dq_pct'].round(2)

        # Apply styling to the DataFrame
        styled_table = pdf.style.apply(self.color_dq_pct, axis=1).set_properties(**{
            'border': '1px solid black',
            'text-align': 'center'
        }).hide(axis="index")

        # Convert styled DataFrame to HTML
        html_table = styled_table.to_html()

        # Add table description and styled table to the email body
        email_body += f"""
            <p>{description}</p>
            {html_table}
        """
        
        # Footer of the email
        email_body += """
            </div>
            <div class="footer">
                <p>Regards,<br>DQuest Automation</p>
            </div>
        </body>
        </html>
        """
        return email_body

    def color_dq_pct(self, row):
        dq_pct = row['dq_pct']
        threshold_dq_pct = row['threshold_dq_pct']
        
        # Initialize a list to store styles for each cell in the row
        styles = [''] * len(row)  # Create a list of empty strings with the same length as the row
        
        # Apply the style only to the 'dq_pct' column based on the condition
        if dq_pct >= threshold_dq_pct:
            styles[row.index.get_loc('dq_pct')] = 'color: green;'  # Green font for dq_pct
        else:
            styles[row.index.get_loc('dq_pct')] = 'color: red;'  # Red font for dq_pct
        
        return styles

    def generate_attachments(self, attachment_name, attachment_df):
        attachments = []

        table_name = attachment_name
        file_name = f"{table_name}.xlsx"  # Create a file name based on the table name

        # Fetch the table using Spark SQL
        pandas_df = attachment_df.toPandas()

        # Save the DataFrame to an Excel file in memory
        output = io.BytesIO()
        pandas_df.to_excel(output, index=False, engine="openpyxl")
        output.seek(0)  # Move the cursor to the start of the file

        # Create an attachment dictionary
        attachments.append({
            "name": file_name,
            "contentBytes": base64.b64encode(output.read()).decode("utf-8"),  # Encode as Base64
            "contentType": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
        })

        return attachments