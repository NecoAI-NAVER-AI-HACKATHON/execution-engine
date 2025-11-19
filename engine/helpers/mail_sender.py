import os
import re


class MailSenderClient:
    def __init__(
        self, id: str, to: str, subject: str, body: str, output_dir="mock_emails"
    ):
        """
        parameters: dict chứa template email
        output_dir: thư mục mô phỏng gửi email
        """
        self.id = id
        self.to = to
        self.subject = subject
        self.body = body
        self.output_dir = output_dir
        os.makedirs(self.output_dir, exist_ok=True)

    def _render_template(self, template_str, data):
        """Render {{json.xxx}} trong chuỗi template"""
        pattern = r"\{\{\s*json\.([a-zA-Z0-9_]+)\s*\}\}"

        def replacer(match):
            key = match.group(1)
            return str(data.get(key, ""))

        return re.sub(pattern, replacer, template_str)

    def send(self, input_data):
        """
        Render template dựa trên input_data rồi ghi ra file.
        """
        to_email = self._render_template(self.to, input_data)
        subject = self._render_template(self.subject, input_data)
        body = self._render_template(self.body, input_data)

        # Nội dung email mô phỏng
        email_content = f"""
To: {to_email}
Subject: {subject}

{body}
"""

        file_path = os.path.join(self.output_dir, f"{self.id}.txt")
        with open(file_path, "w", encoding="utf-8") as f:
            f.write(email_content)

        return {"status": "Email mocked successfully"}
