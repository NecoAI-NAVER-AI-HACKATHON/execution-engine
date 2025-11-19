import time
from googleapiclient.discovery import build
from google.oauth2 import service_account

# ==== CONFIG ====
SERVICE_ACCOUNT_FILE = 'engine/configs/neco-ai.json'
SCOPES = ['https://www.googleapis.com/auth/spreadsheets.readonly']
SPREADSHEET_ID = '1-d0xBvl9JsT3cu6WlEMF3vmymVKn5SO339g0zLZ3moQ'
RANGE_NAME = 'FEEDBACKS!A1:D'

# ==== AUTH ====
creds = service_account.Credentials.from_service_account_file(
    SERVICE_ACCOUNT_FILE, scopes=SCOPES
)
service = build('sheets', 'v4', credentials=creds)
sheet = service.spreadsheets()

# ==== STATE ====
known_rows = 0

print("🔄 Listening for new rows... (Press Ctrl+C to stop)")

while True:
    try:
        result = (
            sheet.values().get(spreadsheetId=SPREADSHEET_ID, range=RANGE_NAME).execute()
        )
        values = result.get("values", [])
        total_rows = len(values)

        # ✅ Nếu có thêm dòng mới
        if total_rows > known_rows:
            new_rows = values[known_rows:]
            print(f"\n⚡ New rows detected! ({len(new_rows)})")
            for row in new_rows:
                print("➡️", row)
                # ===> Ở đây bạn có thể gọi API, gửi email, ghi DB, v.v.

            known_rows = total_rows

        time.sleep(10)  # kiểm tra mỗi 10 giây
    except KeyboardInterrupt:
        print("\n🛑 Stopped listening.")
        break
    except Exception as e:
        print("❌ Error:", e)
        time.sleep(5)
