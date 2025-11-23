import redis
import sys

# --- Cấu hình ---
REDIS_HOST = 'localhost'
REDIS_PORT = 6379
MEMORY_LIMIT_MB = 100
# Tính giới hạn bằng byte (1MB = 1024 * 1024 bytes)
MEMORY_LIMIT_BYTES = MEMORY_LIMIT_MB * 1024 * 1024
# ----------------

try:
    r = redis.StrictRedis(host=REDIS_HOST, port=REDIS_PORT, db=1, decode_responses=True)
    r.ping()
    print("Kết nối Redis thành công!")
except redis.exceptions.ConnectionError as e:
    print(f"Lỗi kết nối Redis: {e}")
    sys.exit()

# Lấy thông tin bộ nhớ
memory_info = r.info('memory')
used_memory_bytes = memory_info['used_memory']
used_memory_mb = used_memory_bytes / (1024 * 1024)

print("-" * 40)
print(f"Dung lượng bộ nhớ Redis đang sử dụng: {used_memory_mb:.2f} MB")
print(f"Ngưỡng giới hạn cho phép: {MEMORY_LIMIT_MB} MB")
print("-" * 40)

# Kiểm tra điều kiện và xóa dữ liệu
if used_memory_bytes < MEMORY_LIMIT_BYTES:
    print(
        f"[CẢNH BÁO] Dung lượng {used_memory_mb:.2f} MB đã vượt quá ngưỡng {MEMORY_LIMIT_MB} MB."
    )
    print("Tiến hành xóa sạch dữ liệu trong DB hiện tại (DB 0)...")

    # Xóa sạch dữ liệu trong database hiện tại
    r.flushdb()

    print("Đã xóa sạch dữ liệu thành công.")
else:
    print("Dung lượng bộ nhớ vẫn trong giới hạn cho phép. Không cần xóa dữ liệu.")

print("-" * 40)
