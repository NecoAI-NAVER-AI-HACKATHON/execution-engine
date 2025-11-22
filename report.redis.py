import redis
import json
import os

# --- Cấu hình ---
REDIS_HOST = 'localhost'
REDIS_PORT = 6379
OUTPUT_FILE = 'redis_data_1.json'
# ---------------

# Kết nối đến Redis Server
try:
    # Sử dụng decode_responses=True để làm việc với chuỗi thay vì bytes
    r = redis.StrictRedis(host=REDIS_HOST, port=REDIS_PORT, db=1, decode_responses=True)
    r.ping()
    print("Kết nối Redis thành công!")
except redis.exceptions.ConnectionError as e:
    print(f"Lỗi kết nối Redis: {e}")
    exit()

print("-" * 30)
print("Đang truy xuất toàn bộ dữ liệu từ Redis...")

all_redis_data = []

# Sử dụng scan_iter() để lặp qua tất cả các khóa một cách an toàn
for key in r.scan_iter("*"):
    data_type = r.type(key)
    value = None

    # Truy xuất giá trị dựa trên kiểu dữ liệu
    if data_type == 'string':
        value = r.get(key)
    elif data_type == 'hash':
        value = r.hgetall(key)
    elif data_type == 'list':
        value = r.lrange(key, 0, -1)
    elif data_type == 'set':
        # Chuyển set thành list để có thể mã hóa JSON
        value = list(r.smembers(key))
    elif data_type == 'zset':
        # Lấy các cặp (giá trị, điểm số) và chuyển thành list các dictionary
        zset_data = r.zrange(key, 0, -1, withscores=True)
        value = [{"value": item[0], "score": item[1]} for item in zset_data]

    # Thêm dữ liệu vào danh sách
    all_redis_data.append({'key': key, 'type': data_type, 'value': value})

print(f"Đã truy xuất {len(all_redis_data)} khóa.")
print(f"Đang lưu dữ liệu vào file: {OUTPUT_FILE}...")

# Lưu dữ liệu vào file JSON
try:
    with open(OUTPUT_FILE, 'w', encoding='utf-8') as f:
        json.dump(all_redis_data, f, ensure_ascii=False, indent=4)
    print(f"Lưu file {OUTPUT_FILE} thành công tại: {os.path.abspath(OUTPUT_FILE)}")
except IOError as e:
    print(f"Lỗi khi ghi file {OUTPUT_FILE}: {e}")

print("-" * 30)
print("Hoàn tất.")
