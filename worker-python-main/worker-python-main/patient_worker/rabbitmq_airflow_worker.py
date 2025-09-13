import pika
import json
import os
import requests
from dotenv import load_dotenv

# Tải biến môi trường từ file .env (trong cùng thư mục)
load_dotenv()

# --- Cấu hình RabbitMQ ---
RABBITMQ_HOST = os.getenv('RABBITMQ_HOST', 'localhost')
RABBITMQ_PORT = int(os.getenv('RABBITMQ_PORT', 5672))
RABBITMQ_USER = os.getenv('RABBITMQ_USER', 'guest')
RABBITMQ_PASS = os.getenv('RABBITMQ_PASSWORD', 'guest')
RABBITMQ_VHOST = os.getenv('RABBITMQ_VHOST', '/')
RABBITMQ_QUEUE = os.getenv('RABBITMQ_QUEUE', 'pharmacy_dw')
RABBITMQ_ROUTING_KEY = os.getenv('RABBITMQ_ROUTING_KEY', 'pharmacy_patient_info')
RABBITMQ_EXCHANGE_NAME = os.getenv('RABBITMQ_EXCHANGE_NAME', 'pharmacy_data_exchange')

# --- Cấu hình Airflow API ---
AIRFLOW_API_URL = os.getenv('AIRFLOW_API_URL', 'http://localhost:8080/api/v1')
AIRFLOW_DAG_ID = os.getenv('AIRFLOW_DAG_ID', 'pharmacy_patient_info_etl')
AIRFLOW_API_USER = os.getenv('AIRFLOW_API_USER', 'airflow')
AIRFLOW_API_PASS = os.getenv('AIRFLOW_API_PASSWORD', 'airflow')

def trigger_airflow_dag(json_data: dict):
    """
    Kích hoạt DAG Airflow với dữ liệu JSON đã cho làm tham số (params).
    """
    dag_run_endpoint = f"{AIRFLOW_API_URL}/dags/{AIRFLOW_DAG_ID}/dagRuns"
    
    # Dữ liệu JSON được đặt trong key 'input_json_data' của 'params'
    # như đã định nghĩa trong decorator @dag của bạn.
    payload = {
        "conf": { # Sử dụng 'conf' để truyền cấu hình, Airflow sẽ ánh xạ nó vào params
            "input_json_data": json_data
        }
    }
    headers = {
        "Content-Type": "application/json"
    }

    print(f"Đang cố gắng kích hoạt Airflow DAG '{AIRFLOW_DAG_ID}'...")
    try:
        response = requests.post(
            dag_run_endpoint,
            headers=headers,
            json=payload,
            auth=(AIRFLOW_API_USER, AIRFLOW_API_PASS),
            timeout=30 # Đặt timeout cho request
        )
        response.raise_for_status() # Ném ngoại lệ cho các mã lỗi HTTP (4xx hoặc 5xx)
        print(f"✅ Đã kích hoạt Airflow DAG '{AIRFLOW_DAG_ID}' thành công. Phản hồi: {response.json()}")
    except requests.exceptions.HTTPError as http_err:
        print(f"❌ Lỗi HTTP khi kích hoạt Airflow DAG: {http_err} - {response.text}")
    except requests.exceptions.ConnectionError as conn_err:
        print(f"❌ Lỗi kết nối đến Airflow API: {conn_err}. Đảm bảo Airflow webserver đang chạy và API có thể truy cập.")
    except requests.exceptions.Timeout as timeout_err:
        print(f"❌ Lỗi timeout khi kích hoạt Airflow DAG: {timeout_err}")
    except requests.exceptions.RequestException as req_err:
        print(f"❌ Đã xảy ra lỗi khi gửi request đến Airflow API: {req_err}")
    except Exception as e:
        print(f"❌ Đã xảy ra lỗi không mong muốn: {e}")

def callback(ch, method, properties, body):
    """
    Hàm callback được thực thi khi nhận được tin nhắn từ RabbitMQ.
    """
    print(f" [x] Đã nhận tin nhắn với routing key: {method.routing_key}")
    
    # Kiểm tra routing key để đảm bảo nó khớp với yêu cầu
    print(method.routing_key)
    if method.routing_key == RABBITMQ_ROUTING_KEY:
        try:
            # Giải mã body của tin nhắn (bytes thành string) và phân tích JSON
            json_data = json.loads(body.decode('utf-8'))
            print(f" [x] Đã phân tích dữ liệu JSON. Citizen ID: {json_data.get('data',{}).get('patient',{}).get('citizen_id')}")
            
            # Kích hoạt Airflow DAG
            trigger_airflow_dag(json_data)
            
            # Xác nhận đã xử lý tin nhắn cho RabbitMQ
            ch.basic_ack(delivery_tag=method.delivery_tag)
            print(f" [x] Tin nhắn đã được xác nhận: {method.delivery_tag}")

        except json.JSONDecodeError as e:
            print(f" [!] Lỗi giải mã JSON: {e}. Body tin nhắn: {body.decode('utf-8')}")
            # Nếu JSON không hợp lệ, NACK tin nhắn và không requeue để tránh vòng lặp lỗi
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
        except Exception as e:
            print(f" [!] Đã xảy ra lỗi trong quá trình xử lý tin nhắn: {e}")
            # NACK tin nhắn và requeue nó để thử lại
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
    else:
        print(f" [!] Bỏ qua tin nhắn với routing key không khớp: {method.routing_key}")
        # Xác nhận tin nhắn không khớp để loại bỏ nó khỏi hàng đợi
        ch.basic_nack(delivery_tag=method.delivery_tag) 

def start_consumer():
    """
    Kết nối đến RabbitMQ và bắt đầu tiêu thụ tin nhắn.
    """
    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
    parameters = pika.ConnectionParameters(
        host=RABBITMQ_HOST,
        port=RABBITMQ_PORT,
        virtual_host=RABBITMQ_VHOST,
        credentials=credentials,
        heartbeat=600 # Tăng heartbeat để ngăn kết nối bị timeout
    )

    try:
        connection = pika.BlockingConnection(parameters)
        channel = connection.channel()

        # Khai báo exchange (đảm bảo nó tồn tại và khớp với producer)
        channel.exchange_declare(exchange=RABBITMQ_EXCHANGE_NAME, exchange_type='direct', durable=True)

        # Khai báo hàng đợi (đảm bảo nó bền vững)
        channel.queue_declare(queue=RABBITMQ_QUEUE, durable=False)

        # Gắn hàng đợi vào exchange với routing key đã chỉ định
        channel.queue_bind(
            exchange=RABBITMQ_EXCHANGE_NAME,
            queue=RABBITMQ_QUEUE,
            routing_key=RABBITMQ_ROUTING_KEY
        )
        print(f" [x] Hàng đợi '{RABBITMQ_QUEUE}' đã được gắn vào exchange '{RABBITMQ_EXCHANGE_NAME}' với routing key '{RABBITMQ_ROUTING_KEY}'")

        # Bắt đầu tiêu thụ tin nhắn
        channel.basic_consume(
            queue=RABBITMQ_QUEUE,
            on_message_callback=callback,
            auto_ack=False  # Chúng ta sẽ tự xác nhận tin nhắn sau khi xử lý
        )

        print(f' [*] Đang đợi tin nhắn trong hàng đợi {RABBITMQ_QUEUE}. Để thoát nhấn CTRL+C')
        channel.start_consuming()

    except pika.exceptions.AMQPConnectionError as e:
        print(f" [!] Lỗi kết nối đến RabbitMQ: {e}")
        print("Vui lòng đảm bảo RabbitMQ server đang chạy và thông tin kết nối chính xác.")
    except Exception as e:
        print(f" [!] Đã xảy ra lỗi không mong muốn khi khởi động consumer: {e}")
    finally:
        if 'connection' in locals() and connection.is_open:
            print(" [x] Đang đóng kết nối RabbitMQ.")
            connection.close()

if __name__ == "__main__":
    start_consumer()