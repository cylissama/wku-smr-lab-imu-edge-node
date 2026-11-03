from datetime import datetime
import os
import time
from typing import Any, ContextManager

try:
    from curses import window
except ModuleNotFoundError:
    window = Any

try:
    from package.client import Client as ExternalClient
except ModuleNotFoundError:
    ExternalClient = None

try:
    import paho.mqtt.client as mqtt
except ModuleNotFoundError:
    mqtt = None

from .IMUData import IMUData


class PahoClientAdapter:
    IMU = "IMU"

    def __init__(
        self,
        broker_ip: str,
        broker_port: int,
        client_type: str,
        device_id: str,
    ):
        if mqtt is None:
            raise RuntimeError(
                "No MQTT client implementation is available. Install paho-mqtt or facade-sdk."
            )

        client_id = os.getenv("MQTT_CLIENT_ID", f"{client_type.lower()}-{device_id}")
        topic = os.getenv("MQTT_TOPIC", "imu/data")

        self._topic = topic
        self._client = mqtt.Client(client_id=client_id)
        self._client.connect(broker_ip, broker_port)
        self._client.loop_start()

    def publish(self, payload: str):
        info = self._client.publish(self._topic, payload)
        if info.rc != mqtt.MQTT_ERR_SUCCESS:
            raise RuntimeError(f"MQTT publish failed with rc={info.rc}")

    def disconnect(self):
        self._client.loop_stop()
        self._client.disconnect()


Client = ExternalClient or PahoClientAdapter


class DataWriter(ContextManager):
    """Writes IMU samples to CSV and MQTT.

    Output schema is intentionally stable and starts with `counter`.
    """

    DEFAULT_CSV_FNAME = f"data/bno08X-{datetime.now().isoformat()}.csv"

    @staticmethod
    def _resolve_device_id(device_id):
        env_device_id = os.getenv("DEVICE_ID")

        for candidate in (env_device_id, device_id, 0):
            if candidate is None:
                continue

            try:
                return int(candidate)
            except (TypeError, ValueError):
                continue

        return 0

    def __init__(
        self,
        csv_fname=DEFAULT_CSV_FNAME,
        mqtt_broker_ip="127.0.0.1",
        mqtt_broker_port=1883,
        device_id=0,
        scr: window | None = None,
    ):
        self.csv_fname = csv_fname
        self.mqtt_broker_ip = mqtt_broker_ip
        self.mqtt_broker_port = mqtt_broker_port
        self.device_id = self._resolve_device_id(device_id)
        self.scr = scr

    def __enter__(self):
        self.csv_file = open(self.csv_fname, "w+")
        self.csv_file.write(
            "counter,capture_time_ms,recorded_at_time_ms,"
            + "accel_x,accel_y,accel_z,"
            + "gyro_x,gyro_y,gyro_z,"
            + "mag_x,mag_y,mag_z,"
            + "yaw,pitch,roll,device_id\n"
        )
        try:
            if self.scr:
                self.scr.addstr(20, 0, "Initializing MQTT connection...")
                self.scr.refresh()
            else:
                print("Initializing MQTT connection...")
            self.mqtt_client = Client(
                broker_ip=self.mqtt_broker_ip,
                broker_port=self.mqtt_broker_port,
                client_type=Client.IMU,
                device_id=str(self.device_id),
            )
            if self.scr:
                self.scr.addstr(
                    21,
                    0,
                    f"Established MQTT connection to {self.mqtt_broker_ip}:{self.mqtt_broker_port}",
                )
            else:
                print(
                    f"Established MQTT connection to {self.mqtt_broker_ip}:{self.mqtt_broker_port}"
                )
        except Exception as _:
            self.mqtt_client = None
            if self.scr:
                self.scr.addstr(
                    22,
                    0,
                    f"Could not establish MQTT connection to {self.mqtt_broker_ip}:{self.mqtt_broker_port}",
                )
            else:
                print(
                    f"Could not establish MQTT connection to {self.mqtt_broker_ip}:{self.mqtt_broker_port}"
                )
        finally:
            if self.scr:
                self.scr.refresh()

        return self

    def __exit__(self, exc_type, exc_value, tb):
        # Always close CSV
        try:
            if getattr(self, "csv_file", None):
                self.csv_file.close()
        except Exception:
            pass

        # Never raise on disconnect
        if getattr(self, "mqtt_client", None):
            try:
                self.mqtt_client.disconnect()
            except Exception:
                pass

        return False

    def write_data(self, data: IMUData):
        data.recorded_at_time_ms = int(time.time_ns() / 1e6)
       #self._output_to_csv(data)

        if self.mqtt_client:
            self._output_mqtt(data)

    def _output_to_csv(self, data: IMUData):
        """Write one CSV row.

        CSV field order:
        counter,capture_time_ms,recorded_at_time_ms,
        accel_x,accel_y,accel_z,
        gyro_x,gyro_y,gyro_z,
        mag_x,mag_y,mag_z,
        yaw,pitch,roll,device_id
        """
        out = (
            f"{data.counter},{data.capture_time_ms},{data.recorded_at_time_ms},{data.accel_x},{data.accel_y},{data.accel_z},"
            + f"{data.gyro_x},{data.gyro_y},{data.gyro_z},{data.mag_x},{data.mag_y},"
            + f"{data.mag_z},{data.yaw},{data.pitch},{data.roll},{self.device_id}"
        )
        self.csv_file.write(out + "\n")

    def _output_mqtt(self, data: IMUData):
        """Publish one MQTT payload.

        MQTT field order:
        counter,capture_time_ms,recorded_at_time_ms,
        accel_x,accel_y,accel_z,
        gyro_x,gyro_y,gyro_z,
        mag_x,mag_y,mag_z,
        yaw,pitch,roll,device_id
        """
        self.mqtt_client.publish(
            f"{data.counter},{data.capture_time_ms},{data.recorded_at_time_ms},{data.accel_x},{data.accel_y},{data.accel_z},"
            + f"{data.gyro_x},{data.gyro_y},{data.gyro_z},{data.mag_x},{data.mag_y},"
            + f"{data.mag_z},{data.yaw},{data.pitch},{data.roll},{self.device_id}"
        )
