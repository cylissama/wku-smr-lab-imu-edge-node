
import unittest
from unittest.mock import Mock, patch

from your_package.your_file import DataWriter, PahoClientAdapter
from your_package.your_file import mqtt


class TestMQTTPublisher(unittest.TestCase):

    def setUp(self):
        self.data = Mock()
        self.data.counter = 1
        self.data.capture_time_ms = 1000
        self.data.recorded_at_time_ms = None
        self.data.accel_x = 1.0
        self.data.accel_y = 2.0
        self.data.accel_z = 3.0
        self.data.gyro_x = 1.0
        self.data.gyro_y = 2.0
        self.data.gyro_z = 3.0
        self.data.mag_x = 1.0
        self.data.mag_y = 2.0
        self.data.mag_z = 3.0
        self.data.yaw = 10.0
        self.data.pitch = 20.0
        self.data.roll = 30.0

    # Test 1: MQTT unavailable
    def test_mqtt_unavailable(self):
        writer = DataWriter()
        writer.mqtt_client = None

        writer.write_data(self.data)

        self.assertIsNotNone(self.data.recorded_at_time_ms)

    # Test 2: MQTT publish successful
    def test_mqtt_publish_successful(self):
        adapter = PahoClientAdapter.__new__(PahoClientAdapter)
        adapter._topic = "imu/data"
        adapter._client = Mock()

        result = Mock()
        result.rc = mqtt.MQTT_ERR_SUCCESS
        adapter._client.publish.return_value = result

        adapter.publish("test payload")

        adapter._client.publish.assert_called_once_with(
            "imu/data", "test payload"
        )

    # Test 3: MQTT publish fails
    def test_mqtt_publish_fails(self):
        adapter = PahoClientAdapter.__new__(PahoClientAdapter)
        adapter._topic = "imu/data"
        adapter._client = Mock()

        result = Mock()
        result.rc = 1  # Simulated unsuccessful result code
        adapter._client.publish.return_value = result

        with self.assertRaises(RuntimeError):
            adapter.publish("test payload")


if __name__ == "__main__":
    unittest.main()
