
import unittest
import tempfile
import os
import threading

import paho.mqtt.client as mqtt

from imu.DataWriter import DataWriter, PahoClientAdapter


BROKER_IP = "127.0.0.1"
BROKER_PORT = 1883
MQTT_TOPIC = "imu/data"


class TestMQTTIntegration(unittest.TestCase):

    def test_broker_unavailable(self):
        """IT-1: DataWriter handles an unavailable broker."""

        with tempfile.TemporaryDirectory() as temp_dir:
            csv_file = os.path.join(temp_dir, "test.csv")

            writer = DataWriter(
                csv_fname=csv_file,
                mqtt_broker_ip=BROKER_IP,
                mqtt_broker_port=1884
            )

            with writer:
                self.assertIsNone(writer.mqtt_client)

    def test_normal_publish(self):
        """IT-2: DataWriter publishes data received by a real subscriber."""

        received = threading.Event()
        received_messages = []

        subscriber = mqtt.Client()

        def on_message(client, userdata, message):
            received_messages.append(message.payload.decode())
            received.set()

        subscriber.on_message = on_message
        subscriber.connect(BROKER_IP, BROKER_PORT)
        subscriber.subscribe(MQTT_TOPIC)
        subscriber.loop_start()

        try:
            data = sample_data.csv()

            with tempfile.TemporaryDirectory() as temp_dir:
                csv_file = os.path.join(temp_dir, "test.csv")

                with DataWriter(
                    csv_fname=csv_file,
                    mqtt_broker_ip=BROKER_IP,
                    mqtt_broker_port=BROKER_PORT
                ) as writer:

                    writer.write_data(data)

                    self.assertTrue(
                        received.wait(timeout=5),
                        "Subscriber did not receive the MQTT message"
                    )

                    self.assertEqual(len(received_messages), 1)

        finally:
            subscriber.loop_stop()
            subscriber.disconnect()

    def test_publish_failure(self):
        """IT-3: Publishing with a disconnected MQTT client fails."""

        adapter = PahoClientAdapter.__new__(PahoClientAdapter)
        adapter._topic = MQTT_TOPIC
        adapter._client = mqtt.Client()

        with self.assertRaises(RuntimeError):
            adapter.publish("test message")


if __name__ == "__main__":
    unittest.main()
