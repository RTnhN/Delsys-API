import asyncio
import json
import threading
import time
from collections import deque

from sage.base_app import BaseApp


class Core(BaseApp):
    """
    WebSocket-backed Core app.

    Behavior:
      - On start: launch a WebSocket server listening for incoming EMG samples.
      - In loop: read the newest received sample (if any) and forward into Sage pipeline.
      - On stop: shut down the WebSocket server.
    """

    def __init__(self, my_sage):
        BaseApp.__init__(self, my_sage, __file__)
        self.iteration = 0

        self.websocket_port = 17837
        self.target_channel_count = 2

        self._server = None
        self._server_loop = None
        self._server_thread = None
        self._server_stop_event = None

        self._latest_samples = deque(maxlen=1)
        self._samples_lock = threading.Lock()
        self._selected_channels = []

    def check_status(self):
        sensors_count = self.get_sensors_count()
        self.info["sensors"] = [f"Sensor {i + 1}" for i in range(sensors_count)]
        if sensors_count > 0:
            return True, ""
        return (
            False,
            "No sensors are connceted, please connect at least one sensor and try again.",
        )

    def _store_sample(self, sample):
        if not sample:
            return
        with self._samples_lock:
            self._latest_samples.append(sample)

    def _get_latest_sample(self):
        with self._samples_lock:
            return self._latest_samples[-1] if self._latest_samples else None

    @staticmethod
    def _coerce_float(value):
        try:
            return float(value)
        except (TypeError, ValueError):
            return None

    @staticmethod
    def _normalize_guid(guid):
        if guid is None:
            return None
        return str(guid).strip()

    def _describe_channel(self, channel_info):
        channel_name = channel_info.get("channel_name") or channel_info.get("guid") or "Unknown"
        sensor_name = channel_info.get("sensor_name")
        if sensor_name:
            return f"{sensor_name} - {channel_name}"
        return channel_name

    def _ensure_channel_selection(self, channels):
        if self._selected_channels:
            return

        prioritized = []
        fallback = []
        for channel in channels:
            if not isinstance(channel, dict):
                continue
            guid = self._normalize_guid(channel.get("guid"))
            if not guid:
                continue
            channel_info = {
                "guid": guid,
                "channel_name": channel.get("channel_name"),
                "sensor_name": channel.get("sensor_name"),
                "channel_type": channel.get("channel_type"),
            }
            channel_type = str(channel.get("channel_type") or "").upper()
            if channel_type == "EMG":
                prioritized.append(channel_info)
            else:
                fallback.append(channel_info)

        ordered = prioritized + fallback
        self._selected_channels = ordered[: self.target_channel_count]
        if self._selected_channels:
            friendly = ", ".join(self._describe_channel(ch) for ch in self._selected_channels)
            self.logger.info("Receiving samples for %s", friendly)

    def _extract_last_sample(self, channel, is_yt_stream, fallback_timestamp):
        samples = channel.get("samples") or []
        if not samples:
            return None

        last_entry = samples[-1]
        if is_yt_stream:
            timestamp = None
            value = None
            if isinstance(last_entry, dict):
                timestamp = self._coerce_float(last_entry.get("time"))
                value = self._coerce_float(last_entry.get("value"))
            elif isinstance(last_entry, (list, tuple)) and len(last_entry) >= 2:
                timestamp = self._coerce_float(last_entry[0])
                value = self._coerce_float(last_entry[1])
            else:
                value = self._coerce_float(last_entry)
            if value is None:
                return None
            return timestamp or fallback_timestamp, value

        value = self._coerce_float(last_entry)
        if value is None:
            return None
        return fallback_timestamp, value

    def _process_stream_payload(self, payload):
        if not isinstance(payload, dict):
            return None

        channels = payload.get("channels")
        if not isinstance(channels, list):
            return None

        message_timestamp = self._coerce_float(payload.get("timestamp")) or time.time()
        stream_format = str(payload.get("format", "standard"))
        is_yt_stream = stream_format.lower() == "yt"

        channel_lookup = {}
        for channel in channels:
            if not isinstance(channel, dict):
                continue
            guid = self._normalize_guid(channel.get("guid"))
            if not guid:
                continue
            channel_lookup[guid] = channel

        if not channel_lookup:
            return None

        self._ensure_channel_selection(channels)

        selected = self._selected_channels[: self.target_channel_count]
        if not selected:
            return None

        values = [None] * self.target_channel_count
        sample_timestamp = message_timestamp
        have_value = False

        for idx, channel_info in enumerate(selected):
            channel = channel_lookup.get(channel_info["guid"])
            if not channel:
                continue
            parsed = self._extract_last_sample(channel, is_yt_stream, message_timestamp)
            if not parsed:
                continue
            ts, value = parsed
            if ts is not None and ts > sample_timestamp:
                sample_timestamp = ts
            values[idx] = value
            have_value = True

        if not have_value:
            return None

        return {"timestamp": sample_timestamp, "values": values}

    async def _handle_client(self, websocket, _path):
        try:
            async for raw_message in websocket:
                try:
                    payload = json.loads(raw_message)
                except json.JSONDecodeError:
                    self.logger.warning("Received non-JSON message, ignoring.")
                    continue

                normalized_sample = self._process_stream_payload(payload)
                if not normalized_sample:
                    continue
                self._store_sample(normalized_sample)
        except Exception as exc:
            self.logger.error(f"WebSocket client handler error: {exc}")

    async def _run_server(self, websockets_mod):
        self._server_stop_event = asyncio.Event()
        self._server = await websockets_mod.serve(self._handle_client, "0.0.0.0", self.websocket_port)
        self.logger.info(f"WebSocket server listening on port {self.websocket_port}")
        await self._server_stop_event.wait()
        self._server.close()
        await self._server.wait_closed()

    def _start_server_thread(self):
        try:
            import websockets
        except ImportError:
            self.logger.error("The 'websockets' package is required to run this app.")
            return

        def target():
            self._server_loop = asyncio.new_event_loop()
            asyncio.set_event_loop(self._server_loop)
            try:
                self._server_loop.run_until_complete(self._run_server(websockets))
            except Exception as exc:
                self.logger.error(f"WebSocket server failed to start: {exc}")
            finally:
                pending = asyncio.all_tasks(loop=self._server_loop)
                for task in pending:
                    task.cancel()
                try:
                    self._server_loop.run_until_complete(self._server_loop.shutdown_asyncgens())
                finally:
                    self._server_loop.close()
                    self._server_loop = None

        self._server_thread = threading.Thread(target=target, daemon=True)
        self._server_thread.start()

    def on_start_event(self, start_time):
        self._selected_channels = []
        with self._samples_lock:
            self._latest_samples.clear()
        self._start_server_thread()

    def run_in_loop(self):
        if self._server_thread is None or not self._server_thread.is_alive():
            self.logger.info("WebSocket server not available. Stopping.")
            return False
        data = self.my_sage.get_next_data()
        time_now = self.iteration / self.info["datarate"]
        custom_data = {
            "time": [time_now],
            "emg_timestamp": [time_now],
            "emg_channel_1": [0.0],
            "emg_channel_2": [0.0],
        }
        latest_sample = self._get_latest_sample()
        if latest_sample:
            timestamp = latest_sample.get("timestamp", time_now)
            values = latest_sample.get("values") or []
            custom_data["emg_timestamp"] = [timestamp]
            if values:
                if values[0] is not None:
                    custom_data["emg_channel_1"] = [values[0]]
                if len(values) > 1 and values[1] is not None:
                    custom_data["emg_channel_2"] = [values[1]]

        self.my_sage.send_stream_data(data, custom_data)
        self.my_sage.save_data(data, custom_data)
        self.iteration += 1
        return True

    def on_stop_event(self, stop_time):
        if self._server_loop and self._server_stop_event:
            def stop_server():
                if not self._server_stop_event.is_set():
                    self._server_stop_event.set()

            self._server_loop.call_soon_threadsafe(stop_server)
        if self._server_thread:
            self._server_thread.join(timeout=5)
        self._server = None
        self._server_stop_event = None
        self._server_thread = None
        self.logger.info("WebSocket server stopped.")
