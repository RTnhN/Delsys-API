"""
Controller class for the Data Collector GUI
This is the controller for the GUI that lets you connect to a base, scan via rf for sensors, and stream data from them in real time.
"""

import json
import threading
import time
from collections import deque

from Plotter.GenericPlot import *
from AeroPy.TrignoBase import *
from AeroPy.DataManager import *

clr.AddReference("System.Collections")

app.use_app('PySide6')

try:
    from websocket import create_connection, WebSocketConnectionClosedException
except ImportError:  # pragma: no cover - optional dependency
    create_connection = None
    WebSocketConnectionClosedException = Exception


class PlottingManagement():
    DEFAULT_WS_HOST = "192.168.137.1"
    DEFAULT_WS_PORT = 17837

    def __init__(self, collect_data_window, metrics, emgplot=None):
        self.base = TrignoBase(self)
        self.collect_data_window = collect_data_window
        self.EMGplot = emgplot
        self.metrics = metrics
        self.packetCount = 0  # Number of packets received from base
        self.pauseFlag = True  # Flag to start/stop collection and plotting
        self.DataHandler = DataKernel(self.base)  # Data handler for receiving data from base
        self.base.DataHandler = self.DataHandler
        self.outData = [[0]]
        self.Index = None
        self.newTransform = None

        self.streamYTData = False # set to True to stream data in (T, Y) format (T = time stamp in seconds Y = sample value)
        self.DataHandler.set_realtime_callback(self._handle_realtime_payload)

        self.websocket_enabled = False
        self.websocket_host = self.DEFAULT_WS_HOST
        self.websocket_port = self.DEFAULT_WS_PORT
        self.websocket_client = None

    def streaming(self):
        """This is the data processing thread"""
        self.emg_queue = deque()
        while self.pauseFlag is True:
            continue
        while self.pauseFlag is False:
            self.DataHandler.processData(self.emg_plot)
            self.updatemetrics()

    def streamingYT(self):
        """This is the data processing thread"""
        self.emg_queue = deque()
        while self.pauseFlag is True:
            continue
        while self.pauseFlag is False:
            self.DataHandler.processYTData(self.emg_plot)
            self.updatemetrics()

    def vispyPlot(self):
        """Plot Thread - Only Plotting EMG Channels"""
        while self.pauseFlag is False:
            if len(self.emg_plot) >= 2:
                incData = self.emg_plot.popleft()  # Data at time T-1
                try:
                    self.outData = list(np.asarray(incData, dtype='object')[tuple([self.base.emgChannelsIdx])])
                except IndexError:
                    print("Index Error Occurred: vispyPlot()")
                if self.base.emgChannelsIdx and len(self.outData[0]) > 0:
                    try:
                        self.EMGplot.plot_new_data(self.outData,
                                                   [self.emg_plot[0][i][0] for i in self.base.emgChannelsIdx])
                    except IndexError:
                        print("Index Error Occurred: vispyPlot()")

    def updatemetrics(self):
        self.metrics.framescollected.setText(str(self.DataHandler.packetCount))

    def resetmetrics(self):
        self.metrics.framescollected.setText("0")
        self.metrics.totalchannels.setText(str(self.base.channelcount))

    def threadManager(self, start_trigger, stop_trigger):
        """Handles the threads for the DataCollector gui"""
        self.emg_plot = deque()
        self.start_websocket_stream()

        # Start standard data stream (only channel data, no time values)
        if not self.streamYTData:
            self.t1 = threading.Thread(target=self.streaming)
            self.t1.start()

        # Start YT data stream (with time values)
        else:
            self.t1 = threading.Thread(target=self.streamingYT)
            self.t1.start()

        if self.EMGplot:
            self.t2 = threading.Thread(target=self.vispyPlot)
            if not start_trigger:
                self.t2.start()

        if start_trigger:
            self.t3 = threading.Thread(target=self.waiting_for_start_trigger)
            self.t3.start()

        if stop_trigger:
            self.t4 = threading.Thread(target=self.waiting_for_stop_trigger)
            self.t4.start()

    def waiting_for_start_trigger(self):
        while self.base.TrigBase.IsWaitingForStartTrigger():
            continue
        self.pauseFlag = False
        if self.EMGplot:
            self.t2.start()
        print("Trigger Start - Collection Started")

    def waiting_for_stop_trigger(self):
        while self.base.TrigBase.IsWaitingForStartTrigger():
            continue
        while self.base.TrigBase.IsWaitingForStopTrigger():
            continue
        self.pauseFlag = True
        self.metrics.pipelinestatelabel.setText(self.base.PipelineState_Callback())
        self.base.csv_writer.data = self.DataHandler.allcollectiondata
        self.collect_data_window.exportcsv_button.setEnabled(True)
        self.collect_data_window.exportcsv_button.setStyleSheet("color : white")
        self.stop_websocket_stream()
        print("Trigger Stop - Data Collection Complete")
        self.DataHandler.processData(self.emg_plot)

    def configure_websocket(self, enabled, host, port):
        self.websocket_enabled = bool(enabled)
        if host:
            self.websocket_host = host
        else:
            self.websocket_host = self.DEFAULT_WS_HOST

        self.websocket_port = port if port else self.DEFAULT_WS_PORT
        if not self.websocket_enabled:
            self.stop_websocket_stream()

    def start_websocket_stream(self):
        if not self.websocket_enabled:
            return
        if create_connection is None:
            print("websocket-client dependency missing; skipping WebSocket stream")
            return
        if self.websocket_client is None:
            self.websocket_client = SimpleWebsocketClient()
        connected = self.websocket_client.connect(self.websocket_host, self.websocket_port)
        if not connected:
            print("Unable to open WebSocket stream at ws://{}:{}".format(self.websocket_host, self.websocket_port))

    def stop_websocket_stream(self):
        if self.websocket_client:
            self.websocket_client.close()

    def _handle_realtime_payload(self, outArr, is_yt_stream):
        if not self.websocket_enabled or not self.websocket_client:
            return
        payload = self._build_websocket_payload(outArr, is_yt_stream)
        if payload:
            self.websocket_client.send(payload)

    def _build_websocket_payload(self, outArr, is_yt_stream):
        channel_payload = []
        for idx, channel_data in enumerate(outArr):
            if idx >= len(self.base.channel_guids):
                break
            samples = self._extract_samples(channel_data, is_yt_stream)
            if samples is None:
                continue
            metadata = {}
            if idx < len(self.base.channel_metadata):
                metadata = self.base.channel_metadata[idx]
            channel_payload.append({
                'guid': metadata.get('guid', str(self.base.channel_guids[idx])),
                'sensor_name': metadata.get('sensor_name'),
                'sensor_pair': metadata.get('sensor_pair'),
                'channel_name': metadata.get('channel_name'),
                'channel_type': metadata.get('channel_type'),
                'sample_rate': metadata.get('sample_rate'),
                'samples': samples
            })

        if not channel_payload:
            return None

        return {
            'format': 'YT' if is_yt_stream else 'standard',
            'timestamp': time.time(),
            'channel_count': len(channel_payload),
            'channels': channel_payload
        }

    def _extract_samples(self, channel_data, is_yt_stream):
        if not channel_data:
            return None
        try:
            data_block = channel_data[0]
        except (IndexError, TypeError):
            return None

        if is_yt_stream:
            samples = []
            for point in data_block:
                try:
                    timestamp = float(getattr(point, 'Item1', point[0]))
                    value = float(getattr(point, 'Item2', point[1]))
                except Exception:
                    continue
                samples.append({'time': timestamp, 'value': value})
            return samples

        try:
            return [float(val) for val in data_block.tolist()]
        except AttributeError:
            # Fallback if tolist not available
            return [float(val) for val in data_block]


class SimpleWebsocketClient:
    """Thin wrapper around websocket-client to handle reconnects and locking."""

    def __init__(self):
        self.connection = None
        self.uri = None
        self.lock = threading.Lock()

    def connect(self, host, port, timeout=3):
        if create_connection is None:
            return False
        uri = f"ws://{host}:{port}"
        try:
            connection = create_connection(uri, timeout=timeout)
        except Exception as exc:
            print("WebSocket connection error: " + str(exc))
            return False

        with self.lock:
            self.close()
            self.connection = connection
            self.uri = uri

        print("WebSocket streaming to " + uri)
        return True

    def send(self, payload):
        if not self.connection:
            return
        message = json.dumps(payload)
        with self.lock:
            try:
                self.connection.send(message)
            except WebSocketConnectionClosedException:
                print("WebSocket connection closed; stopping stream")
                self.close()
            except Exception as exc:
                print("WebSocket send error: " + str(exc))
                self.close()

    def close(self):
        with self.lock:
            if self.connection:
                try:
                    self.connection.close()
                except Exception:
                    pass
                finally:
                    self.connection = None
                    self.uri = None
