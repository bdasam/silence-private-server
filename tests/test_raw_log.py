"""Raw socket log for the temporary AT406 test page: every text frame both ways,
private fields blanked, and the connection state. Loopback sockets only."""
import json
import socket
import threading
import time

from pubsub import pub

from helpers.constants import *
from helpers.reply import raw_text, PRIVATE
from services.MQTTService import MQTTService
from services.SilenceServerService import SilenceServerService
from tests.test_s04 import IMEI_A, MQTT_CONFIG, login_frame, read_for, server_config

FAKE_ICCID = "8900000000000000001"


def test_raw_text_blanks_stms_private_fields_and_iccids():
    stms = "$STMS,3,1,0,0,0,21," + FAKE_ICCID + ",123,VINXXXXXXXXXXXXXX,80,100\r\n"
    out = raw_text(stms.encode())
    fields = out.split(",")
    assert fields[7] == fields[8] == fields[9] == PRIVATE
    assert fields[1] == "3" and fields[10] == "80"
    assert FAKE_ICCID not in raw_text(f"TEST:SIM {FAKE_ICCID} OK\r\n".encode())
    assert raw_text(b"\x06") is None
    assert raw_text(b"Z\x00\x05ab") is None
    assert raw_text(b"$FIND,OK\r\n") == "$FIND,OK"


def test_login_and_command_frames_and_conn_state_are_published():
    frames, conns = [], []

    def on_raw(direction, text, at):
        frames.append((direction, text))

    def on_conn(state, at, peer=""):
        conns.append(state)

    pub.subscribe(on_raw, imei_topic(TOPIC_RAW_FRAME, IMEI_A))
    pub.subscribe(on_conn, imei_topic(TOPIC_CONN, IMEI_A))
    service = SilenceServerService(server_config(), IMEI_A)
    vehicle, server_side = socket.socketpair()
    try:
        threading.Thread(target=service.handle_client, args=(server_side,), daemon=True).start()
        vehicle.sendall(login_frame(IMEI_A))
        assert read_for(vehicle, 0.5) == b"\x06"
        service.commandService.command_received("S04_STATUS", "")
        assert b"$STMS\r\n" in read_for(vehicle, 1.0)
        vehicle.sendall(b"$STMS,3,1,0,0,0,21," + FAKE_ICCID.encode() + b",1,V,80\r\n")
        time.sleep(0.6)
        vehicle.close()
        time.sleep(0.6)
        assert ("rx", login_frame(IMEI_A).decode().strip()) in frames
        assert ("tx", "$STMS") in frames
        rx_stms = [t for d, t in frames if d == "rx" and t.startswith("$STMS,")]
        assert rx_stms and FAKE_ICCID not in rx_stms[0]
        assert conns == ["connected", "disconnected"]
    finally:
        service.stop()
        pub.unsubscribe(on_raw, imei_topic(TOPIC_RAW_FRAME, IMEI_A))
        pub.unsubscribe(on_conn, imei_topic(TOPIC_CONN, IMEI_A))


def test_mqtt_service_publishes_raw_and_retained_conn():
    service = MQTTService(MQTT_CONFIG, IMEI_A)
    sent = []
    service.publish = lambda topic, value, retain=False: sent.append((topic, value, retain))
    service.raw_frame("tx", "$POLL", 1.0)
    service.conn_state("connected", 2.0, "203.0.113.9")
    assert sent[0][0].endswith(f"/{IMEI_A}/raw") and json.loads(sent[0][1])["text"] == "$POLL"
    assert sent[1][0].endswith(f"/{IMEI_A}/conn") and sent[1][2] is True


def x_frame(n=40):
    body = bytes(i % 256 for i in range(n - 3))
    return b"X" + n.to_bytes(2, "big") + body


def test_protocol_x_report_is_acked_logged_and_keeps_the_socket_open():
    frames = []

    def on_raw(direction, text, at):
        frames.append((direction, text))

    pub.subscribe(on_raw, imei_topic(TOPIC_RAW_FRAME, IMEI_A))
    service = SilenceServerService(server_config(), IMEI_A)
    vehicle, server_side = socket.socketpair()
    try:
        threading.Thread(target=service.handle_client, args=(server_side,), daemon=True).start()
        vehicle.sendall(login_frame(IMEI_A))
        assert read_for(vehicle, 0.5) == b"\x06"
        vehicle.sendall(x_frame(414))
        assert read_for(vehicle, 0.8) == b"\x06"          # ACKed, not dropped
        service.commandService.command_received("S04_POLL", "")
        assert b"$POLL\r\n" in read_for(vehicle, 1.0)     # connection still up
        assert any(d == "rx" and t.startswith("X[414 bytes] 58019e") for d, t in frames)
    finally:
        vehicle.close()
        service.stop()
        pub.unsubscribe(on_raw, imei_topic(TOPIC_RAW_FRAME, IMEI_A))


def test_error_reason_after_reply_is_kept_and_socket_stays_open():
    frames = []

    def on_raw(direction, text, at):
        frames.append((direction, text))

    pub.subscribe(on_raw, imei_topic(TOPIC_RAW_FRAME, IMEI_A))
    service = SilenceServerService(server_config(), IMEI_A)
    vehicle, server_side = socket.socketpair()
    try:
        threading.Thread(target=service.handle_client, args=(server_side,), daemon=True).start()
        vehicle.sendall(login_frame(IMEI_A))
        assert read_for(vehicle, 0.5) == b"\x06"
        vehicle.sendall(b"$FIND,ER\r\n")
        read_for(vehicle, 0.5)
        vehicle.sendall(b"\r\n,UN\r\n")                  # arrives on its own
        read_for(vehicle, 0.5)
        service.commandService.command_received("S04_POLL", "")
        assert b"$POLL\r\n" in read_for(vehicle, 1.0)     # connection still up
        rx = [t for d, t in frames if d == "rx"]
        assert "$FIND,ER" in rx and ",UN" in rx
    finally:
        vehicle.close()
        service.stop()
        pub.unsubscribe(on_raw, imei_topic(TOPIC_RAW_FRAME, IMEI_A))
