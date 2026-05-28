import json
import os
import paho.mqtt.client as mqtt
import ssl
import threading
import time
import random
import tkinter as tk
from tkinter import ttk, scrolledtext
from datetime import datetime


def load_env_file(path=".env"):
    """Load simple KEY=VALUE pairs without requiring python-dotenv."""
    if not os.path.exists(path):
        return
    try:
        with open(path, "r") as env_file:
            for raw_line in env_file:
                line = raw_line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                key, value = line.split("=", 1)
                key = key.strip()
                value = value.strip().strip('"').strip("'")
                os.environ.setdefault(key, value)
    except Exception as e:
        print(f"[WARNING] Failed to load {path}: {e}")


load_env_file()


def get_env_bool(key, default=False):
    value = os.getenv(key)
    if value is None:
        return default
    return value.strip().lower() in ("1", "true", "yes", "on")


# ── MySQL driver ──────────────────────────────────────────────────────────────
try:
    import mysql.connector
    from mysql.connector import Error as MySQLError
    MYSQL_AVAILABLE = True
except ImportError:
    MYSQL_AVAILABLE = False
    print("[WARNING] mysql-connector-python not installed. "
          "Planned downtime checks will be disabled.\n"
          "Install with: pip install mysql-connector-python")


# ─────────────────────────────────────────────────────────────────────────────
# Status Code Map
# ─────────────────────────────────────────────────────────────────────────────

STATUS_CODES = {
    "productive": 1,
    "unplanned":  0,
    "idle":       2,
}


# ─────────────────────────────────────────────────────────────────────────────
# Planned Downtime Checker
# ─────────────────────────────────────────────────────────────────────────────

class PlannedDowntimeChecker:
    """
    Checks MySQL `preplanned_downtime` table before every publish.

    Table structure (confirmed from DB screenshot):
        id, tenant_id, workcenter_id, shift_id, duration,
        reason_id, description,
        date        DATE        — e.g.  2026-05-08
        `from`      VARCHAR(45) — e.g. '11:00'  (HH:MM stored as string)
        `to`        VARCHAR(45) — e.g. '11:30'
        is_deleted  TINYINT     —  0 = active,  1 = soft-deleted

    Design decisions:
        * Thread-safe via threading.Lock.
        * Per-workcenter result cached for `cache_ttl_seconds` so the DB
          is hit at most once per publish cycle per workcenter.
        * Overnight windows (e.g. 23:30 -> 00:30) handled correctly for shift 2.
        * Any DB error returns False — publishing is NEVER blocked by DB outage.
    """

    def __init__(self, host, database, user, password,
                 port=3306, cache_ttl_seconds=60):
        self.db_config = {
            "host":               host,
            "database":           database,
            "user":               user,
            "password":           password,
            "port":               port,
            "connection_timeout": 5,
        }
        self.cache_ttl = cache_ttl_seconds
        self._cache = {}       # workcenter_id -> (fetched_at_epoch, bool)
        self._lock = threading.Lock()
        self._connection = None

    # -- Connection -----------------------------------------------------------

    def _get_connection(self):
        try:
            if self._connection and self._connection.is_connected():
                return self._connection
            print("[PlannedDowntimeChecker] Connecting to MySQL...")
            self._connection = mysql.connector.connect(**self.db_config)
            print("[PlannedDowntimeChecker] Connected to MySQL successfully.")
            return self._connection
        except MySQLError as e:
            print(f"[PlannedDowntimeChecker] DB connection failed: {e}")
            return None

    # -- Public API -----------------------------------------------------------

    def is_planned_downtime(self, workcenter_id):
        """
        Returns True if RIGHT NOW falls inside an active planned downtime
        window for the given workcenter. Returns False on any error.
        """
        with self._lock:
            now_epoch = time.time()
            if workcenter_id in self._cache:
                fetched_at, cached_result = self._cache[workcenter_id]
                if now_epoch - fetched_at < self.cache_ttl:
                    return cached_result
            result = self._query_db(workcenter_id)
            self._cache[workcenter_id] = (now_epoch, result)
            return result

    def invalidate_cache(self, workcenter_id=None):
        """Force a fresh DB hit on next check."""
        with self._lock:
            if workcenter_id is not None:
                self._cache.pop(workcenter_id, None)
            else:
                self._cache.clear()
        print(f"[PlannedDowntimeChecker] Cache invalidated "
              f"(WC: {workcenter_id if workcenter_id else 'ALL'}).")

    def close(self):
        try:
            if self._connection and self._connection.is_connected():
                self._connection.close()
                print("[PlannedDowntimeChecker] MySQL connection closed.")
        except Exception:
            pass

    # -- Internal Query -------------------------------------------------------

    def _query_db(self, workcenter_id):
        """
        Handles both normal windows (11:00->11:30) and overnight windows
        (23:30->00:30) so shift-2 planned downtimes crossing midnight work.
        """
        query = """
            SELECT 1
            FROM preplanned_downtime
            WHERE workcenter_id = %s
              AND is_deleted     = 0
              AND (
                    -- Normal window: from < to (e.g. 11:00 -> 11:30)
                    (
                      `date` = CURDATE()
                      AND STR_TO_DATE(`from`, '%%H:%%i')
                            <= STR_TO_DATE(`to`, '%%H:%%i')
                      AND TIME(NOW())
                            BETWEEN STR_TO_DATE(`from`, '%%H:%%i')
                                AND STR_TO_DATE(`to`,   '%%H:%%i')
                    )
                    OR
                    -- Overnight: row booked yesterday, we are past midnight
                    (
                      `date` = DATE_SUB(CURDATE(), INTERVAL 1 DAY)
                      AND STR_TO_DATE(`from`, '%%H:%%i')
                            > STR_TO_DATE(`to`, '%%H:%%i')
                      AND TIME(NOW()) <= STR_TO_DATE(`to`, '%%H:%%i')
                    )
                    OR
                    -- Overnight: still on booking day, past from time
                    (
                      `date` = CURDATE()
                      AND STR_TO_DATE(`from`, '%%H:%%i')
                            > STR_TO_DATE(`to`, '%%H:%%i')
                      AND TIME(NOW()) >= STR_TO_DATE(`from`, '%%H:%%i')
                    )
                  )
            LIMIT 1
        """
        try:
            conn = self._get_connection()
            if conn is None:
                return False
            cursor = conn.cursor()
            cursor.execute(query, (workcenter_id,))
            row = cursor.fetchone()
            cursor.close()
            if row is not None:
                print(f"[PlannedDowntimeChecker] "
                      f"WC {workcenter_id} - active planned downtime found.")
            return row is not None
        except MySQLError as e:
            print(
                f"[PlannedDowntimeChecker] Query error for WC {workcenter_id}: {e}")
            self._connection = None
            return False


# ─────────────────────────────────────────────────────────────────────────────
# Automated Shift Simulator
# ─────────────────────────────────────────────────────────────────────────────

class AutomatedShiftSimulator:
    def __init__(self, workcenter_id, workcenter_name, mqtt_topic,
                 station_type="slicing", downtime_checker=None):

        self.workcenter_id = workcenter_id
        self.workcenter_name = workcenter_name
        self.mqtt_topic = mqtt_topic
        self.station_type = station_type
        self.downtime_checker = downtime_checker

        # MQTT Configuration
        self.mqtt_broker = os.getenv("MQTT_BROKER")
        self.use_ssl = get_env_bool("MQTT_USE_SSL", False)
        self.mqtt_port = int(
            os.getenv("MQTT_PORT", 1883))

        # Certificate paths
        self.certificates_path = os.getenv("CERT_PATH", "")
        self.client_certificate = os.getenv(
            "MQTT_CLIENT_CERT",
            os.path.join(self.certificates_path, "457c1c_deviceCert.crt")
        )
        self.client_key = os.getenv(
            "MQTT_CLIENT_KEY",
            os.path.join(self.certificates_path, "457c1c_private.key")
        )
        self.ca_certificate = os.getenv(
            "MQTT_CA_CERT",
            os.path.join(self.certificates_path, "AmazonRootCA1.pem")
        )

        # MQTT Authentication
        self.mqtt_user = os.getenv("MQTT_USERNAME")
        self.mqtt_password = os.getenv("MQTT_PASSWORD")

        # Cycle counter (unique file per workcenter)
        self.cycle_file = f"cycle_counter_{self.workcenter_id}.txt"

        # MQTT client state
        self.mqtt_client = None
        self.is_connected = False
        self.ssl_ready = not self.use_ssl

        self.is_publishing = False
        self._stop_event = threading.Event()
        self._publish_thread = None
        self._publish_lock = threading.Lock()

        # Deduplication guard
        self._last_published_minute = None
        self._send_lock = threading.Lock()

        # Enabled flag — controlled by GUI checkbox
        self.enabled = True

        # ── Shift configurations ───────────────────────────────────────────
        # All minute budgets must sum to total_minutes (480).
        #
        # idle      — shift warm-up / planned breaks / wind-down
        # productive — active machine output (cycle counter increments here)
        # unplanned  — unexpected stoppage (all sensors zeroed)
        self.shifts = {
            1: {
                "start_time":          "06:00",
                "end_time":            "14:00",
                "total_minutes":        480,
                "productive_minutes":   300,
                "unplanned_minutes":     80,
                "idle_minutes":         100,
            },
            2: {
                "start_time":          "14:00",
                "end_time":            "22:00",
                "total_minutes":        480,
                "productive_minutes":   320,
                "unplanned_minutes":     60,
                "idle_minutes":         100,
            },
            3: {
                "start_time":          "22:00",
                "end_time":            "06:00",
                "total_minutes":        480,
                "productive_minutes":   260,
                "unplanned_minutes":    110,
                "idle_minutes":         110,
            },
        }

        self.current_shift = None
        self.shift_schedule = []
        self.current_minute_index = 0

        self.load_cycle_counter()
        self.setup_mqtt()

        print(f"[{self.workcenter_name}] Automated Shift Simulator initialized")

    # ─────────────────────────────────────────────
    # Cycle Counter
    # ─────────────────────────────────────────────

    def load_cycle_counter(self):
        try:
            if os.path.exists(self.cycle_file):
                with open(self.cycle_file, 'r') as f:
                    self.cycle_counter = int(f.read().strip())
            else:
                self.cycle_counter = 0
        except Exception:
            self.cycle_counter = 0

    def save_cycle_counter(self):
        try:
            with open(self.cycle_file, 'w') as f:
                f.write(str(self.cycle_counter))
        except Exception as e:
            print(f"Error saving cycle counter: {e}")

    # ─────────────────────────────────────────────
    # MQTT Setup & Callbacks
    # ─────────────────────────────────────────────

    def setup_mqtt(self):
        unique_id = f"sim_{self.workcenter_id}_{int(time.time())}"
        self.mqtt_client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                                       client_id=unique_id)
        self.mqtt_client.on_log = self.on_mqtt_log

        if self.mqtt_user and self.mqtt_password:
            self.mqtt_client.username_pw_set(
                self.mqtt_user, self.mqtt_password)

        if self.use_ssl:
            context = ssl.create_default_context(ssl.Purpose.SERVER_AUTH)
            context.check_hostname = False
            context.verify_mode = ssl.CERT_REQUIRED
            try:
                if (os.path.exists(self.ca_certificate) and
                        os.path.exists(self.client_certificate) and
                        os.path.exists(self.client_key)):
                    context.load_verify_locations(self.ca_certificate)
                    context.load_cert_chain(
                        self.client_certificate, self.client_key)
                    self.mqtt_client.tls_set_context(context)
                    self.ssl_ready = True
                else:
                    missing = [
                        path for path in (
                            self.ca_certificate,
                            self.client_certificate,
                            self.client_key,
                        )
                        if not os.path.exists(path)
                    ]
                    print(f"[{self.workcenter_name}] SSL certs not found: "
                          f"{', '.join(missing)}")
            except Exception as e:
                print(f"Error setting up SSL: {e}")

        self.mqtt_client.on_connect = self.on_connect
        self.mqtt_client.on_disconnect = self.on_disconnect
        self.mqtt_client.on_publish = self.on_publish

    def on_connect(self, client, userdata, flags, reason_code, properties):
        if reason_code == 0:
            self.is_connected = True
            print(f"[{self.workcenter_name}] Connected to MQTT broker")
            self.start_automated_publishing()
        else:
            print(
                f"[{self.workcenter_name}] Failed to connect. Reason: {reason_code}")

    def on_disconnect(self, client, userdata, disconnect_flags, reason_code, properties):
        self.is_connected = False
        print(f"[{self.workcenter_name}] Disconnected (reason: {reason_code})")
        self._stop_event.set()

    def on_publish(self, client, userdata, mid, reason_code, properties):
        print(f"[{self.workcenter_name}] Data published successfully")

    def on_mqtt_log(self, client, userdata, level, buf):
        print(f"[{self.workcenter_name}] MQTT Debug: {buf}")

    def connect_mqtt(self):
        try:
            if not self.mqtt_broker:
                print(f"[{self.workcenter_name}] MQTT_BROKER is not configured.")
                return

            if self.use_ssl and not self.ssl_ready:
                print(f"[{self.workcenter_name}] MQTT SSL is enabled, but "
                      "SSL setup is not ready. Skipping connect.")
                return

            print(f"[{self.workcenter_name}] Connecting to MQTT broker "
                  f"{self.mqtt_broker}:{self.mqtt_port} "
                  f"(ssl={self.use_ssl})...")
            self.mqtt_client.connect(self.mqtt_broker, self.mqtt_port, 60)
            self.mqtt_client.loop_start()
        except Exception as e:
            print(f"[{self.workcenter_name}] Error connecting to MQTT: {e}")

    def disconnect_mqtt(self):
        self._stop_event.set()
        self.is_publishing = False
        if self.mqtt_client:
            self.mqtt_client.disconnect()
            self.mqtt_client.loop_stop()
        self.is_connected = False
        print(f"[{self.workcenter_name}] MQTT disconnected.")

    # ─────────────────────────────────────────────
    # Shift Logic
    # ─────────────────────────────────────────────

    def get_current_shift(self):
        t = datetime.now().strftime("%H:%M")
        if "06:00" <= t < "14:00":
            return 1
        elif "14:00" <= t < "22:00":
            return 2
        else:
            return 3

    def generate_shift_schedule(self, shift_num):
        """
        Builds a per-minute list for the entire shift.

        Modes:
            productive - active machine output
            idle       - machine on but not producing
            unplanned  - unexpected stoppage
        """
        cfg = self.shifts[shift_num]
        total = cfg["total_minutes"]
        productive = cfg["productive_minutes"]
        unplanned = cfg["unplanned_minutes"]
        idle = cfg["idle_minutes"]

        if productive + unplanned + idle != total:
            print(
                f"[{self.workcenter_name}] WARNING: Shift {shift_num} "
                f"minute budget does not equal {total}."
            )

        schedule = ["productive"] * total

        def place_blocks(mode, minutes, min_period, max_period):
            remaining = minutes
            while remaining > 0:
                period = min(random.randint(min_period, max_period), remaining)
                placed = False
                for _ in range(100):
                    start = random.randint(0, total - period)
                    if all(schedule[i] == "productive"
                           for i in range(start, start + period)):
                        for i in range(start, start + period):
                            schedule[i] = mode
                        placed = True
                        break
                if not placed:
                    free_indexes = [
                        i for i, value in enumerate(schedule)
                        if value == "productive"
                    ]
                    for i in random.sample(free_indexes, min(period, len(free_indexes))):
                        schedule[i] = mode
                remaining -= period

        place_blocks("idle", idle, 5, 20)
        place_blocks("unplanned", unplanned, 5, 30)

        counts = {m: schedule.count(m) for m in STATUS_CODES}
        print(
            f"[{self.workcenter_name}] Shift {shift_num} schedule -> "
            f"productive:{counts['productive']}  unplanned:{counts['unplanned']}  "
            f"idle:{counts['idle']}  (total:{len(schedule)} min)"
        )
        return schedule

    def initialize_shift_schedule(self):
        self.current_shift = self.get_current_shift()
        self.shift_schedule = self.generate_shift_schedule(self.current_shift)
        self.current_minute_index = 0

    def check_shift_change(self):
        new_shift = self.get_current_shift()
        if new_shift != self.current_shift:
            print(
                f"[{self.workcenter_name}] Shift changed: {self.current_shift} -> {new_shift}")
            self.current_shift = new_shift
            self.shift_schedule = self.generate_shift_schedule(
                self.current_shift)
            self.current_minute_index = 0

    # ─────────────────────────────────────────────
    # Data Payload — all five modes
    # ─────────────────────────────────────────────

    def create_data_payload(self, mode):
        """
        Builds the MQTT JSON payload for the given mode.

        Sensor value strategy per mode:
            productive  — real operational values (random within full range)
            idle        — standby values (very low but non-zero, machine on)
            unplanned   — all sensor fields zeroed (machine stopped)

        Cycle counter increments ONLY on productive.
        Feed Rate = 1 only on productive; 0 for all other modes.
        """
        status_code = STATUS_CODES[mode]
        is_active = (mode == "productive")
        is_idle = (mode == "idle")

        feed_rate = 1 if is_active else 0
        if is_active:
            self.cycle_counter += feed_rate
            self.save_cycle_counter()

        # Base payload — identical structure across all modes
        data = {
            "status":          status_code,
            "workcenter_name": self.workcenter_name,
            "Workcenter_id":   self.workcenter_id,
            "mode":            mode,
            "SKU":             2,
            "Feed Rate":       feed_rate,
            "no_of_cycle":     round(self.cycle_counter, 2),
            "createdAt":       datetime.now().strftime("%Y-%m-%d %H:%M:00"),
        }

        # ── Station-specific sensor fields ────────────────────────────────

        if self.station_type == "slicing":
            if is_active:
                data["Slice Thickness"] = random.randint(1, 50)
            else:
                data["Slice Thickness"] = 0

        elif self.station_type == "fryer":
            if is_active:
                data["oil_temperature"] = random.randint(
                    160, 200)  # full fry temp
                data["oil_level"] = random.randint(70, 100)
                data["frying_time"] = random.randint(120, 300)
            elif is_idle:
                data["oil_temperature"] = random.randint(
                    80, 120)   # warm standby
                data["oil_level"] = random.randint(60, 80)
                data["frying_time"] = 0
            else:                                                    # unplanned
                data["oil_temperature"] = 0
                data["oil_level"] = 0
                data["frying_time"] = 0

        elif self.station_type == "bubble_washing":
            if is_active:
                data["Water Temperature"] = random.randint(50, 80)
            elif is_idle:
                data["Water Temperature"] = random.randint(20, 35)  # ambient
            else:
                data["Water Temperature"] = 0

        elif self.station_type == "deoiling":
            if is_active:
                data["Deoiling Time"] = random.randint(30, 90)
                data["Deoiling Temperature"] = random.randint(30, 50)
            elif is_idle:
                data["Deoiling Time"] = 0
                data["Deoiling Temperature"] = random.randint(
                    20, 28)  # ambient
            else:
                data["Deoiling Time"] = 0
                data["Deoiling Temperature"] = 0

        elif self.station_type == "sorter":
            if is_active:
                data["Size Sorting Criteria"] = random.randint(1, 10)
                data["Shape Sorting Criteria"] = random.randint(1, 10)
            else:
                data["Size Sorting Criteria"] = 0
                data["Shape Sorting Criteria"] = 0

        elif self.station_type == "seasoning":
            if is_active:
                data["Seasoning Type"] = random.randint(1, 100)
                data["Seasoning Dispensing Rate"] = random.randint(50, 100)
                data["Seasoning Coverage"] = random.randint(1, 10)
            else:
                data["Seasoning Type"] = 0
                data["Seasoning Dispensing Rate"] = 0
                data["Seasoning Coverage"] = 0

        elif self.station_type == "weigher":
            if is_active:
                data["Set Weight"] = random.randint(10, 100)
            else:
                data["Set Weight"] = 0

        elif self.station_type == "monitoring":
            if is_active:
                data["temperature"] = round(random.uniform(40.0, 80.0), 2)
                data["pressure"] = round(random.uniform(4.0, 10.0), 2)
                data["power"] = round(random.uniform(200.0, 500.0), 2)
                data["vibration"] = round(random.uniform(1.0, 5.0), 2)
                data["speed"] = random.randint(500, 1000)
            elif is_idle:
                # Machine on, no load — low but non-zero readings
                data["temperature"] = round(random.uniform(20.0, 30.0), 2)
                data["pressure"] = round(random.uniform(0.1, 0.5), 2)
                data["power"] = round(random.uniform(5.0, 20.0), 2)
                data["vibration"] = 0.0
                data["speed"] = 0
            else:                                                    # unplanned
                data["temperature"] = 0
                data["pressure"] = 0
                data["power"] = 0
                data["vibration"] = 0
                data["speed"] = 0

        elif self.station_type == "power_system":
            if is_active:
                data["power"] = round(random.uniform(50.0, 100.0), 2)
                data["power_factor"] = round(random.uniform(0.7, 1.0), 2)
            elif is_idle:
                data["power"] = round(random.uniform(
                    5.0, 15.0), 2)  # standby draw
                data["power_factor"] = round(random.uniform(0.4, 0.6), 2)
            else:
                data["power"] = 0
                data["power_factor"] = 0

        elif self.station_type == "quality_test":
            if is_active:
                data["power"] = round(random.uniform(20.0, 50.0), 2)
                data["energy_consumption"] = round(
                    random.uniform(2000.0, 5000.0), 2)
            elif is_idle:
                data["power"] = round(random.uniform(2.0, 8.0), 2)
                data["energy_consumption"] = round(
                    random.uniform(100.0, 500.0), 2)
            else:
                data["power"] = 0
                data["energy_consumption"] = 0

        # bagger: no sensor spec defined yet — add fields here when confirmed

        return data

    # ─────────────────────────────────────────────
    # Publishing
    # ─────────────────────────────────────────────

    def send_single_data(self):
        current_minute_stamp = datetime.now().strftime("%Y-%m-%d %H:%M")

        # Deduplication guard
        with self._send_lock:
            if self._last_published_minute == current_minute_stamp:
                print(f"[{self.workcenter_name}] "
                      f"Duplicate publish blocked for {current_minute_stamp}")
                return
            self._last_published_minute = current_minute_stamp

        if not self.is_connected:
            print(f"[{self.workcenter_name}] Not connected — skipping publish")
            return

        if not self.enabled:
            print(f"[{self.workcenter_name}] Workcenter disabled — skipping publish")
            return

        self.check_shift_change()

        if self.current_minute_index >= len(self.shift_schedule):
            self.current_minute_index = 0

        # Determine mode from generated schedule
        current_mode = self.shift_schedule[self.current_minute_index]

        # ── Pre-planned downtime override ─────────────────────────────────
        # Query the DB. If a booked planned downtime window is active right
        # now, force mode -> 'unplanned' so the frontend timeline correctly
        # shows planned downtime instead of whatever the schedule generated.
        if self.downtime_checker is not None and MYSQL_AVAILABLE:
            in_planned_window = self.downtime_checker.is_planned_downtime(
                self.workcenter_id
            )
            if in_planned_window:
                if current_mode != "unplanned":
                    print(
                        f"[{self.workcenter_name}] "
                        f"WARNING: Pre-planned downtime active — "
                        f"overriding '{current_mode}' -> 'unplanned' "
                        f"@ {current_minute_stamp}"
                    )
                current_mode = "unplanned"

        # Build and publish payload
        try:
            data = self.create_data_payload(current_mode)
            json_data = json.dumps(data)
            result = self.mqtt_client.publish(self.mqtt_topic, json_data)

            if result.rc == mqtt.MQTT_ERR_SUCCESS:
                print(
                    f"[{self.workcenter_name}] "
                    f"[{datetime.now().strftime('%H:%M:%S')}] "
                    f"Shift {self.current_shift} | "
                    f"{current_mode.upper()} | "
                    f"Cycle: {int(round(self.cycle_counter))} | "
                    f"Sent: {json_data}"
                )
            else:
                print(f"[{self.workcenter_name}] "
                      f"Failed to publish. MQTT error code: {result.rc}")

        except Exception as e:
            print(f"[{self.workcenter_name}] Error sending data: {e}")
        finally:
            self.current_minute_index = (
                (self.current_minute_index + 1) % len(self.shift_schedule)
            )

    def start_automated_publishing(self):
        with self._publish_lock:
            if self._publish_thread is not None and self._publish_thread.is_alive():
                print(
                    f"[{self.workcenter_name}] Publishing thread already running.")
                return

            print(
                f"[{self.workcenter_name}] Starting automated publishing (interval: 60 s)")
            self.initialize_shift_schedule()

            self._stop_event.clear()
            self.is_publishing = True

            self._publish_thread = threading.Thread(
                target=self._publish_loop,
                name=f"PublishLoop-{self.workcenter_id}",
                daemon=True
            )
            self._publish_thread.start()
            print(f"[{self.workcenter_name}] Publish thread started.")

    def _publish_loop(self):
        print(f"[{self.workcenter_name}] Publish loop running...")
        while not self._stop_event.is_set() and self.is_connected:
            if self.enabled:
                self.send_single_data()
            else:
                print(f"[{self.workcenter_name}] Skipping — workcenter disabled.")
            for _ in range(60):
                if self._stop_event.is_set():
                    break
                time.sleep(1)
        self.is_publishing = False
        print(f"[{self.workcenter_name}] Publish loop stopped.")

    # ─────────────────────────────────────────────
    # Main Entry
    # ─────────────────────────────────────────────

    def run(self):
        try:
            self.connect_mqtt()
            while not self._stop_event.is_set():
                if not self.is_connected:
                    print(
                        f"[{self.workcenter_name}] Not connected — attempting reconnect...")
                    try:
                        self.mqtt_client.loop_stop()
                        self.setup_mqtt()
                        self.connect_mqtt()
                    except Exception as e:
                        print(
                            f"[{self.workcenter_name}] Reconnection failed: {e}")
                        time.sleep(30)
                time.sleep(10)
        except KeyboardInterrupt:
            pass
        finally:
            self._stop_event.set()
            self.is_publishing = False
            if self._publish_thread and self._publish_thread.is_alive():
                self._publish_thread.join(timeout=5)
            if self.mqtt_client:
                self.mqtt_client.disconnect()
                self.mqtt_client.loop_stop()
            print(f"[{self.workcenter_name}] Simulator stopped cleanly.")


# ─────────────────────────────────────────────────────────────────────────────
# Tkinter GUI Controller
# ─────────────────────────────────────────────────────────────────────────────

class SimulatorGUI:
    BG_DARK = "#101522"
    BG_PANEL = "#151b2b"
    BG_CARD = "#1c2333"
    BG_CARD_HOVER = "#232c40"
    BG_INPUT = "#0c111d"
    ACCENT = "#38bdf8"
    ACCENT_DARK = "#0284c7"
    GREEN = "#22c55e"
    RED = "#ef4444"
    ORANGE = "#f59e0b"
    TEXT_PRIMARY = "#f8fafc"
    TEXT_MUTED = "#94a3b8"
    BORDER = "#2f3a52"

    def __init__(self, root, configs):
        self.root = root
        self.configs = configs
        self.simulators = {}
        self.sim_threads = {}
        self.check_vars = {}
        self.status_labels = {}
        self.card_frames = {}
        self.selected_count_label = None
        self.running = False
        self.select_all_var = tk.BooleanVar(value=False)

        self._build_ui()
        self.root.protocol("WM_DELETE_WINDOW", self._on_close)

    # ── UI Construction ──────────────────────────────────────────────────────

    def _build_ui(self):
        self.root.title("ARETE Workcenter Simulator")
        self.root.configure(bg=self.BG_DARK)
        self.root.geometry("980x780")
        self.root.minsize(820, 640)

        style = ttk.Style()
        style.theme_use("clam")
        style.configure(
            "Vertical.TScrollbar",
            background=self.BG_CARD,
            troughcolor=self.BG_PANEL,
            bordercolor=self.BG_PANEL,
            arrowcolor=self.TEXT_MUTED,
            relief="flat",
        )

        # Header
        hdr = tk.Frame(self.root, bg=self.BG_DARK)
        hdr.pack(fill="x", padx=24, pady=(20, 12))

        title_group = tk.Frame(hdr, bg=self.BG_DARK)
        title_group.pack(side="left", fill="x", expand=True)

        tk.Label(title_group, text="ARETE Workcenter Simulator",
                 font=("Segoe UI", 20, "bold"),
                 fg=self.TEXT_PRIMARY, bg=self.BG_DARK).pack(anchor="w")
        tk.Label(title_group, text="MQTT production-line data simulator",
                 font=("Segoe UI", 10),
                 fg=self.TEXT_MUTED, bg=self.BG_DARK).pack(anchor="w", pady=(4, 0))

        self.global_status = tk.Label(hdr, text="Stopped",
                                      font=("Segoe UI", 10, "bold"),
                                      fg=self.TEXT_PRIMARY, bg=self.RED,
                                      padx=14, pady=6)
        self.global_status.pack(side="right", padx=(12, 0))

        # Select All checkbox
        self.select_all_cb = tk.Checkbutton(
            hdr, text="Select All",
            variable=self.select_all_var,
            font=("Segoe UI", 10),
            fg=self.TEXT_PRIMARY, bg=self.BG_DARK,
            activebackground=self.BG_DARK,
            activeforeground=self.TEXT_PRIMARY,
            selectcolor=self.BG_PANEL,
            relief="flat", bd=0,
            command=self._toggle_select_all
        )
        self.select_all_cb.pack(side="right", padx=(12, 0))

        stats = tk.Frame(self.root, bg=self.BG_DARK)
        stats.pack(fill="x", padx=24, pady=(0, 14))

        self.selected_count_label = self._build_stat(
            stats, "Selected", f"0 / {len(self.configs)}")
        self._build_stat(stats, "Workcenters", str(len(self.configs)))
        self._build_stat(stats, "Publish interval", "60 sec")

        tk.Frame(self.root, bg=self.BORDER, height=1).pack(
            fill="x", padx=24, pady=(0, 14))

        # Footer (buttons + log) — fixed at the bottom
        footer = tk.Frame(self.root, bg=self.BG_DARK)
        footer.pack(side="bottom", fill="x")

        tk.Frame(footer, bg=self.BORDER, height=1).pack(
            fill="x", padx=24, pady=(12, 16))

        btn_row = tk.Frame(footer, bg=self.BG_DARK)
        btn_row.pack(padx=24, pady=(0, 12), fill="x")

        self.start_btn = tk.Button(
            btn_row, text="Start Simulation",
            font=("Segoe UI", 11, "bold"),
            bg=self.GREEN, fg="#052e16", relief="flat",
            padx=22, pady=11, cursor="hand2",
            activebackground="#16a34a", activeforeground="#052e16",
            disabledforeground="#166534",
            command=self._start
        )
        self.start_btn.pack(side="left", padx=(0, 12))

        self.stop_btn = tk.Button(
            btn_row, text="Stop Simulation",
            font=("Segoe UI", 11, "bold"),
            bg=self.RED, fg="#450a0a", relief="flat",
            padx=22, pady=11, cursor="hand2",
            activebackground="#dc2626", activeforeground="#450a0a",
            disabledforeground="#7f1d1d",
            state="disabled",
            command=self._stop
        )
        self.stop_btn.pack(side="left")

        log_hdr = tk.Frame(footer, bg=self.BG_DARK)
        log_hdr.pack(fill="x", padx=24, pady=(2, 6))
        tk.Label(log_hdr, text="Console Log",
                 font=("Segoe UI", 10, "bold"),
                 fg=self.TEXT_MUTED, bg=self.BG_DARK).pack(side="left")

        self.log_box = scrolledtext.ScrolledText(
            footer, height=8, width=68,
            bg=self.BG_INPUT, fg="#dbeafe",
            font=("Consolas", 10),
            relief="flat", bd=0,
            insertbackground=self.TEXT_PRIMARY,
            state="disabled"
        )
        self.log_box.pack(padx=24, pady=(0, 18), fill="x")

        # Scrollable workcenter cards
        content = tk.Frame(self.root, bg=self.BG_DARK)
        content.pack(fill="both", expand=True, padx=24)

        tk.Label(content, text="Select workcenters to simulate:",
                 font=("Segoe UI", 11, "bold"), fg=self.TEXT_PRIMARY,
                 bg=self.BG_DARK).pack(anchor="w", pady=(0, 8))

        canvas = tk.Canvas(content, bg=self.BG_DARK,
                           highlightthickness=0, bd=0)
        scrollbar = ttk.Scrollbar(
            content, orient="vertical", command=canvas.yview)
        scrollable_frame = tk.Frame(canvas, bg=self.BG_DARK)

        scrollable_frame.bind(
            "<Configure>",
            lambda e: canvas.configure(scrollregion=canvas.bbox("all"))
        )

        canvas_window = canvas.create_window(
            (0, 0), window=scrollable_frame, anchor="nw")

        def _on_canvas_configure(event):
            canvas.itemconfig(canvas_window, width=event.width)
        canvas.bind("<Configure>", _on_canvas_configure)

        canvas.configure(yscrollcommand=scrollbar.set)
        canvas.pack(side="left", fill="both", expand=True)
        scrollbar.pack(side="right", fill="y")

        def _on_mousewheel(event):
            canvas.yview_scroll(int(-1 * (event.delta / 120)), "units")
        canvas.bind_all("<MouseWheel>", _on_mousewheel)

        for cfg in self.configs:
            self._build_card(scrollable_frame, cfg)
        self._update_selected_count()

        import sys
        sys.stdout = _TextRedirector(self.log_box, self.root)

    def _build_stat(self, parent, label, value):
        box = tk.Frame(parent, bg=self.BG_PANEL,
                       highlightbackground=self.BORDER,
                       highlightthickness=1)
        box.pack(side="left", padx=(0, 10), ipadx=18, ipady=10)

        tk.Label(box, text=label.upper(),
                 font=("Segoe UI", 8, "bold"),
                 fg=self.TEXT_MUTED, bg=self.BG_PANEL).pack(anchor="w")
        value_label = tk.Label(box, text=value,
                               font=("Segoe UI", 14, "bold"),
                               fg=self.TEXT_PRIMARY, bg=self.BG_PANEL)
        value_label.pack(anchor="w", pady=(2, 0))
        return value_label

    def _build_card(self, parent, cfg):
        wid = cfg["workcenter_id"]
        var = tk.BooleanVar(value=False)
        self.check_vars[wid] = var

        card = tk.Frame(parent, bg=self.BG_CARD,
                        highlightbackground=self.BORDER,
                        highlightthickness=1)
        card.pack(fill="x", pady=5)
        self.card_frames[wid] = card

        inner = tk.Frame(card, bg=self.BG_CARD)
        inner.pack(fill="x", padx=16, pady=14)

        cb = tk.Checkbutton(
            inner, variable=var,
            bg=self.BG_CARD, activebackground=self.BG_CARD,
            selectcolor=self.BG_PANEL,
            fg=self.ACCENT, activeforeground=self.ACCENT,
            relief="flat", bd=0,
            command=lambda w=wid: self._toggle_workcenter(w)
        )
        cb.pack(side="left")

        accent_bar = tk.Frame(inner, bg=self.ACCENT, width=3, height=42)
        accent_bar.pack(side="left", padx=(8, 14), fill="y")

        info = tk.Frame(inner, bg=self.BG_CARD)
        info.pack(side="left", padx=(4, 0))

        tk.Label(info, text=cfg["workcenter_name"],
                 font=("Segoe UI", 11, "bold"),
                 fg=self.TEXT_PRIMARY, bg=self.BG_CARD).pack(anchor="w")

        meta = (f"ID: {wid}  |  "
                f"Topic: {cfg['mqtt_topic']}  |  "
                f"Type: {cfg['station_type']}")
        tk.Label(info, text=meta,
                 font=("Segoe UI", 8),
                 fg=self.TEXT_MUTED, bg=self.BG_CARD).pack(anchor="w")

        status_lbl = tk.Label(inner, text="Idle",
                              font=("Segoe UI", 9, "bold"),
                              fg=self.TEXT_MUTED, bg=self.BG_PANEL,
                              padx=12, pady=5)
        status_lbl.pack(side="right", padx=6)
        self.status_labels[wid] = status_lbl

        def _enter(_event, frame=card):
            frame.configure(bg=self.BG_CARD_HOVER)

        def _leave(_event, frame=card):
            frame.configure(bg=self.BG_CARD)

        card.bind("<Enter>", _enter)
        card.bind("<Leave>", _leave)

    # ── Simulation Control ───────────────────────────────────────────────────

    def _start(self):
        selected = [wid for wid, var in self.check_vars.items() if var.get()]
        if not selected:
            self._log("No workcenters selected. Please check at least one.")
            return

        self.running = True
        self.start_btn.config(state="disabled")
        self.stop_btn.config(state="normal")
        self.global_status.config(text="Running",
                                  fg="#052e16", bg=self.GREEN)
        self._update_selected_count()

        for cfg in self.configs:
            wid = cfg["workcenter_id"]
            if wid not in selected:
                continue

            if wid in self.simulators:
                self.simulators[wid].enabled = True
                self._set_status(wid, "Running", self.GREEN)
                continue

            sim = AutomatedShiftSimulator(
                workcenter_id=cfg["workcenter_id"],
                workcenter_name=cfg["workcenter_name"],
                mqtt_topic=cfg["mqtt_topic"],
                station_type=cfg["station_type"],
                downtime_checker=PLANNED_DOWNTIME_CHECKER
            )
            sim.enabled = True
            self.simulators[wid] = sim

            t = threading.Thread(
                target=sim.run,
                name=f"Sim-{wid}",
                daemon=True
            )
            self.sim_threads[wid] = t
            t.start()
            self._set_status(wid, "Running", self.GREEN)
            self._log(f"Started: {cfg['workcenter_name']} (ID {wid})")

    def _stop(self):
        self.running = False
        self.start_btn.config(state="normal")
        self.stop_btn.config(state="disabled")
        self.global_status.config(text="Stopped",
                                  fg=self.TEXT_PRIMARY, bg=self.RED)
        self._update_selected_count()

        for wid, sim in list(self.simulators.items()):
            sim._stop_event.set()
            sim.is_publishing = False
            if sim.mqtt_client:
                try:
                    sim.mqtt_client.disconnect()
                    sim.mqtt_client.loop_stop()
                except Exception:
                    pass
            sim.is_connected = False
            self._set_status(wid, "Stopped", self.RED)
            self._log(f"Stopped: {sim.workcenter_name}")

        self.simulators.clear()
        self.sim_threads.clear()

    def _toggle_workcenter(self, wid):
        # Update the "Select All" master checkbox state
        all_checked = all(v.get() for v in self.check_vars.values())
        self.select_all_var.set(all_checked)
        self._update_selected_count()

        if wid not in self.simulators:
            return

        enabled = self.check_vars[wid].get()
        self.simulators[wid].enabled = enabled
        name = self.simulators[wid].workcenter_name
        if enabled:
            self._set_status(wid, "Running", self.GREEN)
            self._log(f"Enabled: {name}")
        else:
            self._set_status(wid, "Off", self.ORANGE)
            self._log(f"Disabled: {name}")

    def _toggle_select_all(self):
        state = self.select_all_var.get()
        for wid, var in self.check_vars.items():
            var.set(state)
            self._toggle_workcenter(wid)
        self._update_selected_count()

    # ── Helpers ──────────────────────────────────────────────────────────────

    def _set_status(self, wid, text, color):
        lbl = self.status_labels.get(wid)
        if lbl:
            lbl.config(text=f"{text}", fg=color, bg=self.BG_PANEL)

    def _update_selected_count(self):
        if not self.selected_count_label:
            return
        selected = sum(1 for var in self.check_vars.values() if var.get())
        self.selected_count_label.config(text=f"{selected} / {len(self.configs)}")

    def _log(self, msg):
        ts = datetime.now().strftime("%H:%M:%S")
        self.log_box.config(state="normal")
        self.log_box.insert("end", f"[{ts}] {msg}\n")
        self.log_box.see("end")
        self.log_box.config(state="disabled")

    def _on_close(self):
        if self.running:
            self._stop()
        if PLANNED_DOWNTIME_CHECKER is not None:
            PLANNED_DOWNTIME_CHECKER.close()
        self.root.destroy()


# ─────────────────────────────────────────────────────────────────────────────
# Stdout Redirector -> Tkinter Text widget
# ─────────────────────────────────────────────────────────────────────────────

class _TextRedirector:
    def __init__(self, widget, root):
        self.widget = widget
        self.root = root

    def write(self, text):
        def _insert():
            self.widget.config(state="normal")
            self.widget.insert("end", text)
            self.widget.see("end")
            self.widget.config(state="disabled")
        try:
            self.root.after(0, _insert)
        except Exception:
            pass

    def flush(self):
        pass


# ─────────────────────────────────────────────────────────────────────────────
# Shared planned-downtime checker (one MySQL connection for all simulators)
# ─────────────────────────────────────────────────────────────────────────────

PLANNED_DOWNTIME_CHECKER = None

if MYSQL_AVAILABLE:
    required_db_env = ("DB_HOST", "DB_NAME", "DB_USER",
                       "DB_PASSWORD", "DB_PORT")
    missing_db_env = [key for key in required_db_env if not os.getenv(key)]

    if missing_db_env:
        print("[WARNING] Planned downtime DB checks disabled. "
              f"Missing environment variables: {', '.join(missing_db_env)}")
    else:
        try:
            PLANNED_DOWNTIME_CHECKER = PlannedDowntimeChecker(
                host=os.getenv("DB_HOST"),
                database=os.getenv("DB_NAME"),
                user=os.getenv("DB_USER"),
                password=os.getenv("DB_PASSWORD"),
                port=int(os.getenv("DB_PORT")),
                cache_ttl_seconds=30
            )
        except ValueError:
            print("[WARNING] Planned downtime DB checks disabled. "
                  "DB_PORT must be an integer.")
else:
    print("[WARNING] Planned downtime DB checks disabled (mysql-connector-python missing).")


# ─────────────────────────────────────────────────────────────────────────────
# Workcenter Configs
# ─────────────────────────────────────────────────────────────────────────────

CONFIGS = [
    {
        "workcenter_id": 1626,
        "workcenter_name": "Slicing Station",
        "station_type": "slicing",
        "mqtt_topic": "workcenter/test/1626"
    },
    {
        "workcenter_id": 1700,
        "workcenter_name": "Slicing Station",
        "station_type": "slicing",
        "mqtt_topic": "workcenter/test/1700"
    },
    {
        "workcenter_id": 1701,
        "workcenter_name": "WC-IOT-Monitoring-01",
        "station_type": "monitoring",
        "mqtt_topic": "workcenter/test/1701"
    },
    {
        "workcenter_id": 1688,
        "workcenter_name": "Bubble Washing Station",
        "station_type": "bubble_washing",
        "mqtt_topic": "workcenter/test/1688"
    },
    {
        "workcenter_id": 1620,
        "workcenter_name": "Fryer Station",
        "station_type": "fryer",
        "mqtt_topic": "workcenter/test/1620"
    },
    {
        "workcenter_id": 1621,
        "workcenter_name": "Deoiling Station",
        "station_type": "deoiling",
        "mqtt_topic": "workcenter/test/1621"
    },
    {
        "workcenter_id": 1617,
        "workcenter_name": "Sorter Station",
        "station_type": "sorter",
        "mqtt_topic": "workcenter/test/1617"
    },
    {
        "workcenter_id": 1625,
        "workcenter_name": "Seasoning Station",
        "station_type": "seasoning",
        "mqtt_topic": "workcenter/test/1625"
    },
    {
        "workcenter_id": 1623,
        "workcenter_name": "Weigher_1",
        "station_type": "weigher",
        "mqtt_topic": "workcenter/test/1623"
    },
    {
        "workcenter_id": 1618,
        "workcenter_name": "Weigher_2",
        "station_type": "weigher",
        "mqtt_topic": "workcenter/test/1618"
    },
    {
        "workcenter_id": 1624,
        "workcenter_name": "Bagger_1",
        "station_type": "bagger",
        "mqtt_topic": "workcenter/test/1624"
    },
    {
        "workcenter_id": 1632,
        "workcenter_name": "Bagger_2",
        "station_type": "bagger",
        "mqtt_topic": "workcenter/test/1632"
    },
    {
        "workcenter_id": 1696,
        "workcenter_name": "ARETE_WORKCENTER",
        "station_type": "slicing",
        "mqtt_topic": "workcenter/test/1696"
    },
    {
        "workcenter_id": 1703,
        "workcenter_name": "WC-POWER-SYSTEM-01",
        "station_type": "power_system",
        "mqtt_topic": "workcenter/test/1703"
    },
    {
        "workcenter_id": 1702,
        "workcenter_name": "WC-QUALITY-TEST-01",
        "station_type": "quality_test",
        "mqtt_topic": "workcenter/test/1702"
    },
]


# ─────────────────────────────────────────────────────────────────────────────
# Entry Point
# ─────────────────────────────────────────────────────────────────────────────

def main():
    root = tk.Tk()
    app = SimulatorGUI(root, CONFIGS)
    root.mainloop()


if __name__ == "__main__":
    main()
