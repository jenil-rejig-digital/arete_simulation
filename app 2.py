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

class AutomatedShiftSimulator:
    def __init__(self, workcenter_id, workcenter_name, mqtt_topic, station_type="slicing"):
        # Instance specific configuration
        self.workcenter_id = workcenter_id
        self.workcenter_name = workcenter_name
        self.mqtt_topic = mqtt_topic
        self.station_type = station_type

        # MQTT Configuration - Defaults to Production (AWS)
        self.mqtt_broker = os.getenv("MQTT_BROKER", "27.56.152.119")
        self.use_ssl = os.getenv("MQTT_USE_SSL", "true").lower() == "true"
        self.mqtt_port = int(os.getenv("MQTT_PORT", 8883 if self.use_ssl else 1883))

        # Certificate paths
        self.certificates_path = os.getenv("CERT_PATH", "/home/rejig/Documents/Simulation_Scripts/ARETE/AWS IoT Core MQTT Certificate/")
        self.client_certificate = os.path.join(self.certificates_path, "457c1c_deviceCert.crt")
        self.client_key = os.path.join(self.certificates_path, "457c1c_private.key")
        self.ca_certificate = os.path.join(self.certificates_path, "AmazonRootCA1.pem")

        # SSL Configuration
        # (moved up to determine default port)

        # MQTT Authentication
        self.mqtt_user = os.getenv("MQTT_USERNAME", "RejigDigital")
        self.mqtt_password = os.getenv("MQTT_PASSWORD", "Rejig@123")

        # Cycle counter file (unique per workcenter)
        self.cycle_file = f"cycle_counter_{self.workcenter_id}.txt"

        # MQTT client
        self.mqtt_client = None
        self.is_connected = False

        self.is_publishing = False
        self._stop_event = threading.Event()
        self._publish_thread = None
        self._publish_lock = threading.Lock()

        # FIX: Deduplication guard — tracks the last minute-slot that was published
        self._last_published_minute = None
        self._send_lock = threading.Lock()

        # Enabled flag — controlled by GUI checkbox
        self.enabled = True

        # Shift configurations
        self.shifts = {
            1: {
                "start_time": "06:00",
                "end_time": "14:00",
                "productive_minutes": 340,
                "unplanned_minutes": 140,
                "total_minutes": 480
            },
            2: {
                "start_time": "14:00",
                "end_time": "22:00",
                "productive_minutes": 360,
                "unplanned_minutes": 120,
                "total_minutes": 480
            },
            3: {
                "start_time": "22:00",
                "end_time": "06:00",
                "productive_minutes": 290,
                "unplanned_minutes": 190,
                "total_minutes": 480
            }
        }

        # Current shift data
        self.current_shift = None
        self.shift_schedule = []
        self.current_minute_index = 0

        # Load cycle counter
        self.load_cycle_counter()

        # Setup MQTT
        self.setup_mqtt()

        print(f"[{self.workcenter_name}] Automated Shift Simulator initialized")

    # ─────────────────────────────────────────────
    # Cycle Counter
    # ─────────────────────────────────────────────

    def load_cycle_counter(self):
        """Load cycle counter from file"""
        try:
            if os.path.exists(self.cycle_file):
                with open(self.cycle_file, 'r') as f:
                    self.cycle_counter = int(f.read().strip())
            else:
                self.cycle_counter = 0
        except Exception:
            self.cycle_counter = 0

    def save_cycle_counter(self):
        """Save cycle counter to file"""
        try:
            with open(self.cycle_file, 'w') as f:
                f.write(str(self.cycle_counter))
        except Exception as e:
            print(f"Error saving cycle counter: {e}")

    # ─────────────────────────────────────────────
    # MQTT Setup & Callbacks
    # ─────────────────────────────────────────────

    def setup_mqtt(self):
        """Setup MQTT client with Callback API version 2"""
        unique_id = f"sim_{self.workcenter_id}_{int(time.time())}"
        self.mqtt_client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=unique_id)

        self.mqtt_client.on_log = self.on_mqtt_log

        if self.mqtt_user and self.mqtt_password:
            self.mqtt_client.username_pw_set(self.mqtt_user, self.mqtt_password)

        if self.use_ssl:
            context = ssl.create_default_context(ssl.Purpose.SERVER_AUTH)
            context.check_hostname = False
            context.verify_mode = ssl.CERT_REQUIRED

            try:
                if os.path.exists(self.ca_certificate) and \
                   os.path.exists(self.client_certificate) and \
                   os.path.exists(self.client_key):
                    context.load_verify_locations(self.ca_certificate)
                    context.load_cert_chain(self.client_certificate, self.client_key)
                    self.mqtt_client.tls_set_context(context)
                else:
                    print(f"Skipping SSL configuration: Certificates not found in {self.certificates_path}")
                    self.use_ssl = False
            except Exception as e:
                print(f"Error setting up SSL certificates: {e}")
                self.use_ssl = False

        self.mqtt_client.on_connect    = self.on_connect
        self.mqtt_client.on_disconnect = self.on_disconnect
        self.mqtt_client.on_publish    = self.on_publish

    def on_connect(self, client, userdata, flags, reason_code, properties):
        if reason_code == 0:
            self.is_connected = True
            print(f"[{self.workcenter_name}] Connected to MQTT broker")
            self.start_automated_publishing()
        else:
            print(f"[{self.workcenter_name}] Failed to connect. Reason: {reason_code}")

    def on_disconnect(self, client, userdata, disconnect_flags, reason_code, properties):
        self.is_connected = False
        print(f"[{self.workcenter_name}] Disconnected from MQTT broker (reason: {reason_code})")
        self._stop_event.set()

    def on_publish(self, client, userdata, mid):
        print(f"[{self.workcenter_name}] Data published successfully")

    def on_mqtt_log(self, client, userdata, level, buf):
        print(f"[{self.workcenter_name}] MQTT Debug: {buf}")

    def connect_mqtt(self):
        """Connect to MQTT broker"""
        try:
            print(f"[{self.workcenter_name}] Connecting to MQTT broker...")
            self.mqtt_client.connect(self.mqtt_broker, self.mqtt_port, 60)
            self.mqtt_client.loop_start()
        except Exception as e:
            print(f"[{self.workcenter_name}] Error connecting to MQTT: {e}")

    def disconnect_mqtt(self):
        """Gracefully disconnect MQTT"""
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
        current_time = datetime.now().strftime("%H:%M")
        if "06:00" <= current_time < "14:00":
            return 1
        elif "14:00" <= current_time < "22:00":
            return 2
        else:
            return 3

    def generate_shift_schedule(self, shift_num):
        shift_config   = self.shifts[shift_num]
        total_minutes  = shift_config["total_minutes"]
        unplanned_left = shift_config["unplanned_minutes"]
        min_period     = 5

        schedule = ["productive"] * total_minutes

        while unplanned_left >= min_period:
            max_period    = min(30, unplanned_left)
            period_length = random.randint(min_period, max_period)

            placed   = False
            attempts = 0
            while attempts < 100:
                start_pos = random.randint(0, total_minutes - period_length)
                if all(schedule[i] == "productive" for i in range(start_pos, start_pos + period_length)):
                    for i in range(start_pos, start_pos + period_length):
                        schedule[i] = "unplanned"
                    unplanned_left -= period_length
                    placed = True
                    break
                attempts += 1

            if not placed:
                break

        return schedule

    def initialize_shift_schedule(self):
        self.current_shift        = self.get_current_shift()
        self.shift_schedule       = self.generate_shift_schedule(self.current_shift)
        self.current_minute_index = 0

        productive_count = self.shift_schedule.count("productive")
        unplanned_count  = self.shift_schedule.count("unplanned")
        print(f"[{self.workcenter_name}] Initialized schedule for Shift {self.current_shift}: "
              f"{productive_count} productive, {unplanned_count} unplanned minutes")

    def check_shift_change(self):
        new_shift = self.get_current_shift()
        if new_shift != self.current_shift:
            print(f"[{self.workcenter_name}] Shift changed from {self.current_shift} to {new_shift}")
            self.current_shift        = new_shift
            self.shift_schedule       = self.generate_shift_schedule(self.current_shift)
            self.current_minute_index = 0

    # ─────────────────────────────────────────────
    # Data Payload
    # ─────────────────────────────────────────────

    def create_data_payload(self, mode):
        if mode == "productive":
            feed_rate = 1
            self.cycle_counter += feed_rate
            self.save_cycle_counter()

            data = {
                "status": 1,
                "workcenter_name": self.workcenter_name,
                "Workcenter_id": self.workcenter_id,
                "mode": "productive",
                "SKU": 2,
                "Feed Rate": feed_rate,
                "no_of_cycle": round(self.cycle_counter, 2),
                "createdAt": datetime.now().strftime("%Y-%m-%d %H:%M:00")
            }

            if self.station_type == "slicing":
                data["Slice Thickness"] = random.randint(1, 50)
            elif self.station_type == "fryer":
                data["oil_temperature"] = random.randint(1, 100)
                data["oil_level"] = random.randint(1, 100)
                data["frying_time"] = random.randint(30, 300)
            elif self.station_type == "bubble_washing":
                data["Water Temperature"] = random.randint(40, 80)
            elif self.station_type == "deoiling":
                data["Deoiling Time"] = random.randint(30, 90)
                data["Deoiling Temperature"] = random.randint(20, 50)
            elif self.station_type == "sorter":
                data["Size Sorting Criteria"] = random.randint(1, 10)
                data["Shape Sorting Criteria"] = random.randint(1, 10)
            elif self.station_type == "seasoning":
                data["Seasoning Type"] = random.randint(1, 100)
                data["Seasoning Dispensing Rate"] = random.randint(50, 100)
                data["Seasoning Coverage"] = random.randint(1, 10)
            elif self.station_type == "weigher":
                data["Set Weight"] = random.randint(10, 100)
            elif self.station_type == "monitoring":
                data["temperature"] = round(random.uniform(20.0, 80.0), 2)
                data["pressure"] = round(random.uniform(1.0, 10.0), 2)
                data["power"] = round(random.uniform(100.0, 500.0), 2)
                data["vibration"] = round(random.uniform(0.1, 5.0), 2)
                data["speed"] = random.randint(100, 1000)
            elif self.station_type == "power_system":
                data["power"] = round(random.uniform(10.0, 100.0), 2)
                data["power_factor"] = round(random.uniform(0.0, 1.0), 2)
            elif self.station_type == "quality_test":
                data["power"] = round(random.uniform(5.0, 50.0), 2)
                data["energy_consumption"] = round(random.uniform(1000.0, 5000.0), 2)
        else:
            data = {
                "status": 0,
                "workcenter_name": self.workcenter_name,
                "Workcenter_id": self.workcenter_id,
                "mode": "unplanned",
                "SKU": 2,
                "Feed Rate": 0,
                "no_of_cycle": round(self.cycle_counter, 2),
                "createdAt": datetime.now().strftime("%Y-%m-%d %H:%M:00")
            }

            if self.station_type == "slicing":
                data["Slice Thickness"] = 0
            elif self.station_type == "fryer":
                data["oil_temperature"] = 0
                data["oil_level"] = 0
                data["frying_time"] = 0
            elif self.station_type == "bubble_washing":
                data["Water Temperature"] = 0
            elif self.station_type == "deoiling":
                data["Deoiling Time"] = 0
                data["Deoiling Temperature"] = 0
            elif self.station_type == "sorter":
                data["Size Sorting Criteria"] = 0
                data["Shape Sorting Criteria"] = 0
            elif self.station_type == "seasoning":
                data["Seasoning Type"] = 0
                data["Seasoning Dispensing Rate"] = 0
                data["Seasoning Coverage"] = 0
            elif self.station_type == "weigher":
                data["Set Weight"] = 0
            elif self.station_type == "monitoring":
                data["temperature"] = 0
                data["pressure"] = 0
                data["power"] = 0
                data["vibration"] = 0
                data["speed"] = 0
            elif self.station_type == "power_system":
                data["power"] = 0
                data["power_factor"] = 0
            elif self.station_type == "quality_test":
                data["power"] = 0
                data["energy_consumption"] = 0

        return data

    # ─────────────────────────────────────────────
    # Publishing
    # ─────────────────────────────────────────────

    def send_single_data(self):
        current_minute_stamp = datetime.now().strftime("%Y-%m-%d %H:%M")
        with self._send_lock:
            if self._last_published_minute == current_minute_stamp:
                print(f"[{self.workcenter_name}] Duplicate publish blocked for {current_minute_stamp}")
                return
            self._last_published_minute = current_minute_stamp

        if not self.is_connected:
            print(f"[{self.workcenter_name}] Not connected — skipping publish")
            return

        if not self.enabled:
            print(f"[{self.workcenter_name}] Workcenter is disabled — skipping publish")
            return

        self.check_shift_change()

        if self.current_minute_index >= len(self.shift_schedule):
            self.current_minute_index = 0

        current_mode = self.shift_schedule[self.current_minute_index]

        try:
            data      = self.create_data_payload(current_mode)
            json_data = json.dumps(data)
            result    = self.mqtt_client.publish(self.mqtt_topic, json_data)

            if result.rc == mqtt.MQTT_ERR_SUCCESS:
                print(f"[{self.workcenter_name}] [{datetime.now().strftime('%H:%M:%S')}] "
                      f"Shift {self.current_shift} | "
                      f"{current_mode.upper()} | "
                      f"Cycle: {int(round(self.cycle_counter))} | "
                      f"Sent: {json_data}")
            else:
                print(f"[{self.workcenter_name}] Failed to publish. MQTT error code: {result.rc}")

        except Exception as e:
            print(f"[{self.workcenter_name}] Error sending data: {e}")
        finally:
            self.current_minute_index = (self.current_minute_index + 1) % len(self.shift_schedule)

    def start_automated_publishing(self):
        with self._publish_lock:
            if self._publish_thread is not None and self._publish_thread.is_alive():
                print(f"[{self.workcenter_name}] Publishing thread already running.")
                return

            print(f"[{self.workcenter_name}] Starting automated publishing (interval: 60s)")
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
                    print(f"[{self.workcenter_name}] Not connected — attempting reconnect...")
                    try:
                        self.mqtt_client.loop_stop()
                        self.setup_mqtt()
                        self.connect_mqtt()
                    except Exception as e:
                        print(f"[{self.workcenter_name}] Reconnection failed: {e}")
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
    # Colour palette
    BG_DARK       = "#1e1e2e"
    BG_CARD       = "#2a2a3d"
    BG_CARD_HOVER = "#313148"
    ACCENT        = "#7c6af7"
    ACCENT_DARK   = "#5a4ed1"
    GREEN         = "#4caf50"
    RED           = "#f44336"
    ORANGE        = "#ff9800"
    TEXT_PRIMARY  = "#e8e8f0"
    TEXT_MUTED    = "#9090aa"
    BORDER        = "#3a3a55"

    def __init__(self, root, configs):
        self.root = root
        self.configs = configs
        self.simulators = {}      # workcenter_id → AutomatedShiftSimulator
        self.sim_threads = {}     # workcenter_id → Thread
        self.check_vars = {}      # workcenter_id → tk.BooleanVar
        self.status_labels = {}   # workcenter_id → tk.Label
        self.running = False

        self._build_ui()
        self.root.protocol("WM_DELETE_WINDOW", self._on_close)

    # ── UI Construction ──────────────────────────────────────────────────────

    def _build_ui(self):
        self.root.title("ARETE Workcenter Simulator")
        self.root.configure(bg=self.BG_DARK)
        # Set a reasonable default size and allow resizing
        self.root.geometry("650x900")

        # ── Header ──────────────────────────────────────────────────────────
        hdr = tk.Frame(self.root, bg=self.BG_DARK)
        hdr.pack(fill="x", padx=20, pady=(18, 0))

        tk.Label(hdr, text="⚙  ARETE Workcenter Simulator",
                 font=("Segoe UI", 15, "bold"),
                 fg=self.TEXT_PRIMARY, bg=self.BG_DARK).pack(side="left")

        self.global_status = tk.Label(hdr, text="● Stopped",
                                      font=("Segoe UI", 10),
                                      fg=self.RED, bg=self.BG_DARK)
        self.global_status.pack(side="right", padx=4)

        tk.Frame(self.root, bg=self.BORDER, height=1).pack(fill="x", padx=20, pady=10)

        # ── Footer Area (Buttons & Logs) ─────────────────────────────────────
        # Packed side="bottom" so it stays at the bottom of the window
        footer = tk.Frame(self.root, bg=self.BG_DARK)
        footer.pack(side="bottom", fill="x")

        tk.Frame(footer, bg=self.BORDER, height=1).pack(fill="x", padx=20, pady=14)

        btn_row = tk.Frame(footer, bg=self.BG_DARK)
        btn_row.pack(padx=20, pady=(0, 6), fill="x")

        self.start_btn = tk.Button(
            btn_row, text="▶  Start Simulation",
            font=("Segoe UI", 10, "bold"),
            bg=self.GREEN, fg="white", relief="flat",
            padx=18, pady=8, cursor="hand2",
            activebackground="#388e3c", activeforeground="white",
            command=self._start
        )
        self.start_btn.pack(side="left", padx=(0, 10))

        self.stop_btn = tk.Button(
            btn_row, text="■  Stop Simulation",
            font=("Segoe UI", 10, "bold"),
            bg=self.RED, fg="white", relief="flat",
            padx=18, pady=8, cursor="hand2",
            activebackground="#c62828", activeforeground="white",
            state="disabled",
            command=self._stop
        )
        self.stop_btn.pack(side="left")

        tk.Frame(footer, bg=self.BORDER, height=1).pack(fill="x", padx=20, pady=(12, 0))

        log_hdr = tk.Frame(footer, bg=self.BG_DARK)
        log_hdr.pack(fill="x", padx=20, pady=(8, 4))
        tk.Label(log_hdr, text="Console Log",
                 font=("Segoe UI", 9, "bold"),
                 fg=self.TEXT_MUTED, bg=self.BG_DARK).pack(side="left")

        self.log_box = scrolledtext.ScrolledText(
            footer, height=8, width=68,
            bg="#12121c", fg="#c8d0e0",
            font=("Consolas", 9),
            relief="flat", bd=0,
            insertbackground=self.TEXT_PRIMARY,
            state="disabled"
        )
        self.log_box.pack(padx=20, pady=(0, 16), fill="x")

        # ── Center Area (Scrollable Workcenter Cards) ────────────────────────
        content = tk.Frame(self.root, bg=self.BG_DARK)
        content.pack(fill="both", expand=True, padx=20)

        tk.Label(content, text="Select workcenters to simulate:",
                 font=("Segoe UI", 9), fg=self.TEXT_MUTED,
                 bg=self.BG_DARK).pack(anchor="w", pady=(0, 8))

        canvas = tk.Canvas(content, bg=self.BG_DARK, highlightthickness=0)
        scrollbar = ttk.Scrollbar(content, orient="vertical", command=canvas.yview)
        scrollable_frame = tk.Frame(canvas, bg=self.BG_DARK)

        scrollable_frame.bind(
            "<Configure>",
            lambda e: canvas.configure(scrollregion=canvas.bbox("all"))
        )

        canvas_window = canvas.create_window((0, 0), window=scrollable_frame, anchor="nw")
        
        def _on_canvas_configure(event):
            canvas.itemconfig(canvas_window, width=event.width)
        canvas.bind("<Configure>", _on_canvas_configure)

        canvas.configure(yscrollcommand=scrollbar.set)
        canvas.pack(side="left", fill="both", expand=True)
        scrollbar.pack(side="right", fill="y")

        # Mousewheel support
        def _on_mousewheel(event):
            canvas.yview_scroll(int(-1*(event.delta/120)), "units")
        canvas.bind_all("<MouseWheel>", _on_mousewheel)

        for cfg in self.configs:
            self._build_card(scrollable_frame, cfg)

        # Redirect stdout → log box
        import sys
        sys.stdout = _TextRedirector(self.log_box, self.root)

    def _build_card(self, parent, cfg):
        wid = cfg["workcenter_id"]
        var = tk.BooleanVar(value=False)
        self.check_vars[wid] = var

        card = tk.Frame(parent, bg=self.BG_CARD,
                        highlightbackground=self.BORDER,
                        highlightthickness=1)
        card.pack(fill="x", pady=4)

        inner = tk.Frame(card, bg=self.BG_CARD)
        inner.pack(fill="x", padx=14, pady=10)

        # Checkbox
        cb = tk.Checkbutton(
            inner,
            variable=var,
            bg=self.BG_CARD,
            activebackground=self.BG_CARD,
            selectcolor=self.BG_DARK,
            fg=self.ACCENT,
            activeforeground=self.ACCENT,
            relief="flat", bd=0,
            command=lambda w=wid: self._toggle_workcenter(w)
        )
        cb.pack(side="left")

        # Info block
        info = tk.Frame(inner, bg=self.BG_CARD)
        info.pack(side="left", padx=(4, 0))

        tk.Label(info, text=cfg["workcenter_name"],
                 font=("Segoe UI", 10, "bold"),
                 fg=self.TEXT_PRIMARY, bg=self.BG_CARD).pack(anchor="w")

        meta = f"ID: {wid}  |  Topic: {cfg['mqtt_topic']}  |  Type: {cfg['station_type']}"
        tk.Label(info, text=meta,
                 font=("Segoe UI", 8),
                 fg=self.TEXT_MUTED, bg=self.BG_CARD).pack(anchor="w")

        # Status pill (right side)
        status_lbl = tk.Label(inner, text="● Idle",
                              font=("Segoe UI", 9),
                              fg=self.TEXT_MUTED, bg=self.BG_CARD)
        status_lbl.pack(side="right", padx=6)
        self.status_labels[wid] = status_lbl

    # ── Simulation Control ───────────────────────────────────────────────────

    def _start(self):
        selected = [wid for wid, var in self.check_vars.items() if var.get()]
        if not selected:
            self._log("⚠  No workcenters selected. Please check at least one.")
            return

        self.running = True
        self.start_btn.config(state="disabled")
        self.stop_btn.config(state="normal")
        self.global_status.config(text="● Running", fg=self.GREEN)

        for cfg in self.configs:
            wid = cfg["workcenter_id"]
            if wid not in selected:
                continue

            if wid in self.simulators:
                # Already exists — just re-enable if disabled
                self.simulators[wid].enabled = True
                self._set_status(wid, "Running", self.GREEN)
                continue

            sim = AutomatedShiftSimulator(
                workcenter_id=cfg["workcenter_id"],
                workcenter_name=cfg["workcenter_name"],
                mqtt_topic=cfg["mqtt_topic"],
                station_type=cfg["station_type"]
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
            self._log(f"▶  Started: {cfg['workcenter_name']} (ID {wid})")

    def _stop(self):
        self.running = False
        self.start_btn.config(state="normal")
        self.stop_btn.config(state="disabled")
        self.global_status.config(text="● Stopped", fg=self.RED)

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
            self._log(f"■  Stopped: {sim.workcenter_name}")

        self.simulators.clear()
        self.sim_threads.clear()

    def _toggle_workcenter(self, wid):
        """Enable/disable a running workcenter based on its checkbox."""
        if wid not in self.simulators:
            return

        enabled = self.check_vars[wid].get()
        self.simulators[wid].enabled = enabled

        if enabled:
            self._set_status(wid, "Running", self.GREEN)
            name = self.simulators[wid].workcenter_name
            self._log(f"✔  Enabled: {name}")
        else:
            self._set_status(wid, "Off", self.ORANGE)
            name = self.simulators[wid].workcenter_name
            self._log(f"✖  Disabled: {name}")

    # ── Helpers ──────────────────────────────────────────────────────────────

    def _set_status(self, wid, text, color):
        lbl = self.status_labels.get(wid)
        if lbl:
            lbl.config(text=f"● {text}", fg=color)

    def _log(self, msg):
        ts = datetime.now().strftime("%H:%M:%S")
        self.log_box.config(state="normal")
        self.log_box.insert("end", f"[{ts}] {msg}\n")
        self.log_box.see("end")
        self.log_box.config(state="disabled")

    def _on_close(self):
        if self.running:
            self._stop()
        self.root.destroy()


# ─────────────────────────────────────────────────────────────────────────────
# Stdout Redirector → Tkinter Text widget
# ─────────────────────────────────────────────────────────────────────────────

class _TextRedirector:
    def __init__(self, widget, root):
        self.widget = widget
        self.root   = root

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
# Entry Point
# ─────────────────────────────────────────────────────────────────────────────

CONFIGS = [
    {
        "workcenter_id":   1626,
        "workcenter_name": "Slicing Station",
        "station_type":    "slicing",
        "mqtt_topic":      "workcenter/test/1626"
    },
    {
        "workcenter_id":   1700,
        "workcenter_name": "Slicing Station",
        "station_type":    "slicing",
        "mqtt_topic":      "workcenter/test/1700"
    },
    {
        "workcenter_id":   1701,
        "workcenter_name": "WC-IOT-Monitoring-01",
        "station_type":    "monitoring",
        "mqtt_topic":      "workcenter/test/1701"
    },
    {
        "workcenter_id":   1688,
        "workcenter_name": "Bubble Washing Station",
        "station_type":    "bubble_washing",
        "mqtt_topic":      "workcenter/test/1688"
    },
    {
        "workcenter_id":   1620,
        "workcenter_name": "Fryer Station",
        "station_type":    "fryer",
        "mqtt_topic":      "workcenter/test/1620"
    },
    {
        "workcenter_id":   1621,
        "workcenter_name": "Deoiling Station",
        "station_type":    "deoiling",
        "mqtt_topic":      "workcenter/test/1621"
    },
    {
        "workcenter_id":   1617,
        "workcenter_name": "Sorter Station",
        "station_type":    "sorter",
        "mqtt_topic":      "workcenter/test/1617"
    },
    {
        "workcenter_id":   1625,
        "workcenter_name": "Seasoning Station",
        "station_type":    "seasoning",
        "mqtt_topic":      "workcenter/test/1625"
    },
    {
        "workcenter_id":   1623,
        "workcenter_name": "Weigher_1",
        "station_type":    "weigher",
        "mqtt_topic":      "workcenter/test/1623"
    },
    {
        "workcenter_id":   1618,
        "workcenter_name": "Weigher_2",
        "station_type":    "weigher",
        "mqtt_topic":      "workcenter/test/1618"
    },
    {
        "workcenter_id":   1624,
        "workcenter_name": "Bagger_1",
        "station_type":    "bagger",
        "mqtt_topic":      "workcenter/test/1624"
    },
    {
        "workcenter_id":   1632,
        "workcenter_name": "Bagger_2",
        "station_type":    "bagger",
        "mqtt_topic":      "workcenter/test/1632"
    },
    {
        "workcenter_id":   1696,
        "workcenter_name": "ARETE_WORKCENTER",
        "station_type":    "slicing",
        "mqtt_topic":      "workcenter/test/1696"
    },
    {
        "workcenter_id":   1703,
        "workcenter_name": "WC-POWER-SYSTEM-01",
        "station_type":    "power_system",
        "mqtt_topic":      "workcenter/test/1703"
    },
    {
        "workcenter_id":   1702,
        "workcenter_name": "WC-QUALITY-TEST-01",
        "station_type":    "quality_test",
        "mqtt_topic":      "workcenter/test/1702"
    },
]


def main():
    root = tk.Tk()
    app = SimulatorGUI(root, CONFIGS)
    root.mainloop()


if __name__ == "__main__":
    main()