import sys, asyncio, time, traceback
from datetime import datetime
from PySide6.QtCore import Qt, QThread, Signal, Slot
from PySide6.QtWidgets import (
    QApplication, QMainWindow, QWidget, QVBoxLayout, QHBoxLayout, QGridLayout,
    QLabel, QPushButton, QComboBox, QLineEdit, QSpinBox, QDoubleSpinBox,
    QTabWidget, QTableWidget, QTableWidgetItem, QTextEdit, QMessageBox,
    QGroupBox, QFormLayout, QListWidget, QListWidgetItem, QSplitter, QStatusBar
)

APP_NAME = "MeshCore Desktop"

class AsyncWorker(QThread):
    event = Signal(str, object)
    connected = Signal(bool, str)
    def __init__(self):
        super().__init__()
        self.loop = None
        self.mc = None
        self._stop = False

    def run(self):
        self.loop = asyncio.new_event_loop()
        asyncio.set_event_loop(self.loop)
        self.loop.run_forever()
        pending = asyncio.all_tasks(self.loop)
        for task in pending:
            task.cancel()
        if pending:
            self.loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))
        self.loop.close()

    def submit(self, coro):
        if not self.loop or not self.loop.is_running():
            self.event.emit("log", "Фоновый обработчик ещё не запущен.")
            return
        return asyncio.run_coroutine_threadsafe(coro, self.loop)

    async def connect_device(self, transport, address, port, baud):
        try:
            from meshcore import MeshCore, EventType
            if transport == "Bluetooth LE":
                self.mc = await MeshCore.create_ble(address.strip() or None)
            elif transport == "USB / COM":
                self.mc = await MeshCore.create_serial(address.strip(), baud, debug=False)
            else:
                self.mc = await MeshCore.create_tcp(address.strip(), port)
            self.mc.subscribe(EventType.MESSAGES_WAITING, self._messages_waiting)
            self.mc.subscribe(EventType.CHANNEL_MSG_RECV, lambda e: self.event.emit("message", e.payload))
            self.mc.subscribe(EventType.CONTACT_MSG_RECV, lambda e: self.event.emit("message", e.payload))
            self.mc.subscribe(EventType.NEW_CONTACT, lambda e: self.event.emit("contact", e.payload))
            self.mc.subscribe(EventType.ADVERTISEMENT, lambda e: self.event.emit("node", e.payload))
            self.mc.subscribe(EventType.DISCONNECTED, lambda e: self.connected.emit(False, "Связь потеряна"))
            await self.mc.commands.send_appstart()
            await asyncio.sleep(0.25)
            info = await self.mc.commands.send_device_query()
            self.connected.emit(True, "Подключено")
            self.event.emit("device", info.payload if info else {})
            await self.refresh_all()
        except Exception as exc:
            self.mc = None
            self.connected.emit(False, str(exc))
            self.event.emit("log", "Ошибка подключения: " + str(exc))

    def _messages_waiting(self, event):
        if self.loop and self.mc:
            asyncio.run_coroutine_threadsafe(self._drain_messages(), self.loop)

    async def _drain_messages(self):
        try:
            for _ in range(30):
                result = await self.mc.commands.get_msg(timeout=1)
                if not result or getattr(result, "type", None).__str__().lower().endswith("no_more_msgs"):
                    break
                self.event.emit("message", getattr(result, "payload", {}))
        except Exception as exc:
            self.event.emit("log", "Ошибка синхронизации сообщений: " + str(exc))

    async def refresh_all(self):
        if not self.mc:
            return
        try:
            r = await self.mc.commands.send_appstart()
            self.event.emit("self", getattr(r, "payload", {}))
            r = await self.mc.commands.send_device_query()
            self.event.emit("device", getattr(r, "payload", {}))
            r = await self.mc.commands.get_bat()
            self.event.emit("battery", getattr(r, "payload", {}))
            r = await self.mc.commands.get_contacts()
            self.event.emit("contacts", getattr(r, "payload", {}))
            dev = getattr(self, "_device_info", {})
            count = int(dev.get("max_channels", 8) or 8) if isinstance(dev, dict) else 8
            for idx in range(min(count, 40)):
                try:
                    ch = await self.mc.commands.get_channel(idx)
                    payload = getattr(ch, "payload", {})
                    if payload:
                        self.event.emit("channel", payload)
                except Exception:
                    pass
        except Exception as exc:
            self.event.emit("log", "Синхронизация: " + str(exc))

    async def send_channel(self, index, message):
        try:
            r = await self.mc.commands.send_chan_msg(index, message)
            self.event.emit("log", f"Ответ отправки в канал: {getattr(r, 'type', 'нет ответа')}")
        except Exception as exc:
            self.event.emit("log", "Не удалось отправить сообщение: " + str(exc))

    async def send_direct(self, key, message):
        try:
            r = await self.mc.commands.send_msg(key, message)
            self.event.emit("log", f"Ответ личного сообщения: {getattr(r, 'type', 'нет ответа')}")
        except Exception as exc:
            self.event.emit("log", "Не удалось отправить личное сообщение: " + str(exc))

    async def set_channel(self, index, name, secret_hex):
        try:
            secret = bytes.fromhex(secret_hex)
            if len(secret) != 16:
                raise ValueError("Секрет канала должен содержать ровно 16 байт (32 hex-символа).")
            r = await self.mc.commands.set_channel(index, name, secret)
            self.event.emit("log", "Канал: " + str(getattr(r, "type", r)))
            await self.refresh_all()
        except Exception as exc:
            self.event.emit("log", "Ошибка настройки канала: " + str(exc))

    async def configure(self, action, *args):
        try:
            fn = getattr(self.mc.commands, action)
            r = await fn(*args)
            self.event.emit("log", f"{action}: {getattr(r, 'type', r)}")
            await self.refresh_all()
        except Exception as exc:
            self.event.emit("log", f"Ошибка {action}: {exc}")

    async def disconnect_device(self):
        if self.mc:
            try:
                await self.mc.disconnect()
            except Exception:
                pass
            self.mc = None
        self.connected.emit(False, "Отключено")

class MainWindow(QMainWindow):
    def __init__(self):
        super().__init__()
        self.setWindowTitle(APP_NAME)
        self.resize(1240, 820)
        self.worker = AsyncWorker()
        self.worker.event.connect(self.on_event)
        self.worker.connected.connect(self.on_connected)
        self.worker.start()
        self.contacts = {}
        self.channels = {}
        self.self_info = {}
        self.device_info = {}
        self._build_ui()
        self.log("Программа запущена. Подключите Heltec V4 Companion.")

    def _build_ui(self):
        self.setStyleSheet("""
        QWidget { background:#10151f; color:#e7edf7; font-size:13px; }
        QMainWindow { background:#10151f; }
        QGroupBox { border:1px solid #29364a; border-radius:10px; margin-top:12px; padding:12px; font-weight:600; }
        QGroupBox::title { subcontrol-origin:margin; left:12px; padding:0 6px; color:#9fb6d8; }
        QPushButton { background:#2463eb; border:0; border-radius:7px; padding:9px 14px; font-weight:600; }
        QPushButton:hover { background:#3476ff; } QPushButton:disabled { background:#3a4659; color:#9aa6b8; }
        QLineEdit,QComboBox,QSpinBox,QDoubleSpinBox,QTextEdit,QTableWidget,QListWidget {
          background:#171f2d; border:1px solid #344258; border-radius:6px; padding:6px; selection-background-color:#245fd2;
        }
        QTabWidget::pane { border:1px solid #29364a; border-radius:8px; }
        QTabBar::tab { background:#171f2d; padding:11px 18px; margin-right:4px; border-top-left-radius:7px; border-top-right-radius:7px; }
        QTabBar::tab:selected { background:#245fd2; }
        QHeaderView::section { background:#202b3c; padding:7px; border:0; }
        QLabel#muted { color:#9aa9bd; } QLabel#metric { font-size:23px; font-weight:700; color:#8db7ff; }
        """)
        central = QWidget(); self.setCentralWidget(central)
        outer = QVBoxLayout(central); outer.setContentsMargins(18,16,18,12); outer.setSpacing(12)
        top = QHBoxLayout()
        title = QLabel("MeshCore <span style='color:#76a7ff'>DESKTOP</span>")
        title.setTextFormat(Qt.RichText); title.setStyleSheet("font-size:23px;font-weight:800")
        top.addWidget(title); top.addStretch()
        self.status_label = QLabel("● Не подключено"); self.status_label.setStyleSheet("color:#f0b45a;font-weight:700")
        top.addWidget(self.status_label); outer.addLayout(top)
        conn = QGroupBox("Подключение к Heltec V4")
        grid = QGridLayout(conn)
        self.transport = QComboBox(); self.transport.addItems(["Bluetooth LE","USB / COM","Wi-Fi / TCP"])
        self.address = QLineEdit(); self.address.setPlaceholderText("BLE: адрес (пусто = поиск) / COM: COM5 / TCP: IP")
        self.port = QSpinBox(); self.port.setRange(1,65535); self.port.setValue(5000)
        self.baud = QComboBox(); self.baud.addItems(["115200","230400","460800"])
        self.connect_btn = QPushButton("Подключить"); self.connect_btn.clicked.connect(self.connect_device)
        self.disconnect_btn = QPushButton("Отключить"); self.disconnect_btn.setEnabled(False); self.disconnect_btn.clicked.connect(lambda: self.worker.submit(self.worker.disconnect_device()))
        grid.addWidget(QLabel("Интерфейс"),0,0); grid.addWidget(self.transport,0,1)
        grid.addWidget(QLabel("Адрес / порт устройства"),0,2); grid.addWidget(self.address,0,3)
        grid.addWidget(QLabel("TCP порт"),0,4); grid.addWidget(self.port,0,5)
        grid.addWidget(QLabel("Скорость COM"),0,6); grid.addWidget(self.baud,0,7)
        grid.addWidget(self.connect_btn,0,8); grid.addWidget(self.disconnect_btn,0,9)
        outer.addWidget(conn)
        self.tabs = QTabWidget(); outer.addWidget(self.tabs,1)
        self._build_dashboard(); self._build_chat(); self._build_contacts(); self._build_channels(); self._build_settings(); self._build_log()
        self.setStatusBar(QStatusBar()); self.statusBar().showMessage("Готово")

    def _build_dashboard(self):
        w=QWidget(); l=QVBoxLayout(w)
        row=QHBoxLayout()
        self.metric_model=self.metric("Устройство","—"); self.metric_fw=self.metric("Прошивка","—")
        self.metric_bat=self.metric("Батарея","—"); self.metric_channels=self.metric("Каналы","—")
        for box in (self.metric_model,self.metric_fw,self.metric_bat,self.metric_channels): row.addWidget(box)
        l.addLayout(row)
        info=QGroupBox("Состояние радиомодуля"); form=QFormLayout(info)
        self.info_name=QLabel("—"); self.info_freq=QLabel("—"); self.info_bw=QLabel("—"); self.info_sf=QLabel("—"); self.info_power=QLabel("—"); self.info_key=QLabel("—")
        for label,widget in [("Имя",self.info_name),("Частота",self.info_freq),("Полоса",self.info_bw),("Spreading Factor",self.info_sf),("Мощность TX",self.info_power),("Публичный ключ",self.info_key)]:
            form.addRow(label,widget)
        l.addWidget(info); l.addStretch()
        self.tabs.addTab(w,"Обзор")

    def metric(self, title, value):
        box=QGroupBox(title); lay=QVBoxLayout(box); lab=QLabel(value); lab.setObjectName("metric"); lay.addWidget(lab); box.value_label=lab; return box

    def _build_chat(self):
        w=QWidget(); layout=QHBoxLayout(w)
        left=QVBoxLayout(); self.chat_mode=QComboBox(); self.chat_mode.addItems(["Канал","Личное сообщение"])
        self.chat_target=QComboBox(); self.chat_target.setMinimumWidth(210)
        left.addWidget(QLabel("Тип чата")); left.addWidget(self.chat_mode); left.addWidget(QLabel("Канал / контакт")); left.addWidget(self.chat_target); left.addStretch()
        self.chat_mode.currentIndexChanged.connect(self.update_chat_targets)
        right=QVBoxLayout(); self.chat_view=QTextEdit(); self.chat_view.setReadOnly(True); self.chat_view.setPlaceholderText("Сообщения появятся здесь после синхронизации.")
        sendrow=QHBoxLayout(); self.chat_input=QLineEdit(); self.chat_input.setPlaceholderText("Введите сообщение… (до 133 символов)")
        self.send_btn=QPushButton("Отправить"); self.send_btn.clicked.connect(self.send_message)
        self.chat_input.returnPressed.connect(self.send_message)
        sendrow.addWidget(self.chat_input,1); sendrow.addWidget(self.send_btn)
        right.addWidget(self.chat_view,1); right.addLayout(sendrow)
        layout.addLayout(left); layout.addLayout(right,1); self.tabs.addTab(w,"Сообщения")

    def _build_contacts(self):
        w=QWidget(); l=QVBoxLayout(w)
        self.contact_table=QTableWidget(0,4); self.contact_table.setHorizontalHeaderLabels(["Имя","Публичный ключ","Тип","Последнее обновление"])
        self.contact_table.horizontalHeader().setStretchLastSection(True); self.contact_table.setEditTriggers(QTableWidget.NoEditTriggers)
        l.addWidget(self.contact_table); self.tabs.addTab(w,"Контакты")

    def _build_channels(self):
        w=QWidget(); l=QVBoxLayout(w)
        self.channel_table=QTableWidget(0,3); self.channel_table.setHorizontalHeaderLabels(["Индекс","Название","Секрет (скрыт)"])
        self.channel_table.horizontalHeader().setStretchLastSection(True); self.channel_table.setEditTriggers(QTableWidget.NoEditTriggers)
        l.addWidget(self.channel_table)
        grp=QGroupBox("Создать / изменить канал"); f=QGridLayout(grp)
        self.ch_index=QSpinBox(); self.ch_index.setRange(0,39)
        self.ch_name=QLineEdit(); self.ch_name.setPlaceholderText("Название канала")
        self.ch_secret=QLineEdit(); self.ch_secret.setPlaceholderText("32 hex-символа (16 байт); храните секрет безопасно")
        self.ch_save=QPushButton("Сохранить канал"); self.ch_save.clicked.connect(self.save_channel)
        f.addWidget(QLabel("Индекс"),0,0); f.addWidget(self.ch_index,0,1); f.addWidget(QLabel("Название"),0,2); f.addWidget(self.ch_name,0,3); f.addWidget(QLabel("Секрет"),1,0); f.addWidget(self.ch_secret,1,1,1,3); f.addWidget(self.ch_save,1,4)
        l.addWidget(grp); self.tabs.addTab(w,"Каналы")

    def _build_settings(self):
        w=QWidget(); outer=QVBoxLayout(w)
        radio=QGroupBox("Настройки радиосвязи"); f=QGridLayout(radio)
        self.freq=QDoubleSpinBox(); self.freq.setRange(100,1000); self.freq.setDecimals(3); self.freq.setSuffix(" MHz")
        self.bw=QDoubleSpinBox(); self.bw.setRange(7.8,500); self.bw.setDecimals(1); self.bw.setSuffix(" kHz")
        self.sf=QSpinBox(); self.sf.setRange(5,12)
        self.cr=QSpinBox(); self.cr.setRange(5,8)
        self.tx=QSpinBox(); self.tx.setRange(0,30); self.tx.setSuffix(" dBm")
        self.set_radio_btn=QPushButton("Применить радиопрофиль"); self.set_radio_btn.clicked.connect(lambda: self.call_config("set_radio",self.freq.value(),self.bw.value(),self.sf.value(),self.cr.value()))
        self.set_tx_btn=QPushButton("Установить мощность TX"); self.set_tx_btn.clicked.connect(lambda: self.call_config("set_tx_power",self.tx.value()))
        for i,(name,control) in enumerate([("Частота",self.freq),("Bandwidth",self.bw),("SF",self.sf),("Coding rate (5–8)",self.cr),("TX power",self.tx)]):
            f.addWidget(QLabel(name),i//3,(i%3)*2); f.addWidget(control,i//3,(i%3)*2+1)
        f.addWidget(self.set_radio_btn,2,0,1,3); f.addWidget(self.set_tx_btn,2,3,1,2)
        outer.addWidget(radio)
        misc=QGroupBox("Дополнительные параметры"); g=QGridLayout(misc)
        self.dev_name=QLineEdit(); self.dev_name.setPlaceholderText("Новое имя устройства")
        self.set_name_btn=QPushButton("Изменить имя"); self.set_name_btn.clicked.connect(lambda: self.call_config("set_name",self.dev_name.text().strip()))
        self.lat=QDoubleSpinBox(); self.lat.setRange(-90,90); self.lat.setDecimals(6)
        self.lon=QDoubleSpinBox(); self.lon.setRange(-180,180); self.lon.setDecimals(6)
        self.coords_btn=QPushButton("Сохранить координаты"); self.coords_btn.clicked.connect(lambda: self.call_config("set_coords",self.lat.value(),self.lon.value()))
        self.time_btn=QPushButton("Синхронизировать время"); self.time_btn.clicked.connect(lambda: self.call_config("set_time",int(time.time())))
        self.telemetry=QComboBox(); self.telemetry.addItems(["0 — выкл.","1","2","3"])
        self.tel_btn=QPushButton("Режим телеметрии (основной)"); self.tel_btn.clicked.connect(lambda: self.call_config("set_telemetry_mode_base",self.telemetry.currentIndex()))
        self.manual=QComboBox(); self.manual.addItems(["Выключено","Включено"])
        self.manual_btn=QPushButton("Ручное добавление контактов"); self.manual_btn.clicked.connect(lambda: self.call_config("set_manual_add_contacts",self.manual.currentIndex()==1))
        g.addWidget(QLabel("Имя"),0,0); g.addWidget(self.dev_name,0,1); g.addWidget(self.set_name_btn,0,2)
        g.addWidget(QLabel("Широта"),1,0); g.addWidget(self.lat,1,1); g.addWidget(QLabel("Долгота"),1,2); g.addWidget(self.lon,1,3); g.addWidget(self.coords_btn,1,4)
        g.addWidget(self.time_btn,2,0); g.addWidget(QLabel("Телеметрия"),2,1); g.addWidget(self.telemetry,2,2); g.addWidget(self.tel_btn,2,3)
        g.addWidget(QLabel("Контакты"),3,0); g.addWidget(self.manual,3,1); g.addWidget(self.manual_btn,3,2,1,2)
        outer.addWidget(misc); outer.addStretch()
        self.tabs.addTab(w,"Настройки")

    def _build_log(self):
        w=QWidget(); l=QVBoxLayout(w); self.log_view=QTextEdit(); self.log_view.setReadOnly(True); l.addWidget(self.log_view)
        row=QHBoxLayout(); clear=QPushButton("Очистить журнал"); clear.clicked.connect(self.log_view.clear); refresh=QPushButton("Обновить данные"); refresh.clicked.connect(lambda: self.worker.submit(self.worker.refresh_all()))
        row.addWidget(refresh); row.addWidget(clear); row.addStretch(); l.addLayout(row); self.tabs.addTab(w,"Журнал")

    def log(self, text):
        self.log_view.append(f"[{datetime.now().strftime('%H:%M:%S')}] {text}")

    def connect_device(self):
        tr=self.transport.currentText(); addr=self.address.text().strip()
        if tr=="USB / COM" and not addr:
            QMessageBox.warning(self,"Нужен COM-порт","Введите, например, COM5."); return
        if tr=="Wi-Fi / TCP" and not addr:
            QMessageBox.warning(self,"Нужен IP","Введите IP-адрес Companion."); return
        self.connect_btn.setEnabled(False); self.log(f"Подключение: {tr}…")
        self.worker.submit(self.worker.connect_device(tr,addr,self.port.value(),int(self.baud.currentText())))

    def on_connected(self, ok, message):
        self.connect_btn.setEnabled(not ok); self.disconnect_btn.setEnabled(ok)
        self.status_label.setText("● Подключено" if ok else "● Не подключено")
        self.status_label.setStyleSheet("color:#67d69a;font-weight:700" if ok else "color:#f0b45a;font-weight:700")
        self.statusBar().showMessage(message,5000); self.log(message)

    def on_event(self, kind, payload):
        if kind=="log": self.log(str(payload))
        elif kind=="device":
            self.device_info=payload or {}
            self.metric_model.value_label.setText(str(self.device_info.get("model","Heltec V4")))
            self.metric_fw.value_label.setText(str(self.device_info.get("ver",self.device_info.get("fw_ver","—"))))
            self.metric_channels.value_label.setText(str(self.device_info.get("max_channels","—")))
            self.log("Получены сведения об устройстве.")
        elif kind=="self":
            self.self_info=payload or {}
            self.info_name.setText(str(self.self_info.get("name","—")))
            self.info_freq.setText(str(self.self_info.get("radio_freq","—"))+" MHz")
            self.info_bw.setText(str(self.self_info.get("radio_bw","—"))+" kHz")
            self.info_sf.setText(str(self.self_info.get("radio_sf","—")))
            self.info_power.setText(str(self.self_info.get("tx_power","—"))+" dBm")
            key=str(self.self_info.get("public_key",""))
            self.info_key.setText(key[:18]+"…" if len(key)>18 else key or "—")
            if self.self_info.get("radio_freq"): self.freq.setValue(float(self.self_info["radio_freq"]))
            if self.self_info.get("radio_bw"): self.bw.setValue(float(self.self_info["radio_bw"]))
            if self.self_info.get("radio_sf"): self.sf.setValue(int(self.self_info["radio_sf"]))
        elif kind=="battery":
            mv=(payload or {}).get("battery_mv")
            self.metric_bat.value_label.setText(f"{mv/1000:.2f} V" if mv else "—")
        elif kind=="contacts":
            self.contacts=payload or {}; self.fill_contacts()
        elif kind=="contact":
            self.log("Обнаружен новый контакт.")
        elif kind=="channel":
            if isinstance(payload,dict):
                idx=payload.get("channel_idx",payload.get("index"))
                if idx is not None: self.channels[int(idx)]=payload
                self.fill_channels()
        elif kind=="message":
            p=payload or {}; msg=p.get("message",p.get("text",""))
            who=p.get("adv_name",p.get("pubkey_prefix",p.get("sender","MeshCore")))
            self.chat_view.append(f"<b>{who}</b>: {msg}")
            self.log(f"Получено сообщение от {who}")
        elif kind=="node": self.log("Обнаружено объявление узла.")

    def fill_contacts(self):
        self.contact_table.setRowCount(0); self.chat_target.clear()
        for key,c in self.contacts.items():
            row=self.contact_table.rowCount(); self.contact_table.insertRow(row)
            name=str(c.get("adv_name",c.get("name","Без имени")))
            pub=str(c.get("public_key",key))
            vals=[name,pub,str(c.get("type","—")),str(c.get("last_seen","—"))]
            for col,val in enumerate(vals): self.contact_table.setItem(row,col,QTableWidgetItem(val))
            self.chat_target.addItem(name+" · "+pub[:12],pub)
        self.update_chat_targets()

    def fill_channels(self):
        self.channel_table.setRowCount(0)
        for idx,c in sorted(self.channels.items()):
            row=self.channel_table.rowCount(); self.channel_table.insertRow(row)
            vals=[str(idx),str(c.get("name","")), "••••••••"]
            for col,val in enumerate(vals): self.channel_table.setItem(row,col,QTableWidgetItem(val))
        self.update_chat_targets()

    def update_chat_targets(self):
        if not hasattr(self,"chat_target"): return
        mode=self.chat_mode.currentText(); self.chat_target.clear()
        if mode=="Канал":
            for idx,c in sorted(self.channels.items()):
                self.chat_target.addItem(f"{idx}: {c.get('name','Канал')}",idx)
        else:
            for key,c in self.contacts.items():
                pub=str(c.get("public_key",key)); self.chat_target.addItem(str(c.get("adv_name", "Без имени"))+" · "+pub[:10],pub)

    def send_message(self):
        if not self.worker.mc:
            QMessageBox.warning(self,"Нет подключения","Сначала подключитесь к устройству."); return
        msg=self.chat_input.text().strip()
        if not msg: return
        if len(msg)>133:
            QMessageBox.warning(self,"Слишком длинное сообщение","Лимит MeshCore для сообщения — 133 символа."); return
        target=self.chat_target.currentData()
        if target is None:
            QMessageBox.warning(self,"Нет получателя","Выберите канал или контакт."); return
        if self.chat_mode.currentText()=="Канал":
            self.worker.submit(self.worker.send_channel(int(target),msg))
        else:
            self.worker.submit(self.worker.send_direct(str(target),msg))
        self.chat_view.append(f"<span style='color:#8db7ff'><b>Вы</b>: {msg}</span>")
        self.chat_input.clear()

    def save_channel(self):
        if not self.worker.mc:
            QMessageBox.warning(self,"Нет подключения","Сначала подключитесь к устройству."); return
        self.worker.submit(self.worker.set_channel(self.ch_index.value(),self.ch_name.text().strip(),self.ch_secret.text().strip()))

    def call_config(self, action, *args):
        if not self.worker.mc:
            QMessageBox.warning(self,"Нет подключения","Сначала подключитесь к устройству."); return
        self.worker.submit(self.worker.configure(action,*args))

    def closeEvent(self,event):
        try:
            if self.worker.mc: self.worker.submit(self.worker.disconnect_device())
            self.worker.loop.call_soon_threadsafe(self.worker.loop.stop)
            self.worker.wait(2500)
        except Exception: pass
        event.accept()

def main():
    app=QApplication(sys.argv)
    app.setApplicationName(APP_NAME)
    win=MainWindow(); win.show()
    sys.exit(app.exec())

if __name__=="__main__":
    main()
