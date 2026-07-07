from dataclasses import dataclass
from enum import Enum

CONFIG_FILEPATH = "/etc/wb-welrok-relay.conf"
SCHEMA_FILEPATH = "/usr/share/wb-mqtt-confed/schemas/wb-mqtt-welrok-relay.schema.json"
DEFAULT_BROKER_UNIX = "unix:///var/run/mosquitto/mosquitto.sock"
DEFAULT_BROKER_URL = "tcp://127.0.0.1:1883"

MQTT_PUBLISH_TIMEOUT = 5
HTTP_REQUEST_TIMEOUT = 20
HTTP_INIT_RETRIES = 3
HTTP_PERIODIC_RETRIES = 1
HTTP_FAILURE_THRESHOLD = 3
HTTP_REREQUEST_TIMEOUT = 20


@dataclass
class DeviceConfig:
    device_id: str = ""
    device_title: str = ""
    device_ip: str = ""
    device_model: str = "ms"
    inner_mqtt_client_id: str = ""
    inner_mqtt_pubprefix: str = ""
    inner_mqtt_subprefix: str = ""
    serial_number: str = ""
    mqtt_enable: bool = False
    inverted_telemetry: bool = False
    inverted_cmd: bool = False 

    def get(self, field_name: str, default=None):
        return getattr(self, field_name, default)


class ParamCodeMS(Enum):
    RELAY_STATE = 125
    CHILDREN_LOCK = 124
    CLOUD_BLOCK = 115
    ADROID_BLOCK = 114
    RELAY_ON_TIME_LIMIT = 55
    BRIGHTNESS = 23
    SWITCH_TYPE = 71
    INITIAL_CONDITION = 70
    BUTTON_PRESS_TIME = 68


class ParamCodeD2W(Enum):
    CHILDREN_LOCK = 126
    DELAY_ON_TYPE = 125
    MODE_PRO = 124
    POWER_OFF = 119
    EASY_POWER_OFF = 118
    REP_ON = 117
    MODE_GEN = 116
    CLOUD_BLOCK = 115
    ADROID_BLOCK = 114
    BRIGHTNESS = 73
    VOLTAGE_HYSTERESIS = 20
    REP_TIMES = 19
    CORRECTION_U = 14
    LOW_VOLTAGE_TIME = 13
    DELAY_ON_TIME = 9
    LOWER_U_LIMIT = 5
    UPPER_U_LIMIT = 1


class CmdCode(Enum):
    PARAMS = 1
    TELEMETRY = 4


CONTROLS_CONFIG_MS = {
    "Relay": {
        "meta": {
            "title": "Реле",
            "title_en": "Relay",
            "control_type": "switch",
            "order": 1,
            "read_only": False,
        },
        "param": ParamCodeMS.RELAY_STATE,
    },
    "Load": {
        "meta": {
            "title": "Нагрузка",
            "title_en": "Load",
            "control_type": "text",
            "order": 2,
            "read_only": True,
        },
    },
    "Brightness": {
        "meta": {
            "title": "Яркость",
            "title_en": "Brightness",
            "control_type": "range",
            "order": 3,
            "read_only": False,
            "min_value": 0,
            "max_value": 10,
        },
        "param": ParamCodeMS.BRIGHTNESS,
    },
    "Initial condition": {
        "meta": {
            "title": "Начальное состояние реле при вкл. питания",
            "title_en": "Relay state on power-on",
            "control_type": "range",
            "order": 4,
            "read_only": False,
            "min_value": 0,
            "max_value": 2,
        },
        "param": ParamCodeMS.INITIAL_CONDITION,
    },
    "Initial condition label": {
        "meta": {
            "title": "Состояние - 0 Выключено | 1 Включено | 2 Из памяти",
            "title_en": "States - 0 Off | 1 On | 2 From memory",
            "control_type": "text",
            "order": 5,
            "read_only": True,
        },
        "const_value": " ",
    },
    "Switch type": {
        "meta": {
            "title": "Тип внешнего переключателя",
            "title_en": "Switch type",
            "control_type": "range",
            "order": 6,
            "read_only": False,
            "min_value": 0,
            "max_value": 1,
        },
        "param": ParamCodeMS.SWITCH_TYPE,
    },
    "Switch type label": {
        "meta": {
            "title": "Тип - 0 Кнопка | 1 Выключатель",
            "title_en": "Type - 0 Button | 1 Switch",
            "control_type": "text",
            "order": 7,
            "read_only": True,
        },
        "const_value": " ",
    },
    "Button press time": {
        "meta": {
            "title": "Время нажатия выключателя (сек)",
            "title_en": "Button press time",
            "control_type": "range",
            "order": 8,
            "read_only": False,
            "min_value": 0,
            "max_value": 10,
        },
        "param": ParamCodeMS.BUTTON_PRESS_TIME,
    },
    "Children lock": {
        "meta": {
            "title": "Блокировка кнопок",
            "title_en": "Children lock",
            "control_type": "switch",
            "order": 9,
            "read_only": False,
        },
        "param": ParamCodeMS.CHILDREN_LOCK,
    },
    "LAN block": {
        "meta": {
            "title": "Блокировка управления с LAN",
            "title_en": "LAN block",
            "control_type": "text",
            "order": 10,
            "read_only": True,
        },
        "param": ParamCodeMS.ADROID_BLOCK,
    },
    "Cloud block": {
        "meta": {
            "title": "Блокировка управления с облака",
            "title_en": "Cloud block",
            "control_type": "text",
            "order": 11,
            "read_only": True,
        },
        "param": ParamCodeMS.CLOUD_BLOCK,
    },
    "Temperature": {
        "meta": {
            "title": "Температура платы",
            "title_en": "Temperature",
            "control_type": "text",
            "units": "deg C",
            "order": 12,
            "read_only": True,
        },
    },
    "ESP temperature": {
        "meta": {
            "title": "Температура ESP",
            "title_en": "ESP temperature",
            "control_type": "text",
            "units": "deg C",
            "order": 13,
            "read_only": True,
        },
    },
}

CONTROLS_CONFIG_D2W = {
    "Power": {
        "meta": {
            "title": "Включение / выключение",
            "title_en": "Power",
            "control_type": "switch",
            "order": 1,
            "read_only": False,
        },
        "param": ParamCodeD2W.POWER_OFF,
        "invert": True,
    },
    "Load": {
        "meta": {
            "title": "Нагрузка",
            "title_en": "Load",
            "control_type": "text",
            "order": 2,
            "read_only": True,
        },
    },
    "Voltage": {
        "meta": {
            "title": "Напряжение",
            "title_en": "Voltage",
            "control_type": "text",
            "units": "V",
            "order": 3,
            "read_only": True,
        },
    },
    "Upper limit": {
        "meta": {
            "title": "Верхний предел напряжения",
            "title_en": "Upper voltage limit",
            "control_type": "range",
            "units": "V",
            "order": 4,
            "read_only": False,
            "min_value": 230,
            "max_value": 280,
        },
        "param": ParamCodeD2W.UPPER_U_LIMIT,
    },
    "Lower limit": {
        "meta": {
            "title": "Нижний предел напряжения",
            "title_en": "Lower voltage limit",
            "control_type": "range",
            "units": "V",
            "order": 5,
            "read_only": False,
            "min_value": 100,
            "max_value": 210,
        },
        "param": ParamCodeD2W.LOWER_U_LIMIT,
    },
    "Delay on": {
        "meta": {
            "title": "Задержка включения (сек)",
            "title_en": "Switch-on delay",
            "control_type": "range",
            "units": "s",
            "order": 6,
            "read_only": False,
            "min_value": 3,
            "max_value": 999,
        },
        "param": ParamCodeD2W.DELAY_ON_TIME,
    },
    "Brightness": {
        "meta": {
            "title": "Яркость индикатора",
            "title_en": "Brightness",
            "control_type": "range",
            "order": 7,
            "read_only": False,
            "min_value": 0,
            "max_value": 10,
        },
        "param": ParamCodeD2W.BRIGHTNESS,
    },
    "Mode Pro": {
        "meta": {
            "title": "Режим Pro",
            "title_en": "Pro mode",
            "control_type": "switch",
            "order": 8,
            "read_only": False,
        },
        "param": ParamCodeD2W.MODE_PRO,
    },
    "Mode Gen": {
        "meta": {
            "title": "Режим генератора",
            "title_en": "Generator mode",
            "control_type": "switch",
            "order": 9,
            "read_only": False,
        },
        "param": ParamCodeD2W.MODE_GEN,
    },
    "Voltage correction": {
        "meta": {
            "title": "Поправка напряжения",
            "title_en": "Voltage correction",
            "control_type": "range",
            "units": "V",
            "order": 10,
            "read_only": False,
            "min_value": -20,
            "max_value": 20,
        },
        "param": ParamCodeD2W.CORRECTION_U,
    },
    "Hysteresis": {
        "meta": {
            "title": "Гистерезис по напряжению",
            "title_en": "Voltage hysteresis",
            "control_type": "range",
            "units": "V",
            "order": 11,
            "read_only": False,
            "min_value": 0,
            "max_value": 5,
        },
        "param": ParamCodeD2W.VOLTAGE_HYSTERESIS,
    },
    "Children lock": {
        "meta": {
            "title": "Блокировка кнопок",
            "title_en": "Children lock",
            "control_type": "switch",
            "order": 12,
            "read_only": False,
        },
        "param": ParamCodeD2W.CHILDREN_LOCK,
    },
    "LAN block": {
        "meta": {
            "title": "Блокировка управления с LAN",
            "title_en": "LAN block",
            "control_type": "text",
            "order": 13,
            "read_only": True,
        },
        "param": ParamCodeD2W.ADROID_BLOCK,
    },
    "Cloud block": {
        "meta": {
            "title": "Блокировка управления с облака",
            "title_en": "Cloud block",
            "control_type": "text",
            "order": 14,
            "read_only": True,
        },
        "param": ParamCodeD2W.CLOUD_BLOCK,
    },
    "Temperature": {
        "meta": {
            "title": "Температура внутри корпуса",
            "title_en": "Temperature",
            "control_type": "text",
            "units": "deg C",
            "order": 15,
            "read_only": True,
        },
    },
}

CONTROLS_CONFIG = {
    "ms": CONTROLS_CONFIG_MS,
    "d2w": CONTROLS_CONFIG_D2W,
}
