import asyncio
from pymodbus.client import ModbusTcpClient
from pymodbus.exceptions import ModbusIOException, ConnectionException
from flask import Flask, jsonify, request
from flask_cors import CORS
import time
from datetime import datetime
import struct
import math
import threading
from flask_socketio import SocketIO
import pg8000  # pure-Python PostgreSQL driver
import configparser


send_data = {}  # PLC별 데이터 저장
send_data_lock = threading.Lock()
db_data_store = []

app = Flask(__name__)
CORS(app)
# socketio = SocketIO(app, cors_allowed_origins="*")
socketio = SocketIO(app, cors_allowed_origins="*", async_mode='threading')

import configparser

def load_config(path='config.ini'):
    config = configparser.ConfigParser()
    with open(path, encoding='utf-8') as f:
        config.read_file(f)

    # 서버 설정
    server_config = {
        'host': config.get('SERVER', 'host'),
        'port': config.getint('SERVER', 'port'),
    }

    # DB 설정
    db_config = {
        'host': config.get('DATABASE', 'host'),
        'port': config.getint('DATABASE', 'port'),
        'user': config.get('DATABASE', 'user'),
        'password': config.get('DATABASE', 'password'),
        'dbname': config.get('DATABASE', 'dbname'),
    }

    # PLC 설정 목록 파싱
    plc_configs = []
    for section in config.sections():
        if section.startswith('AMR_'):
            plc_configs.append({
                'ip': config.get(section, 'ip'),
                'port': config.getint(section, 'port'),
                'slave_id': config.getint(section, 'slave_id'),
                'name': config.get(section, 'name'),
                'camera_A_ip': config.get(section, 'camera_A_ip'),
                'camera_B_ip': config.get(section, 'camera_B_ip'),
                'camera_A_name': config.get(section, 'camera_A_name'),
                'camera_B_name': config.get(section, 'camera_B_name'),
            })

    return server_config, db_config, plc_configs


def log(msg):
    ts = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    print(f'[{ts}] {msg}')


def convert_to_float(registers):
    floats = []
    for i in range(0, len(registers), 2):
        if i + 1 < len(registers):
            high, low = registers[i], registers[i + 1]
            packed = struct.pack('>HH', high, low)
            floats.append(struct.unpack('>f', packed)[0])
    return floats


def read_input_registers(client):
    try:
        response = client.read_input_registers(30, 8)
        return response.registers
    except ModbusIOException as e:
        log(f"Read error: {e}")
        return []


def read_discrete_inputs(client, start_address, count):
    try:
        response = client.read_discrete_inputs(start_address, count)
        return response.bits if not response.isError() else [None] * count
    except ModbusIOException as e:
        log(f"DI read error: {e}")
        return [None] * count


def read_coils_inputs(client, start_address, count):
    try:
        response = client.read_coils(start_address, count)
        return response.bits if not response.isError() else [None] * count
    except ModbusIOException as e:
        log(f"Coil read error: {e}")
        return [None] * count


def collect_data_from_plcs():
    global send_data
    while True:
        current_data = {}
        for config in plc_configs:
            plc_data = {
                'name': config['name'],
                'amr_ip': config['ip'],
                'camera_A_ip': config['camera_A_ip'],
                'camera_B_ip': config['camera_B_ip'],
                'camera_A_name': config['camera_A_name'],
                'camera_B_name': config['camera_B_name'],
                'main': {}, 'etc': {}, 'ctrl': {}
            }
            try:
                client = ModbusTcpClient(config["ip"], port=config["port"])
                if not client.connect():
                    raise ConnectionException(
                        f"Failed to connect to {config['ip']}")
                data = read_input_registers(client)
                float_data = convert_to_float(data)
                if len(float_data) >= 3:
                    plc_data['charge'] = round(float_data[0], 2)
                    plc_data['volt'] = round(float_data[1], 2)
                    plc_data['speed'] = round(float_data[2], 2)
                    plc_data['lift_hight'] = round(
                        data[6], 2) if len(data) > 6 else None
                discrete_inputs = read_discrete_inputs(client, 160, 200)

                plc_data['main']['비상 정지 스위치 ON_FRONT'] = discrete_inputs[0]
                plc_data['main']['비상 정지 스위치 ON_LEFT'] = discrete_inputs[1]
                plc_data['main']['비상 정지 스위치 ON_RIGHT'] = discrete_inputs[2]
                plc_data['main']['장애물 감지 비상 정지_FRONT'] = discrete_inputs[3]
                plc_data['main']['장애물 감지 비상 정지_LEFT'] = discrete_inputs[4]
                plc_data['main']['장애물 감지 비상 정지_LEFT REAR'] = discrete_inputs[5]
                plc_data['main']['장애물 감지 서행 운행_LEFT'] = discrete_inputs[6]
                plc_data['main']['장애물 감지 비상 정지_RIGHT'] = discrete_inputs[7]
                plc_data['main']['장애물 감지 비상 정지_RIGHT REAR'] = discrete_inputs[8]
                plc_data['main']['장애물 감지 서행 운행_RIGHT'] = discrete_inputs[9]
                plc_data['main']['기능 비활성_장애물 감지 센서_FRONT'] = discrete_inputs[10]
                plc_data['main']['기능 비활성_장애물 감지 센서_LEFT'] = discrete_inputs[11]
                plc_data['main']['기능 비활성_장애물 감지 센서_RIGHT'] = discrete_inputs[12]
                plc_data['main']['관제 일시 정지'] = discrete_inputs[13]
                plc_data['main']['범퍼 스위치 ON'] = discrete_inputs[14]
                plc_data['main']['포크 센서 감지_LEFT'] = discrete_inputs[15]
                plc_data['main']['포크 센서 감지_RIGHT'] = discrete_inputs[16]
                plc_data['main']['트랙션 모터 알람'] = discrete_inputs[17]
                plc_data['main']['스티어링 모터 알람'] = discrete_inputs[18]
                plc_data['main']['펌프 모터 알람'] = discrete_inputs[19]
                plc_data['main']['자동 충전기 통신 알람'] = discrete_inputs[20]
                plc_data['main']['페이로드 알람'] = discrete_inputs[21]
                plc_data['main']['관제 비상 정지'] = discrete_inputs[22]

                plc_data['etc']['비상정지 스위치_FRONT'] = discrete_inputs[80]
                plc_data['etc']['비상정지 스위치_LEFT'] = discrete_inputs[81]
                plc_data['etc']['비상정지 스위치_RIGHT'] = discrete_inputs[82]
                plc_data['etc']['자동/수동 스위치'] = discrete_inputs[83]
                plc_data['etc']['안전센서_TOP 1'] = discrete_inputs[84]
                plc_data['etc']['안전센서_TOP 2'] = discrete_inputs[85]
                plc_data['etc']['안전센서_TOP 3'] = discrete_inputs[86]
                plc_data['etc']['안전센서_LEFT 1'] = discrete_inputs[87]
                plc_data['etc']['안전센서_LEFT 2'] = discrete_inputs[88]
                plc_data['etc']['안전센서_LEFT 3'] = discrete_inputs[89]
                plc_data['etc']['안전센서_RIGHT 1'] = discrete_inputs[90]
                plc_data['etc']['안전센서_RIGHT 2'] = discrete_inputs[91]
                plc_data['etc']['안전센서_RIGHT 3'] = discrete_inputs[92]
                plc_data['etc']['포크 팁 센서_LEFT'] = discrete_inputs[93]
                plc_data['etc']['포크 팁 센서_RIGHT'] = discrete_inputs[94]
                plc_data['etc']['리미트 센서_리프트 UP'] = discrete_inputs[95]
                plc_data['etc']['리미트 센서_리프트 DOWN'] = discrete_inputs[96]
                plc_data['etc']['리미트 센서_리치 FORWARD'] = discrete_inputs[97]
                plc_data['etc']['리미트 센서_리치 BACKWARD'] = discrete_inputs[98]
                plc_data['etc']['리미트 센서_틸트 FORWARD'] = discrete_inputs[99]
                plc_data['etc']['리미트 센서_틸트 BACKWARD'] = discrete_inputs[100]
                plc_data['etc']['리미트 센서_시프트 LEFT'] = discrete_inputs[101]
                plc_data['etc']['리미트 센서_시프트 RIGHT'] = discrete_inputs[102]
                plc_data['etc']['시프트 원점 센서'] = discrete_inputs[103]
                plc_data['etc']['범퍼 스위치'] = discrete_inputs[104]
                plc_data['etc']['페이로드 스위치 LEFT'] = discrete_inputs[105]
                plc_data['etc']['페이로드 스위치 RIGHT'] = discrete_inputs[106]

                plc_data['etc']['페이로드'] = discrete_inputs[143]
                plc_data['etc']['인터락 드라이브'] = discrete_inputs[144]
                plc_data['etc']['인터락 펌프'] = discrete_inputs[145]
                plc_data['etc']['타워램프 적색'] = discrete_inputs[146]
                plc_data['etc']['타워램프 황색'] = discrete_inputs[147]
                plc_data['etc']['타워램프 녹색'] = discrete_inputs[148]
                plc_data['etc']['충전 포트 릴레이'] = discrete_inputs[149]
                plc_data['etc']['블루 라이트'] = discrete_inputs[150]
                plc_data['etc']['레드 라이트'] = discrete_inputs[151]
                plc_data['etc']['자동 스위치 램프'] = discrete_inputs[152]
                plc_data['etc']['자동 모드 릴레이'] = discrete_inputs[153]
                plc_data['etc']['리프트 상승 리미트 릴레이'] = discrete_inputs[154]
                plc_data['etc']['안전센서_셀렉트 1'] = discrete_inputs[157]
                plc_data['etc']['안전센서_셀렉트 2'] = discrete_inputs[158]
                plc_data['etc']['수동 리프트 상승 스위치 리미트'] = discrete_inputs[159]
                plc_data['etc']['수동 리프트 하강 스위치 리미트'] = discrete_inputs[160]
                plc_data['etc']['수동 리치 전진 스위치 리미트'] = discrete_inputs[161]
                plc_data['etc']['수동 리치 후진 스위치 리미트'] = discrete_inputs[162]
                plc_data['etc']['수동 틸트 상승 스위치 리미트'] = discrete_inputs[163]
                plc_data['etc']['수동 틸트 하강 스위치 리미트'] = discrete_inputs[164]
                plc_data['etc']['수동 시프트 좌 스위치 리미트'] = discrete_inputs[165]
                plc_data['etc']['수동 시프트 우 스위치 리미트'] = discrete_inputs[166]

                coils_inputs = read_coils_inputs(client, 161, 4)
                plc_data['ctrl'] = {
                    'start': coils_inputs[0],
                    'stop': coils_inputs[1],
                    'reset': coils_inputs[2],
                    'mode': coils_inputs[3]
                }
                # 필요한 discrete_inputs 값 할당은 생략 (필요 시 복원)
                # log(f"charge---{plc_data['charge']}")
                # log(f"volt---{plc_data['volt']}")
                # log(f"speed---{plc_data['speed']}")
                client.close()
                current_data[config['name']] = plc_data
            except ConnectionException as e:
                log(f"Connection error: {e}")
                continue
        with send_data_lock:
            send_data = current_data
        socketio.sleep(5)


@app.route('/get-io-info', methods=['GET'])
def get_io_info():
    selected_value = request.args.get('name')
    with send_data_lock:
        data = send_data.get(selected_value)
    return [data] if data else [], 200


@app.route('/get-task-info', methods=['GET'])
def get_task_info():
    selected_value = request.args.get('name')  # 요청으로부터 선택된 값을 받음
    global db_data_store
    while True:
        try:
            # pg8000 사용 (DLL 의존성 회피)
            conn = pg8000.connect(
                host=db_config['host'],
                port=db_config['port'],
                user=db_config['user'],
                password=db_config['password'],
                database=db_config['dbname']
            )
            cur = conn.cursor()
            # 예시 SQL: 최근 1시간 위치 데이터 조회
            cur.execute(
                f"""
                    SELECT *
                    FROM (
                        SELECT
                            createdat, -- 정렬용 원본 컬럼 유지
                            to_char(createdat,  'YYYY-MM-DD HH24:MI:SS') AS createdat_fmt,
                            to_char(arrivingtime, 'YYYY-MM-DD HH24:MI:SS') AS arrivingtime,
                            fromnode,
                            tonode,   
                            missionid,
                            transportstate,
                            CASE navigationstate
                                WHEN 0 THEN 'Received'
                                WHEN 1 THEN 'Accepted'
                                WHEN 2 THEN 'Rejected'
                                WHEN 3 THEN 'Started'
                                WHEN 4 THEN 'Completed'
                                WHEN 5 THEN 'Cancelled'
                                ELSE '알 수 없음(Unknown)'
                            END AS navigationstate_desc
                        FROM mission.schedule
                        WHERE assignedto = '{selected_value}'


                        UNION ALL

                        SELECT
                            createdat,
                            to_char(createdat,  'YYYY-MM-DD HH24:MI:SS') AS createdat_fmt,
                            to_char(arrivingtime, 'YYYY-MM-DD HH24:MI:SS') AS arrivingtime,
                            fromnode,
                            tonode,   
                            missionid,
                            transportstate,
                            CASE navigationstate
                                WHEN 0 THEN 'Received'
                                WHEN 1 THEN 'Accepted'
                                WHEN 2 THEN 'Rejected'
                                WHEN 3 THEN 'Started'
                                WHEN 4 THEN 'Completed'
                                WHEN 5 THEN 'Cancelled'
                                ELSE '알 수 없음(Unknown)'
                            END AS navigationstate_desc
                        FROM mission.schedule
                        WHERE transportstate IN (0, 1)

                    ) AS combined

                    ORDER BY createdat DESC
                    LIMIT 5;
                """
            )
            cols = [col[0] for col in cur.description]
            rows = cur.fetchall()
            db_data_store = [dict(zip(cols, row)) for row in rows]
            # log(db_data_store)
            return {"data": db_data_store}, 200
            # socketio.emit('db_update', db_data_store)
        except Exception as e:
            log(f"Task DB fetch error: {e}")
        finally:
            try:
                cur.close()
            except:
                pass
            try:
                conn.close()
            except:
                pass

# REST API: 최신 DB 조회 결과 반환

# 알람 개요


@app.route('/get-alarm-stats', methods=['GET'])
def get_alarm_stats():
    amr_name = request.args.get('name')  # 요청으로부터 선택된 값을 받음
    sdate = request.args.get('sdate')
    edate = request.args.get('edate')
    # print("task selected_value : "+selected_value)
    global db_data_store
    while True:
        try:
            # pg8000 사용 (DLL 의존성 회피)
            conn = pg8000.connect(
                host=db_config['host'],
                port=db_config['port'],
                user=db_config['user'],
                password=db_config['password'],
                database=db_config['dbname']
            )
            cur = conn.cursor()
            # 예시 SQL: 최근 1시간 위치 데이터 조회
            cur.execute(
                f"""
                    SELECT
                        name,
                        cnt,
                        ROUND(cnt * 100.0 / SUM(cnt) OVER (), 2) AS percent
                    FROM (
                    SELECT
                        name,
                        COUNT(*) AS cnt
                    FROM  alarm.event
                    WHERE 1 = 1
                        AND sourceid = '{amr_name}'
                        AND createdat >= '{sdate}'::date
                        AND createdat <  '{edate}'::date
                    GROUP BY name
                    ) sub
                    ORDER BY name DESC;
                """
            )
            cols = [col[0] for col in cur.description]
            rows = cur.fetchall()
            db_data_store = [dict(zip(cols, row)) for row in rows]
            # log(db_data_store)
            return {"data": db_data_store}, 200
        except Exception as e:
            log(f"alarm DB fetch error: {e}")
        finally:
            try:
                cur.close()
            except:
                pass
            try:
                conn.close()
            except:
                pass


# 미션 성공율
@app.route('/get-mission-stats', methods=['GET'])
def get_mission_stats():
    amr_name = request.args.get('name')  # 요청으로부터 선택된 값을 받음
    sdate = request.args.get('sdate')
    edate = request.args.get('edate')
    # print("task selected_value : "+selected_value)
    global db_data_store
    while True:
        try:
            # pg8000 사용 (DLL 의존성 회피)
            conn = pg8000.connect(
                host=db_config['host'],
                port=db_config['port'],
                user=db_config['user'],
                password=db_config['password'],
                database=db_config['dbname']
            )
            cur = conn.cursor()
            # 예시 SQL: 최근 1시간 위치 데이터 조회
            cur.execute(
                f"""
                    SELECT
                        CASE transportstate
                            WHEN 0  THEN 'New.'
                            WHEN 1  THEN 'Accepted.'
                            WHEN 2	THEN 'Rejected.'
                            WHEN 3  THEN 'Assigned.'
                            WHEN 4  THEN 'Moving.'
                            WHEN 5	THEN 'Transporting to selector.'
                            WHEN 6  THEN 'Selecting delivery from start.'
                            WHEN 7  THEN 'Delivering.'
                            WHEN 8	THEN 'Completed.'
                            WHEN 9  THEN 'Cancelled.'
                            WHEN 10  THEN 'Error.'
                            WHEN 11	THEN 'Cancelling.'
                            WHEN 12	THEN 'Selecting pick up node.'
                            WHEN 13	THEN 'Selecting delivery from selector.'
                            WHEN 14	THEN 'Moving to departure selector.'
                            
                        END AS transportstate_desc,
                        cnt,
                        ROUND(cnt * 100.0 / SUM(cnt) OVER (), 2) AS percent
                    FROM (
                    SELECT
                        transportstate,
                        COUNT(*) AS cnt
                    FROM mission.scheduleexinfo
                    WHERE 1 = 1
                        AND assignedto = '{amr_name}'
                        AND createdat >= '{sdate}'::date
                        AND createdat <  '{edate}'::date
                    GROUP BY transportstate
                    ) sub
                    ORDER BY cnt DESC;
                """
            )
            cols = [col[0] for col in cur.description]
            rows = cur.fetchall()
            db_data_store = [dict(zip(cols, row)) for row in rows]
            # log(db_data_store)
            return {"data": db_data_store}, 200
            # socketio.emit('db_update', db_data_store)
        except Exception as e:
            log(f"mission DB fetch error: {e}")
        finally:
            try:
                cur.close()
            except:
                pass
            try:
                conn.close()
            except:
                pass


# 사용시간
@app.route('/get-duration-stats', methods=['GET'])
def get_duration_stats():
    amr_name = request.args.get('name')  # 요청으로부터 선택된 값을 받음
    sdate = request.args.get('sdate')
    edate = request.args.get('edate')
    # print("task selected_value : "+selected_value)
    global db_data_store
    while True:
        try:
            # pg8000 사용 (DLL 의존성 회피)
            conn = pg8000.connect(
                host=db_config['host'],
                port=db_config['port'],
                user=db_config['user'],
                password=db_config['password'],
                database=db_config['dbname']
            )
            cur = conn.cursor()
            # 예시 SQL: 최근 1시간 위치 데이터 조회
            cur.execute(
                f"""
                    SELECT
                        vehiclestate,
                        dur,
                        ROUND(dur * 100.0 / SUM(dur) OVER (), 2) AS percent
                    FROM (
                    SELECT
                        vehiclestate,
                        SUM(duration) as dur
                    FROM  navigation.vehiclestate

                    WHERE 1 = 1
                        AND vehiclename = '{amr_name}'
                        AND createdat >= '{sdate}'::date
                        AND createdat <  '{edate}'::date
                    GROUP BY vehiclestate
                    ) sub
                    ORDER BY dur DESC;
                """
            )
            cols = [col[0] for col in cur.description]
            rows = cur.fetchall()
            db_data_store = [dict(zip(cols, row)) for row in rows]
            # log(db_data_store)
            return {"data": db_data_store}, 200
        except Exception as e:
            log(f"vehiclestate DB fetch error: {e}")
        finally:
            try:
                cur.close()
            except:
                pass
            try:
                conn.close()
            except:
                pass


# 차량당 미션수
@app.route('/get-mission-amr-stats', methods=['GET'])
def get_mission_amr_stats():
    # amr_name = request.args.get('name')  # 요청으로부터 선택된 값을 받음
    sdate = request.args.get('sdate')
    edate = request.args.get('edate')
    # print("task selected_value : "+selected_value)
    global db_data_store
    while True:
        try:
            # pg8000 사용 (DLL 의존성 회피)
            conn = pg8000.connect(
                host=db_config['host'],
                port=db_config['port'],
                user=db_config['user'],
                password=db_config['password'],
                database=db_config['dbname']
            )
            cur = conn.cursor()
            # 예시 SQL: 최근 1시간 위치 데이터 조회
            cur.execute(
                f"""
                    SELECT
                        assignedto,
                        cnt,
                        ROUND(cnt * 100.0 / SUM(cnt) OVER (), 2) AS percent
                    FROM (
                    SELECT
                        assignedto,
                        COUNT(*) AS cnt
                    FROM mission.scheduleexinfo A, ambient.vehicle B
                    where 1 = 1
                        AND createdat >= '{sdate}'::date
                        AND createdat <  '{edate}'::date
                        AND A.assignedto = B."name"
                    GROUP BY assignedto
                    ) sub
                    ORDER BY cnt DESC;
                """
            )
            cols = [col[0] for col in cur.description]
            rows = cur.fetchall()
            db_data_store = [dict(zip(cols, row)) for row in rows]
            # log(db_data_store)
            return {"data": db_data_store}, 200
        except Exception as e:
            log(f"vehiclestate DB fetch error: {e}")
        finally:
            try:
                cur.close()
            except:
                pass
            try:
                conn.close()
            except:
                pass


@app.route('/get-payload-name', methods=['GET'])
def get_payload_name():
    # selected_value = request.args.get('name')  # 요청으로부터 선택된 값을 받음
    # print("task selected_value : "+selected_value)
    global db_data_store
    while True:
        try:
            # pg8000 사용 (DLL 의존성 회피)
            conn = pg8000.connect(
                host=db_config['host'],
                port=db_config['port'],
                user=db_config['user'],
                password=db_config['password'],
                database=db_config['dbname']
            )
            cur = conn.cursor()
            # 예시 SQL: 최근 1시간 위치 데이터 조회
            cur.execute(
                f"""
                   SELECT name FROM ambient.payload
                    ORDER BY id ASC 
                """
            )
            cols = [col[0] for col in cur.description]
            rows = cur.fetchall()
            db_data_store = [dict(zip(cols, row)) for row in rows]
            # log(db_data_store)
            return {"data": db_data_store}, 200
        except Exception as e:
            log(f"Payload DB fetch error: {e}")
        finally:
            try:
                cur.close()
            except:
                pass
            try:
                conn.close()
            except:
                pass


@app.route('/db_api', methods=['GET'])
def http_db_api():
    return jsonify(db_data_store)


@app.route('/set-plc-coil', methods=['POST'])
def set_plc_coil():
    """
    JSON Body or query-string:
      - address: int (코일 주소)
      - value: bool (true/false)
    """
    # JSON 우선, 없으면 args에서
    body = request.get_json(silent=True) or {}
    address = body.get('address', request.args.get('address', type=int))
    value = body.get('value',   request.args.get(
        'value',   type=lambda v: v.lower() == 'true'))
    if address is None or value is None:
        return jsonify({"error": "address(int) and value(bool) required"}), 400

    for cfg in plc_configs:
        client = ModbusTcpClient(cfg["ip"], port=cfg["port"])
        client.unit_id = cfg["slave_id"]
        try:
            if not client.connect():
                return jsonify({"error": f"Cannot connect to {cfg['ip']}"}), 500
            resp = client.write_coil(address, value, slave=client.unit_id)
            if resp.isError():
                raise ConnectionException(
                    f"Write coil failed at {cfg['ip']}, addr={address}")
        except Exception as e:
            return jsonify({"error": str(e)}), 500
        finally:
            client.close()

    return jsonify({"success": True, "address": address, "value": value})


@app.route('/set-plc-register', methods=['POST'])
def set_plc_register():
    """
    JSON Body or query-string:
      - address: int (레지스터 주소)
      - value: int (0~65535 사이 정수 값)
    """
    body = request.get_json(silent=True) or {}
    address = body.get('address', request.args.get('address', type=int))
    value = body.get('value',   request.args.get('value', type=int))

    if address is None or value is None:
        return jsonify({"error": "address(int) and value(int) required"}), 400
    if not (0 <= value <= 0xFFFF):
        return jsonify({"error": "value must be between 0 and 65535"}), 400

    for cfg in plc_configs:
        client = ModbusTcpClient(cfg["ip"], port=cfg["port"])
        client.unit_id = cfg["slave_id"]
        try:
            if not client.connect():
                return jsonify({"error": f"Cannot connect to {cfg['ip']}"}), 500
            resp = client.write_register(address, value, slave=client.unit_id)
            if resp.isError():
                raise ConnectionException(
                    f"Write register failed at {cfg['ip']}, addr={address}")
        except Exception as e:
            return jsonify({"error": str(e)}), 500
        finally:
            client.close()

    return jsonify({"success": True, "address": address, "value": value})
# config.ini 로드
server_config, db_config, plc_configs = load_config()

if __name__ == "__main__":
    import os
    os.environ["FLASK_SOCKETIO_WORKER"] = "threading"  # 확실하게 threading 사용
    socketio.start_background_task(collect_data_from_plcs)
    socketio.run(app,
                 host=server_config['host'],
                 port=server_config['port'],
                 debug=False,
                 use_reloader=False)  # 꼭 꺼야 WebSocket 동작