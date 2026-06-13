# XGT 드라이버 이식 프롬프트

> 다른 PC의 Claude Code에 아래 "프롬프트" 섹션 전체를 복사해서 붙여넣으세요.
> 해당 PC에는 동일 프로젝트가 있으나 XGT 드라이버만 빠져 있는 상태를 가정합니다.

---

# 작업 목표
이 프로젝트(FastAPI 기반 다중 PLC 통신 프로그램)에 LS PLC용 **XGT 전용 프로토콜(FEnet, TCP 2004) 드라이버**가 빠져 있다.
다른 PC에 있는 동일 프로젝트에는 이미 구현되어 있고, 그 구현을 그대로 이식하려 한다.
아래 3가지를 정확히 추가해서, Config.json에 XGT PLC를 등록하면 LS PLC와 통신(읽기/쓰기/적응형 폴링 구독)이 동작하도록 만들어줘.

## 전제 / 아키텍처 (이미 존재하는 구조)
- 모든 드라이버는 `app/plc_drivers/base_plc.py`의 `BaseAsyncPLC`(connect/read/write/close)를 상속한다.
- `read_tag(address)` 구현 시 개별 태그 읽기, `subscribe_datachange(callback)` 구현 시 구독 모드, 없으면 폴링 폴백.
- 재연결은 `app/plc_drivers/reconnect.py`의 `backoff_retry(retry_count)`(지수 백오프)를 사용한다.
- 드라이버는 `app/plc_drivers/driver_factory.py`의 `DRIVER_BUILDERS` 딕셔너리에 빌더 함수로 등록한다.
- 이 변경들이 이미 존재하면 중복 추가하지 말고, 누락/차이만 맞춰줘.

## 작업 1) 새 파일 생성: `app/plc_drivers/xgt_async.py`
아래 내용으로 파일을 그대로 생성한다.

```python
import asyncio
import re
from loguru import logger

from app.plc_drivers.base_plc import BaseAsyncPLC
from app.plc_drivers.reconnect import backoff_retry


# ---------------------------------------------------------------------------
# LS XGT 전용 프로토콜 (FEnet, TCP 2004) 직접 구현
#
# Modbus 와 달리 LS 디바이스 변수명(%DW1001, %MX0 등)을 프레임에 직접 실어
# 보내므로 별도의 주소 매핑이 필요 없다. 프레임 구조는 LS XGT FEnet 매뉴얼을
# 따른다.
#
# 요청/응답 헤더 (20 bytes):
#   Company ID   "LSIS-XGT\x00\x00"   (10)
#   PLC Info     \x00\x00             (2)
#   CPU Info     \x00                 (1)
#   Source Frame \x33(요청) / \x11(응답) (1)
#   Invoke ID    2 bytes LE
#   Length       2 bytes LE  (이후 application instruction 길이)
#   FEnet Pos    \x00                 (1)
#   Reserved     \x00                 (1)
#
# Application Instruction (개별 변수 읽기/쓰기):
#   Command      \x54\x00(read) / \x58\x00(write)
#   Data Type    2 bytes (bit=00 byte=01 word=02 dword=03 lword=04)
#   Reserved     \x00\x00
#   Block Count  2 bytes LE
#   per var:     name_len(2 LE) + name(ascii, 예 "%DW1001")
#   (write) per value: data_size(2 LE) + data(LE)
#
# 응답 Instruction:
#   Command(2) DataType(2) Reserved(2) ErrorStatus(2) ...
#     ErrorStatus != 0 이면 오류
#   (read 정상) BlockCount(2) [ DataSize(2 LE) + Data(LE) ] ...
# ---------------------------------------------------------------------------

# 크기 문자 → (data type 코드 2바이트, 바이트 수, 비트 여부)
_XGT_SIZE = {
    "X": (b"\x00\x00", 1, True),   # bit
    "B": (b"\x01\x00", 1, False),  # byte
    "W": (b"\x02\x00", 2, False),  # word
    "D": (b"\x03\x00", 4, False),  # dword
    "L": (b"\x04\x00", 8, False),  # lword
}

# LS 변수 표기: (선택적 %) + 디바이스 1글자 + 크기문자(X/B/W/D/L) + 주소
#   예) "%DW1001", "MX70", "%DD1000"
_XGT_TAG_RE = re.compile(r"^%?([A-Za-z])([XBWDLxbwdl])(\d+)$")

_COMPANY_HEADER = b"LSIS-XGT\x00\x00"
_SRC_FRAME_REQ = b"\x33"


class AsyncXGTPLC(BaseAsyncPLC):
    """LS XGT 전용 프로토콜(FEnet, TCP) 비동기 드라이버.

    LS XGK/XGB/XGI 시리즈와 XGT dedicated protocol 로 통신한다. Modbus 매핑
    없이 PLC 프로그램의 디바이스 변수명을 그대로 ``TAGS`` 에 사용한다.

    태그 표기::

        "%DW1001"   # D 디바이스 word 1001  (기본)
        "%MW100"    # M 디바이스 word 100
        "%MX0"      # M 디바이스 bit 0
        "%DD1000"   # D 디바이스 dword 1000 (2워드)
        "D1001"     # % 생략 가능 (자동으로 %DW 등으로 해석)

    크기 문자: X(bit) / B(byte) / W(word,16bit) / D(dword,32bit) / L(lword,64bit).
    워드 계열 값은 부호 있는 정수로 디코딩한다.
    """

    def __init__(
        self,
        name,
        ip,
        port=2004,
        tags=None,
        timeout=3.0,
        subscription_mode="auto",
        active_poll_ms=100,
        idle_poll_ms=1000,
        burst_cycles=10,
    ):
        super().__init__(name, ip, port, tags=tags)
        self._reader = None
        self._writer = None
        self._invoke = 0
        self._timeout = max(float(timeout), 0.5)
        self._io_lock = asyncio.Lock()
        self._subscription_task = None
        self._change_callback = None
        self._last_values = {}
        self._baseline_initialized = False
        self.subscription_mode = str(subscription_mode).lower()
        self._active_interval = max(float(active_poll_ms) / 1000.0, 0.05)
        self._idle_interval = max(float(idle_poll_ms) / 1000.0, self._active_interval)
        self._burst_cycles = max(int(burst_cycles), 1)

    # ------------------------------------------------------------------
    # 태그 파싱 / 프레임 빌드
    # ------------------------------------------------------------------
    def _parse_tag(self, tag):
        """``"%DW1001"`` → ``(canonical_name, type_code, nbytes, is_bit)``.

        :returns: ``("%DW1001", b"\\x02\\x00", 2, False)``
        :raises ValueError: 형식이 잘못된 경우
        """
        if not isinstance(tag, str):
            raise ValueError(f"XGT tag must be a string, got {type(tag)}: {tag}")
        m = _XGT_TAG_RE.match(tag.strip())
        if not m:
            raise ValueError(
                f"invalid XGT tag: {tag!r} "
                f"(expected '%<DEV><X|B|W|D|L><addr>', e.g. '%DW1001' or '%MX0')"
            )
        device = m.group(1).upper()
        size_char = m.group(2).upper()
        address = m.group(3)
        type_code, nbytes, is_bit = _XGT_SIZE[size_char]
        canonical = f"%{device}{size_char}{address}"
        return canonical, type_code, nbytes, is_bit

    def _wrap_header(self, instruction):
        self._invoke = (self._invoke + 1) & 0xFFFF
        header = (
            _COMPANY_HEADER
            + b"\x00\x00"            # PLC Info
            + b"\x00"               # CPU Info
            + _SRC_FRAME_REQ        # Source of Frame (client → server)
            + self._invoke.to_bytes(2, "little")
            + len(instruction).to_bytes(2, "little")
            + b"\x00"               # FEnet Position
            + b"\x00"               # Reserved
        )
        return header + instruction

    def _build_read_frame(self, canonical, type_code):
        name = canonical.encode("ascii")
        instruction = (
            b"\x54\x00"                     # read request
            + type_code
            + b"\x00\x00"                   # reserved
            + (1).to_bytes(2, "little")     # block count
            + len(name).to_bytes(2, "little")
            + name
        )
        return self._wrap_header(instruction)

    def _build_write_frame(self, canonical, type_code, nbytes, is_bit, value):
        name = canonical.encode("ascii")
        if is_bit:
            data = b"\x01\x00" + bytes([1 if self._coerce_bool(value) else 0])
        else:
            iv = self._coerce_int(value)
            data = nbytes.to_bytes(2, "little") + iv.to_bytes(nbytes, "little", signed=True)
        instruction = (
            b"\x58\x00"                     # write request
            + type_code
            + b"\x00\x00"                   # reserved
            + (1).to_bytes(2, "little")     # block count
            + len(name).to_bytes(2, "little")
            + name
            + data
        )
        return self._wrap_header(instruction)

    @staticmethod
    def _coerce_bool(value):
        if isinstance(value, bool):
            return value
        if isinstance(value, (int, float)):
            return bool(value)
        if isinstance(value, str):
            s = value.strip().lower()
            if s in ("1", "true", "t", "y", "yes", "on"):
                return True
            if s in ("0", "false", "f", "n", "no", "off"):
                return False
        raise ValueError(f"unsupported bit value: {value!r}")

    @staticmethod
    def _coerce_int(value):
        if isinstance(value, bool):
            return int(value)
        if isinstance(value, int):
            return value
        if isinstance(value, float):
            if not value.is_integer():
                raise ValueError(f"value must be integer-like, got {value}")
            return int(value)
        if isinstance(value, str):
            s = value.strip()
            if s == "":
                raise ValueError("value cannot be empty string")
            return int(float(s)) if "." in s else int(s)
        raise ValueError(f"unsupported value type: {type(value)}")

    # ------------------------------------------------------------------
    # 트랜잭션 (요청 → 응답 본문)
    # ------------------------------------------------------------------
    async def _transaction(self, frame):
        self._writer.write(frame)
        await self._writer.drain()
        header = await asyncio.wait_for(
            self._reader.readexactly(20), timeout=self._timeout
        )
        length = int.from_bytes(header[16:18], "little")
        body = await asyncio.wait_for(
            self._reader.readexactly(length), timeout=self._timeout
        )
        return body

    @staticmethod
    def _check_error(body):
        if len(body) < 8:
            raise IOError(f"XGT response too short: {len(body)} bytes")
        err = int.from_bytes(body[6:8], "little")
        if err != 0:
            raise IOError(f"XGT error status: 0x{err:04X}")

    def _decode_read_body(self, body, nbytes, is_bit):
        self._check_error(body)
        # body: cmd(2) dtype(2) reserved(2) errstatus(2) blockcount(2) datasize(2) data...
        if len(body) < 12:
            raise IOError(f"XGT read response too short: {len(body)} bytes")
        size = int.from_bytes(body[10:12], "little")
        data = body[12:12 + size]
        if len(data) < (1 if is_bit else nbytes):
            raise IOError(f"XGT read data short: got {len(data)} bytes for size {size}")
        if is_bit:
            return bool(data[0] & 0x01)
        return int.from_bytes(data[:nbytes], "little", signed=True)

    async def _read_one(self, tag):
        canonical, type_code, nbytes, is_bit = self._parse_tag(tag)
        frame = self._build_read_frame(canonical, type_code)
        body = await self._transaction(frame)
        return self._decode_read_body(body, nbytes, is_bit)

    # ------------------------------------------------------------------
    # 구독(적응형 폴링) — Modbus/Mitsubishi 드라이버와 동일한 패턴
    # ------------------------------------------------------------------
    def _is_adaptive_mode(self):
        return self.subscription_mode in ("auto", "adaptive", "semi-push")

    def _normalize_read_result(self, data):
        if data is None:
            return {}
        if isinstance(data, dict):
            return data
        tag = self.tags if not isinstance(self.tags, (list, tuple)) else "__value__"
        return {tag: data}

    async def _monitor_changes(self, interval):
        adaptive = self._is_adaptive_mode()
        current_interval = self._idle_interval if adaptive else interval
        burst_left = 0

        while self._change_callback is not None:
            try:
                if not self.connected:
                    await self.connect()
                    if not self.connected:
                        await asyncio.sleep(current_interval)
                        continue

                data = await self.read()
                values = self._normalize_read_result(data)
                has_change = False

                if not self._baseline_initialized:
                    self._last_values.update(values)
                    self._baseline_initialized = True
                    await asyncio.sleep(current_interval)
                    continue

                for tag, value in values.items():
                    old_value = self._last_values.get(tag)
                    if tag in self._last_values and old_value != value:
                        has_change = True
                        event = {
                            "plc": self.name,
                            "tag": tag,
                            "value": value,
                            "old_value": old_value,
                        }
                        result = self._change_callback(event)
                        if asyncio.iscoroutine(result):
                            asyncio.create_task(result)
                    self._last_values[tag] = value
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.error(f"{self.name} XGT subscription monitor error: {e}")

            if adaptive:
                if has_change:
                    burst_left = self._burst_cycles
                    current_interval = self._active_interval
                elif burst_left > 0:
                    burst_left -= 1
                    current_interval = self._active_interval
                else:
                    current_interval = self._idle_interval

            await asyncio.sleep(current_interval)

    async def subscribe_datachange(self, callback, publishing_interval=100):
        self._change_callback = callback
        interval = max(publishing_interval / 1000, 0.1)

        if self.subscription_mode == "push":
            logger.warning(f"{self.name} XGT native push is unavailable, fallback to adaptive polling")
            self.subscription_mode = "auto"

        self._baseline_initialized = False
        self._last_values = {}

        if self._subscription_task is None or self._subscription_task.done():
            self._subscription_task = asyncio.create_task(self._monitor_changes(interval))

        logger.info(f"{self.name} XGT subscription monitor started ({interval}s)")
        return True

    async def unsubscribe_datachange(self):
        self._change_callback = None
        if self._subscription_task is not None:
            self._subscription_task.cancel()
            try:
                await self._subscription_task
            except asyncio.CancelledError:
                pass
        self._subscription_task = None
        self._last_values = {}
        self._baseline_initialized = False

    # ------------------------------------------------------------------
    # 연결 / 읽기 / 쓰기 / 종료
    # ------------------------------------------------------------------
    async def _cleanup_conn(self):
        if self._writer is not None:
            try:
                self._writer.close()
            except Exception:
                pass
        self._reader = None
        self._writer = None

    async def connect(self):
        try:
            self._reader, self._writer = await asyncio.wait_for(
                asyncio.open_connection(self.ip, self.port), timeout=self._timeout
            )
            self.connected = True
            self.retry_count = 0
            logger.info(f"{self.name} connected (LS XGT FEnet {self.ip}:{self.port})")
        except Exception as e:
            logger.error(f"{self.name} XGT connect error: {e}")
            self.connected = False
            self.retry_count += 1
            await self._cleanup_conn()
            await backoff_retry(self.retry_count)

    async def read(self):
        async with self._io_lock:
            if not self.connected:
                await self.connect()
                if not self.connected:
                    return None

            try:
                if isinstance(self.tags, (list, tuple)):
                    values = {}
                    for tag in self.tags:
                        values[tag] = await self._read_one(tag)
                    return values

                if self.tags is None:
                    return None

                return await self._read_one(self.tags)
            except Exception as e:
                logger.error(f"{self.name} XGT read error: {e}")
                self.connected = False
                self.retry_count += 1
                await self._cleanup_conn()
                await backoff_retry(self.retry_count)
                return None

    async def read_tag(self, address):
        async with self._io_lock:
            if not self.connected:
                await self.connect()
                if not self.connected:
                    return None

            try:
                return await self._read_one(address)
            except Exception as e:
                logger.error(f"{self.name} XGT read_tag error: {e}")
                self.connected = False
                self.retry_count += 1
                await self._cleanup_conn()
                await backoff_retry(self.retry_count)
                return None

    async def write(self, address, value):
        async with self._io_lock:
            if not self.connected:
                await self.connect()
                if not self.connected:
                    return

            try:
                canonical, type_code, nbytes, is_bit = self._parse_tag(address)
                frame = self._build_write_frame(canonical, type_code, nbytes, is_bit, value)
                body = await self._transaction(frame)
                self._check_error(body)
            except Exception as e:
                logger.error(f"{self.name} XGT write error: {e}")

    async def close(self):
        try:
            await self.unsubscribe_datachange()
            await self._cleanup_conn()
        except Exception:
            pass
```

## 작업 2) `app/plc_drivers/driver_factory.py`에 XGT 빌더 등록
다음 3곳을 수정한다. (이미 있으면 건너뛴다)

(2-1) 파일 상단 import 구역에 추가:
```python
from app.plc_drivers.xgt_async import AsyncXGTPLC
```

(2-2) 다른 `_build_*` 함수들 옆에 빌더 함수 추가 (`_subscription_options` 헬퍼는 기존 것 재사용):
```python
def _build_xgt(config):
    return AsyncXGTPLC(
        name=_require(config, "NAME"),
        ip=_require(config, "IP"),
        port=config.get("PORT", 2004),
        tags=config.get("TAGS"),
        timeout=config.get("TIMEOUT", 3.0),
        **_subscription_options(config),
    )
```

(2-3) `DRIVER_BUILDERS` 딕셔너리에 항목 추가:
```python
    "XGT": _build_xgt,
```

※ `_require`, `_subscription_options`, `DRIVER_BUILDERS`, `create_driver`는 이미 파일에 존재한다고 가정. 없으면 같은 패턴의 기존 드라이버(예: MODBUS_TCP) 등록 방식을 그대로 따른다.

## 작업 3) `Config.json`의 `PLC_LIST`에 XGT 항목 추가
아래 항목을 추가한다. (IP/태그는 실제 환경에 맞게 사용자가 조정)
```json
{
  "TYPE": "XGT",
  "USEYN": "Y",
  "NAME": "LS_XGB_XGT",
  "IP": "192.168.0.100",
  "PORT": 2004,
  "SUBSCRIPTION": {
    "MODE": "auto",
    "ACTIVE_POLL_MS": 100,
    "IDLE_POLL_MS": 1000,
    "BURST_CYCLES": 10
  },
  "TAGS": ["%DW1001"]
}
```

## XGT 태그 표기법 (참고)
- 형식: `"%<디바이스><크기문자><주소>"` (앞의 `%`는 생략 가능)
- 크기 문자(필수): `X`(bit) / `B`(byte) / `W`(word,16bit) / `D`(dword,32bit) / `L`(lword,64bit)
- 예) `"%DW1001"`(D word 1001 = XG5000의 D01001), `"%MW100"`, `"%MX0"`, `"%DD1000"`
- 주의: 크기 문자가 없는 `"D1001"`은 오류. Modbus 표기 `"D01001"`와 혼동 금지.
- 워드 계열(W/D/L)은 부호 있는 정수로 디코딩.

## PLC 측 사전 조건 (통신 안 되면 확인)
- LS PLC의 FEnet(내장 이더넷 또는 XBL-EMTA) 파라미터에서 **"XGT 전용 서버(전용 서비스)"가 활성화**되어 TCP **2004 포트**가 열려 있어야 한다.
- Modbus 서버만 켜져 있으면 502만 열리고 2004는 닫혀 timeout 난다. (그 경우엔 MODBUS_TCP 드라이버를 사용)

## 검증 절차 (코드 작성 후 반드시 수행)
1. 서버 실행: `python server.py` → 기동 로그에 `PLC_TYPE: XGT`, `PLC_NAME: LS_XGB_XGT`가 출력되는지 확인.
2. 연결 로그: `... connected (LS XGT FEnet 192.168.0.100:2004)` 또는 연결 실패 시 backoff 재시도 로그 확인.
3. 읽기 테스트: `http://localhost:5000/plc_read?plc_name=LS_XGB_XGT&tag=%DW1001`
4. 쓰기 테스트: `http://localhost:5000/plc_write?plc_name=LS_XGB_XGT&tag=%DW1001&value=1234` 후 다시 읽어 값 확인.
5. PLC 목록에 노출되는지: `http://localhost:5000/plc_list` 에서 `LS_XGB_XGT`의 `supports_subscription`, `supports_read_tag`가 true인지 확인.
6. (실 PLC가 없으면) 최소한 import/등록 오류가 없도록 다음 명령이 예외 없이 객체를 출력하는지 확인:
   `python -c "from app.plc_drivers.driver_factory import create_driver; print(create_driver('XGT', {'NAME':'t','IP':'127.0.0.1','TAGS':['%DW1001']}))"`

문서(`CLAUDE.md`, `docs/PLC_DRIVERS.md`, `docs/CONFIG_GUIDE.md`)에 XGT 항목이 없으면 동일 톤으로 보강해줘. 단, 기능 동작이 최우선이고 문서는 부차적이다.
