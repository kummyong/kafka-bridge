# Kafka Bridge

카프카 클러스터 A(source)의 특정 토픽 메시지를 수신해서 카프카 클러스터 B(target)의 토픽으로 그대로 전달하는 브릿지 프로그램. 브로커 주소, 토픽, SASL/SSL 설정을 웹 화면에서 입력하고 시작/중지할 수 있다.

> Node.js가 익숙하지 않다면 [CODE_GUIDE.md](CODE_GUIDE.md)에서 필요한 개념부터 파일별 코드까지 차근차근 설명해뒀다.

## 사전 준비

- Node.js 18 이상 (개발은 22 버전 기준)
- 소스/타겟 카프카 클러스터에 네트워크로 접근 가능해야 함 (브로커의 `advertised.listeners`가 이 서버에서 실제로 접근 가능한 주소를 광고하는지 확인)
- 네이티브 모듈이 없는 순수 JS 의존성(kafkajs, express)이라 별도 빌드 도구(build-essential 등) 불필요

## 설치

```bash
git clone https://github.com/kummyong/kafka-bridge.git
cd kafka-bridge
npm install
```

## 실행

```bash
npm start
```

브라우저에서 `http://localhost:3000` 접속.

### 환경변수

| 변수 | 기본값 | 설명 |
|---|---|---|
| `PORT` | `3000` | 웹 UI 포트 |
| `HOST` | `127.0.0.1` | 바인딩 주소. 기본은 로컬에서만 접속 가능. 다른 PC에서 접속하려면 `0.0.0.0` (이 경우 아래 인증 설정 필수) |
| `BRIDGE_USERNAME` / `BRIDGE_PASSWORD` | (없음) | 둘 다 설정하면 웹 UI/API 전체에 HTTP Basic 인증 적용 |
| `BRIDGE_AUTO_START` | (없음) | `true`면 자동 시작이 켜진 작업(옛 설정에서 옮겨 온 작업)만 시작. 기본은 꺼짐 |
| `BRIDGE_CONFIG` | `./config.json` | 설정 파일 경로 |

```bash
HOST=0.0.0.0 BRIDGE_USERNAME=admin BRIDGE_PASSWORD='강한비밀번호' BRIDGE_AUTO_START=true npm start
```

`SIGTERM`/`SIGINT`를 받으면 컨슈머/프로듀서 연결을 정상 종료한 뒤 프로세스를 끝낸다(pm2/systemd 재시작 시 리밸런스 지연·중복 최소화).

장시간 운영할 경우 터미널을 닫아도 죽지 않도록 `pm2`나 `systemd` 서비스로 데몬화 권장:

```bash
# pm2 예시
npm install -g pm2
BRIDGE_AUTO_START=true pm2 start server.js --name kafka-bridge
pm2 save
```

## 테스트

실제 카프카 클러스터 없이 `kafkajs`를 목(mock) 처리해서 동작을 검증한다. `bridge.js`(브릿지 로직)와 `app.js`(Express API)를 대상으로 하며, 커버리지 임계값(문/브랜치/함수/라인 90% 이상)을 만족하지 못하면 `test:coverage`가 실패한다.

```bash
npm test              # 전체 테스트 실행
npm run test:coverage # 커버리지 리포트 포함 (임계값 미달 시 실패)
```

## 웹 화면에서 설정하기

1. 맨 위 한 줄에 **A 운영 (읽기만)**과 **B 받는 쪽 (쓰기)** 브로커 주소(콤마로 구분)를 입력하고(바꾸면 저장 버튼이 나옴), 필요 시 **로그인 없음/사용**을 눌러 SSL/SASL(PLAIN, SCRAM-SHA-256/512) 입력 후 저장 (여러 작업이 같은 A/B 한 쌍을 사용, 로컬 `config.json`에 저장되며 `.gitignore` 처리됨)
2. 한 줄 추가칸에 `orders > orders-mirror`처럼 입력하고 Enter → 이름과 컨슈머 그룹 ID는 자동으로 정해지며 자동 그룹 ID가 겹치면 `-2`, `-3`이 붙음. 추가칸 옆 그룹 ID 칸에 자동 이름이 보이고 고칠 수 있으며, 운영에서 이미 쓰는 그룹 ID는 넣지 않음. 작업 줄의 톱니바퀴에서 시작 위치와 원본 시각/파티션 유지는 바꾸는 즉시 저장되고, 이름·토픽·그룹 ID 변경과 삭제도 여기서 진행 (아래 "원본과의 차이" 참고)
3. 작업의 **시작** 클릭 → 브릿지가 A 토픽을 구독해서 메시지를 그대로 B 토픽으로 전달 시작 (추가나 저장만 해서는 시작되지 않음)
4. 첫 화면 대시보드에서 합계(실행 중, 건/초, 밀림)와 작업별 한 줄(상태, 최근 2분 속도 그래프, 건/초, 밀림)을 3초 주기로 확인. 작업 이름을 누르면 상세(큰 그래프, **자세히**, **최근 메시지와 로그**)가 나오고 **← 목록**으로 돌아옴
5. **중지** 클릭으로 종료 (실행 중에는 그 작업의 옵션과 주소가 잠김)

## API

| Method | Path | 설명 |
|---|---|---|
| GET | `/api/clusters` | 저장된 클러스터(source/target) 설정 조회 (비밀번호 마스킹) |
| PUT | `/api/clusters` | 클러스터 설정 저장 |
| GET | `/api/jobs` | 작업 목록 조회 |
| POST | `/api/jobs` | 작업 생성 (201) |
| PUT | `/api/jobs/:id` | 작업 수정 |
| DELETE | `/api/jobs/:id` | 작업 삭제 |
| POST | `/api/jobs/:id/start` | 작업 시작 |
| POST | `/api/jobs/:id/stop` | 작업 중지 |
| GET | `/api/jobs/:id/metrics` | 작업 메트릭 조회 |
| GET | `/api/jobs/:id/messages` | 작업 최근 처리 메시지 조회 |
| GET | `/api/jobs/:id/logs` | 작업 최근 로그 조회 |

### 작업 설정 항목 및 규칙

- 항목: `name`, `sourceTopic`, `targetTopic`, `groupId`, `startFrom`(`resume` / `latest` / `earliest`), `catchUpLimit`(기본 `1000`, `0`은 제한 없음), `preserveTimestamp`, `preservePartition`, `autoStart`
- 규칙: 그룹 ID(`groupId`)는 작업 간 중복할 수 없습니다. 실행 중인 작업은 수정하거나 삭제할 수 없습니다.
- 옛 `config.json`(v1)은 처음 저장할 때 v2 형식으로 자동 변환되며 원본 백업(`config.v1-backup*.json`)이 남습니다.

## 부하 테스트용 스크립트

`continuous-producer.js`는 소스 클러스터(`localhost:9092`, 토픽 `orders`)로 초당 10건씩 랜덤 메시지를 계속 보내는 테스트용 스크립트. 브로커 주소/토픽은 파일 상단에서 직접 수정.

```bash
node continuous-producer.js
```

## 알아두어야 할 것

- **메시지 처리 방식**: 페이로드를 역직렬화하지 않고 key/value/headers를 바이트 그대로 전달(pass-through). Java 직렬화, Spring Kafka `JsonSerializer`(`__TypeId__` 헤더 포함) 등 대부분의 포맷은 그대로 통과한다. 단, Avro/Protobuf + Schema Registry를 쓰고 A/B가 서로 다른 레지스트리를 쓰는 경우에는 스키마 ID가 안 맞을 수 있어 별도 변환 로직이 필요하다.
- **처리량**: kafkajs `eachBatch`로 컨슈머가 가져온 배치를 최대 500건씩 묶어 한 번의 `producer.send`로 보낸다. 묶음 전송이 성공할 때마다 오프셋을 확정하고 하트비트를 보낸다. 로컬 단일 브로커 테스트에서 3만 건 기준 약 4,400 msg/s(건별 전송) → 약 9만 msg/s로 개선됐다(실제 수치는 네트워크·브로커·메시지 크기에 따라 다름). 파티션 순서는 그대로 유지된다.
- **보안**: 웹 UI는 기본적으로 `127.0.0.1`에만 열린다. 외부에 열 때는 반드시 `BRIDGE_USERNAME`/`BRIDGE_PASSWORD`로 인증을 켤 것(HTTPS가 필요하면 nginx 등 리버스 프록시 뒤에 둘 것). SASL 비밀번호는 `config.json`에 평문으로 저장되지만 파일 권한은 자동으로 `600`으로 설정되며, API(`GET /api/clusters`)는 비밀번호를 절대 응답하지 않는다(`hasPassword` 플래그만 반환). 화면에서 비밀번호 칸을 비워두고 저장하면 기존 비밀번호가 유지된다.
- **시작 위치** (Source 설정, 화면에서 **시작** 버튼을 누를 때만 적용):
  | 선택 | 동작 |
  |---|---|
  | 이어서 (기본) | 그룹이 마지막으로 커밋한 위치 다음부터. 커밋 기록이 없는 파티션(새 그룹이거나, 실행 중 메시지가 한 번도 안 온 파티션)은 시작 시점의 최신 위치를 커밋해 두고 거기서부터 읽으며, 커밋 위치가 토픽 끝보다 크면 최신부터 읽고, 커밋 위치가 A의 보관 기간이 지나 지워졌으면 남은 가장 오래된 메시지로 옮겨 경고 로그를 남기고 따라잡을 때까지 `catchUpLimit`으로 속도를 제한해 보낸다. 그룹이 비어 있는 채로 Kafka의 그룹 보관 기간(기본 7일)이 지나면 저장된 위치 기록이 사라져 새 그룹처럼 최신부터 읽는다 |
  | 최신부터 | 시작 버튼을 누른 시점의 끝으로 그룹 오프셋을 옮긴다. 그 전에 쌓인 메시지는 건너뛴다 |
  | 처음부터 | 토픽에 남아 있는 가장 오래된 메시지로 그룹 오프셋을 옮긴다. 이미 보낸 메시지도 다시 보낸다(타겟에 중복). 시작할 때마다 확인을 받고, 시작할 때 쌓여 있던 메시지를 따라잡을 때까지 초당 최대 건수(`catchUpLimit`, 기본 `1000`, `0`은 제한 없음)로 보낸 뒤 제한이 풀린다(최신부터는 제한 없음) |

  `BRIDGE_AUTO_START`에 의한 자동 시작과 장애 후 kafkajs 자동 재시작은 선택과 상관없이 항상 "이어서"로 동작한다. 최신부터/처음부터는 그룹 오프셋을 옮기므로 같은 그룹 ID로 실행 중인 다른 컨슈머가 있으면 시작이 거부된다.
- **오프셋 커밋 / 전달 보장**: 타겟 전송이 실패하면 해당 메시지의 오프셋을 커밋하지 않는다(at-least-once). 따라서 실패한 메시지를 건너뛰지 않는다.
  - 타겟 클러스터 일시 장애 같은 **재시도 가능한 오류**: 컨슈머가 자동 재시작되어 같은 메시지부터 다시 전달한다(상태는 `running` 유지, 로그에 기록). 이 경우 재시도된 메시지만큼 `consumed`가 `produced`보다 커질 수 있다.
  - 메시지 크기 초과·권한 오류 같은 **재시도 불가능한 오류**: 브릿지가 `error` 상태로 멈춘다. 원인을 해결한 뒤 다시 시작하면 실패한 메시지부터 이어서 처리한다.
  - 전송 중 프로세스가 죽으면 재시작 시 일부 메시지가 중복 전달될 수 있다.
- **원본과의 차이 / 보존 옵션** (Target 설정에서 선택, 기본은 둘 다 꺼짐):
  - **원본 timestamp 유지** 끔: 타겟에서 전송 시각이 새로 찍힌다. 켜면 원본 메시지의 timestamp를 그대로 쓴다. 단, 오래된 메시지를 옮기면 타겟 토픽의 시간 기준 보존 정책(`retention.ms`)에 걸려 곧바로 삭제될 수 있고, 브로커의 `message.timestamp.*` 설정에 따라 거부될 수 있다.
  - **원본 파티션 번호 유지** 끔: 타겟 파티션은 key 해시로 다시 정해진다(파티션 수가 다르거나 key가 없는 메시지는 원본 배치와 달라짐). 켜면 소스와 같은 파티션 번호로 보낸다. 시작할 때 타겟 토픽의 파티션 수가 소스 이상인지 확인하고, 부족하면 시작을 거부한다.
