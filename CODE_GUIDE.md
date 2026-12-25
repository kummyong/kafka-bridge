# 코드 설명 문서

Node.js를 잘 몰라도 이 프로젝트 코드를 읽을 수 있도록, 필요한 개념부터 파일 하나하나까지 설명한다.

## 목차

1. [먼저 알아야 할 Node.js/JS 개념](#1-먼저-알아야-할-nodejsjs-개념)
2. [프로젝트 구조](#2-프로젝트-구조)
3. [파일별 상세 설명](#3-파일별-상세-설명)
4. [전체 동작 흐름](#4-전체-동작-흐름)
5. [자주 헷갈리는 부분 Q&A](#5-자주-헷갈리는-부분-qa)

---

## 1. 먼저 알아야 할 Node.js/JS 개념

### Node.js가 뭔가

브라우저 밖에서 자바스크립트를 실행하게 해주는 런타임. 이 프로젝트에서는 웹서버(Express)와 카프카 클라이언트(kafkajs)를 자바스크립트로 돌리는 데 쓴다.

### `package.json` / `npm` / `node_modules`

- **`package.json`**: 이 프로젝트의 이름, 실행 스크립트(`npm start` 등), 필요한 외부 라이브러리 목록을 적어둔 설정 파일. Java의 `pom.xml`, Python의 `requirements.txt`와 비슷한 역할.
- **`npm install`**: `package.json`에 적힌 라이브러리들을 내려받아 `node_modules/` 폴더에 설치한다. `node_modules/`는 용량이 크고 언제든 재생성 가능해서 git에는 올리지 않는다(`.gitignore` 처리됨).
- **`npm start`**: `package.json`의 `scripts.start`에 적힌 명령(`node server.js`)을 실행한다.

### `require` / `module.exports` — 파일 간 코드 공유

```js
// bridge.js 맨 아래
module.exports = KafkaBridge;

// server.js
const KafkaBridge = require('./bridge');
```

`require('./bridge')`는 `bridge.js` 파일을 불러와서, 그 파일이 `module.exports`에 넣어둔 것(여기서는 `KafkaBridge` 클래스)을 가져오는 것. import/export라고 생각하면 된다.

### 콜백 → Promise → `async`/`await`

카프카 연결, 파일 읽기, HTTP 요청처럼 "시간이 걸리는 작업"은 결과가 나중에 도착한다. 이걸 다루는 문법이 `async`/`await`다.

```js
async function example() {
  await producer.connect(); // 연결이 끝날 때까지 여기서 기다린다(그동안 다른 코드는 안 멈춘다)
  console.log('연결 완료');
}
```

- 함수 앞에 `async`를 붙이면 그 함수는 "결과가 나중에 나오는 값"(Promise)을 반환하는 함수가 된다.
- 그 함수 안에서 `await 어떤작업()`을 쓰면, 그 작업이 끝날 때까지 "이 함수 안에서만" 기다린다. (서버 전체가 멈추는 게 아니라, 그 사이에 다른 요청도 동시에 처리될 수 있다 — 이게 Node.js의 핵심 특징인 "논블로킹".)
- 실패하면 `try { ... } catch (err) { ... }`로 잡는다. 이 프로젝트 곳곳에 있는 `try/catch`가 이 용도.

### `Buffer`

카프카 메시지의 key/value는 문자열이 아니라 **바이트 데이터(`Buffer`)**로 온다. 화면에 보여주려면 `.toString('utf-8')`로 문자열 변환이 필요하다 ([bridge.js](bridge.js)의 `toPreview` 함수가 이 역할).

### `EventEmitter` — "이벤트 발생 → 구독자에게 알림" 패턴

```js
class KafkaBridge extends EventEmitter { ... }

bridge.on('log', (line) => { /* line이 생길 때마다 실행됨 */ });
bridge.emit('log', '뭔가 로그');
```

`KafkaBridge`는 로그가 생길 때마다 `'log'`라는 이벤트를 쏘고(`emit`), 이걸 듣고 있는 쪽(`jobManager.js`)이 받아서 작업별 로그 배열에 쌓는다. 라디오 방송(emit)과 청취자(on) 관계라고 보면 된다.

### Express — 웹서버 프레임워크

```js
app.get('/api/jobs', (req, res) => {
  res.json({ jobs });
});
```

`GET /api/jobs` 요청이 오면 이 함수가 실행되고, `res.json(...)`으로 JSON 응답을 돌려준다. `req`는 들어온 요청, `res`는 나갈 응답.

---

## 2. 프로젝트 구조

```
kafka-bridge/
├── server.js          # 진입점: 실제 서버를 켜는 파일 (npm start가 실행하는 파일)
├── app.js             # Express 앱 조립 (API 라우트 전부 여기 있음)
├── jobManager.js      # 작업별 KafkaBridge, 시작/중지/현황/로그(300줄) 관리
├── groupOffsets.js    # 그룹 시작 위치 저장(취소·시간 초과 지원)
├── kafkaErrors.js     # 토픽 권한 오류 안내 변환
├── jobStore.js        # config.json(버전 2) 읽기, 검사, 저장, 비밀번호 마스킹
├── bridge.js          # 핵심 로직: A 클러스터 소비 → B 클러스터 전송
├── metrics.js         # 초당 전달과 15분 기록 계산
├── public/            # 브라우저에서 보는 웹 화면
│   ├── index.html
│   ├── dashboard.js   # 고른 작업의 현황 카드와 그래프 (3초마다 metrics 조회)
│   └── app.js         # 작업 목록, 탭, 설정, 로그 (3초마다 GET /api/jobs)
├── config.json        # 저장된 설정 (git에는 안 올라감, 로컬에만 생김)
├── __mocks__/kafkajs.js  # 테스트용 카프카 가짜(mock) 구현
├── test/
│   ├── bridge.test.js           # bridge.js 테스트
│   ├── bridge.lifecycle.test.js # bridge.js 수명 주기 테스트
│   ├── groupOffsets.test.js     # groupOffsets.js 테스트
│   ├── kafkaErrors.test.js      # kafkaErrors.js 테스트
│   ├── jobStore.test.js         # jobStore.js 테스트
│   ├── jobManager.test.js       # jobManager.js 테스트
│   ├── metrics.test.js          # metrics.js 테스트
│   └── app.test.js              # app.js(API) 테스트
└── continuous-producer.js # 부하 테스트용 스크립트 (테스트 대상 코드 아님)
```

**주의**: `public/app.js`와 최상위 `app.js`는 이름은 같지만 완전히 다른 파일이다.
- `public/app.js` → 브라우저(웹 화면)에서 실행됨
- `app.js` → 서버(Node.js)에서 실행됨

---

## 3. 파일별 상세 설명

### 3.1 `bridge.js` — 핵심 로직

카프카 A 클러스터의 토픽을 구독해서 메시지가 오면 그대로 B 클러스터의 토픽으로 보내는 클래스.

```js
class KafkaBridge extends EventEmitter {
  constructor() {
    super();
    this.status = 'stopped';                                    // 현재 상태
    this.stats = { consumed: 0, produced: 0, errors: 0, startedAt: null }; // 처리 통계
    this.recentMessages = [];                                    // 최근 처리한 메시지 20건
  }
```

`start(config)` 메서드가 하는 일, 순서대로:

1. `config.source`/`config.target`으로 카프카 클라이언트 두 개를 만든다 (`buildKafkaConfig`가 brokers/ssl/sasl 옵션을 kafkajs가 이해하는 형태로 변환).
2. **타겟(B) 쪽에 producer(메시지 보내는 역할)를 연결**한다.
3. **원본 파티션 번호 유지** 옵션이 켜져 있으면 `checkPartitionCounts`로 소스/타겟 토픽의 파티션 수를 비교한다(타겟이 적으면 시작 실패).
4. **시작 위치를 준비한다** (`prepareGroupOffsets`). 컨슈머가 그룹에 들어가기 전에 kafkajs의 admin API로 그룹의 커밋 오프셋을 정리한다.
   - `latest`/`earliest`: 모든 파티션을 토픽의 끝/처음으로 옮긴다.
   - `resume`: 이미 커밋된 파티션 중 범위 안의 것은 그대로 둔다. 커밋 위치가 보관 기간이 지나 지워졌으면(`커밋 < low`) 남은 가장 오래된 메시지(`low`)로 옮기고 `WARNING` 로그를 남긴다(실행 중 읽던 위치가 지워졌을 때도 `low`부터 읽되 속도 제한은 새로 걸지 않는다). 커밋 위치가 토픽 끝보다 크면(`커밋 > high`) 최신(`high`)으로 옮긴다. 커밋 기록이 없는 파티션만 지금의 끝 위치로 커밋해 둔다. 이렇게 하지 않으면 kafkajs는 기록 없는 파티션을 나중에 재시작할 때 "그때의 최신"으로 처리해서, 멈춰 있던 동안 그 파티션에 쌓인 메시지를 건너뛴다.
   - 시작 위치는 `bridge.start(config, { startFrom, catchUpLimit })`의 두 번째 인자로 받는다. 작업의 **시작** 버튼(`POST /api/jobs/:id/start`)만 설정된 시작 위치와 `catchUpLimit`을 넘기고, `server.js`의 자동 시작(`BRIDGE_AUTO_START=true`)은 `autoStart`가 켜진 작업만 항상 `resume`으로 시작한다.
   - `earliest`일 때나 `resume`에서 지워진 위치를 `low`로 옮긴 파티션이 있을 때, 또는 `resume`에서 시작 시점의 밀린 양(모든 파티션의 `high - 읽기 시작할 위치` 합)이 `catchUpLimit × 10`보다 많을 때 `catchUpLimit`(기본 `1000`, `0`은 제한 없음)이 켜져 있으면 시작 시점의 파티션별 목표 오프셋을 기록해 두고, 따라잡을 때까지 초당 최대 건수를 지키도록 200ms씩 기다리며 `heartbeat()`를 보내 그룹에서 쫓겨나지 않게 한다. 모든 파티션이 목표 오프셋에 닿으면 제한이 풀린다(이때 `catchUpActive`가 `true`, `latest`와 지워진 파티션이 없고 밀린 양이 `catchUpLimit × 10` 이하인 `resume`은 제한 없음).
5. **소스(A) 쪽에 consumer(메시지 받는 역할)를 연결**하고 지정한 토픽을 구독한다.
6. 컨슈머에 `CRASH` 이벤트 리스너를 단다(`handleCrash`). kafkajs가 컨슈머를 재시작하면 로그만 남기고, 재시작을 포기하면 상태를 `error`로 바꾸고 연결을 정리한다.
7. `consumer.run({ eachBatch: ... })`로 "메시지 묶음이 도착할 때마다 실행할 함수"(`forwardBatch`)를 등록한다. 이게 이 프로그램의 심장부:

```js
async forwardBatch(target, { batch, resolveOffset, heartbeat, isRunning, isStale }) {
  for (/* batch.messages를 최대 500건씩 잘라서 */) {
    if (!isRunning() || isStale()) return;   // 중지·리밸런스 중이면 그만둔다
    try {
      await this.producer.send({
        topic: target.topic,
        messages: chunk.map((m) => toOutgoing(m, batch.partition, target)),
      });
    } catch (err) {
      this.stats.errors += chunk.length;
      throw err;                       // 다시 던져야 kafkajs가 이 오프셋들을 커밋하지 않는다
    }
    this.stats.produced += chunk.length;
    resolveOffset(lastOffsetOfChunk);  // 여기까지는 처리 완료로 확정
    await heartbeat();                 // 큰 배치 처리 중에도 그룹에서 쫓겨나지 않게
  }
}
```

**왜 메시지 1건씩이 아니라 묶음인가?** 메시지마다 `send`를 기다리면 브로커 왕복 시간만큼 매번 대기한다. 묶어서 보내면 왕복 1번에 수백 건을 보낼 수 있어 처리량이 크게 올라간다.

**`eachBatchAutoResolve: false`의 의미:** kafkajs가 배치를 알아서 "처리 완료"로 표시하지 않고, 코드가 `resolveOffset`을 호출한 지점까지만 커밋하게 한다. 전송에 성공한 묶음까지만 확정되므로, 중간에 실패해도 앞부분은 다시 보내지 않고 실패한 묶음부터 재시도한다.

**왜 에러를 다시 던지나?** 에러를 삼켜버리면 kafkajs가 배치를 처리 완료로 보고 넘어가서, 전송에 실패한 메시지가 영영 사라진다. 다시 던지면 kafkajs가 같은 메시지부터 재시도하거나(재시작), 컨슈머를 멈춘다(`error` 상태). 어느 쪽이든 메시지가 조용히 유실되지는 않는다.

`toOutgoing`은 보낼 메시지를 만든다. 기본은 key/value/headers만 복사하고, Target 설정에서 옵션을 켜면 원본 `timestamp`와 `partition` 번호도 함께 넣는다.

메시지를 역직렬화(JSON 파싱 등)하지 않고 `key`/`value`/`headers`를 받은 그대로 전달한다 — 이게 어떤 포맷(JSON, Avro, 순수 바이트 등)이든 그대로 통과시킬 수 있는 이유.

`stop()`은 반대로 consumer와 producer의 연결을 끊는다(`disconnectClients`). 하나가 끊기다 실패해도 나머지는 계속 끊는다. `start()`가 아직 진행 중일 때 `stop()`이 호출되면, 연결과 조회는 바로 취소하고(늦게 이어진 연결은 뒤에서 닫는다) 그룹 참여는 자리를 제대로 비우도록 최대 5초(`joinGraceMs`) 기다린 뒤 끊는다(그래서 "중지했는데 running이 되는" 문제가 없다).

### `groupOffsets.js`, `kafkaErrors.js` — 시작 위치 저장과 권한 안내

- `groupOffsets.js`의 `commitGroupOffsets`는 kafkajs의 `setOffsets`가 안쪽 오류를 제대로 알려 주지 않는 문제를 피하기 위해, 멈춰 둔(pause) 임시 소비자가 그룹에 참여해 파티션별 시작 위치를 한 번에 저장한 뒤 연결된 `admin`으로 다시 읽어 실제로 저장됐는지 확인한다.
- 저장과 확인 과정에는 `signal`(중지 신호)과 기본 60초(`timeoutMs`) 시간 제한을 적용한다. 그룹에 참여한 뒤 중지하면 자리를 비우고 끝내며, 응답이 없으면 최대 5초(`leaveGraceMs`)만 기다린다. 저장이 막혀 있으면 그 시간의 80%까지만 기다리고 그룹에서 나가 재시도를 멈춘다. 이미 보낸 저장 요청은 취소할 수 없으므로, 중지나 실패로 끝났을 때 위치가 옮겨졌거나 결과를 알 수 없으면 오류의 `commitState`로 알리고, 브릿지가 실행되기 전에 시작이 끝나면(저장 성공 뒤의 연결 실패나 중지 포함) `bridge.js`가 로그에 경고를 남긴다.
- 코디네이터 오류로 다시 시도할 때도 처음 조회한 "최신" 위치(`position.latest`)와 그룹에 저장돼 있던 위치(`position.committed`)를 쓴다. 다시 조회하면 그 사이에 들어온 메시지를 건너뛰거나, 실패한 시도가 저장한 위치를 원래 위치로 착각해 삭제 경고와 속도 제한이 빠진다.
- `kafkaErrors.js`의 `withTopicGuide`는 오류와 `cause`(최대 5단계)를 따라가며 `TOPIC_AUTHORIZATION_FAILED`를 찾으면, A(읽기)/B(쓰기)에 맞는 한국어 안내 `Error`(`isTopicGuide: true`, `cause`는 원래 오류)로 감싸 돌려준다.
- 이미 `isTopicGuide`가 `true`이거나 해당 없는 오류, `null` 입력은 던지지 않고 그대로 돌려준다.

### 3.2 `jobStore.js` — 설정 파일 관리

`config.json`(버전 2: `clusters`, `jobs`)을 읽고, 검사하고, 저장하는 모듈.

- 여러 작업이 같은 A/B 클러스터 한 쌍(`clusters`)을 쓰고, 작업별 설정(`name`, `sourceTopic`, `targetTopic`, `groupId`, `startFrom`, `catchUpLimit`, `preserveTimestamp`, `preservePartition`, `autoStart`)은 `jobs`에 담긴다.
- 옛 형식(v1)은 메모리에서 첫 작업(`job-1`)으로 바꿔 읽고, 처음 저장할 때 원본을 `config.v1-backup.json`으로 남긴다.
- `maskCluster`로 비밀번호를 가린 객체(`hasPassword` 플래그만 포함)를 만들어 API가 비밀번호를 내보내지 않게 한다.

### 3.3 `jobManager.js` — 여러 작업 관리

작업마다 `KafkaBridge` 인스턴스를 하나씩 두고, 작업별 시작·중지·현황·로그(작업마다 300줄)를 관리한다.

- 실행 중인 작업이 있을 때 그 작업의 수정·삭제나 클러스터 연결 변경 요청이 오면 `409` 오류로 막는다.

### 3.4 `metrics.js` — 지표 계산

초당 전달 건수와 최근 15분 기록을 계산한다.

### 3.5 `app.js` — API 서버 조립

`createApp({ manager, staticDir, auth })` 함수 하나가 전부다. 인자로 `manager` 등을 받아서 Express 앱을 만들어 반환한다. (이렇게 인자로 받게 만든 이유는 테스트에서 진짜 카프카·진짜 파일 대신 가짜를 주입하기 위해서 — 3.8절 참고.)

라우트(=URL별 처리 함수) 목록:

| 라우트 | 하는 일 |
|---|---|
| `GET /api/clusters` | 저장된 A/B 클러스터 설정 조회 (비밀번호 마스킹) |
| `PUT /api/clusters` | 클러스터 설정 저장 (비밀번호가 비면 기존 유지, 실행 중 작업이 있으면 409) |
| `GET /api/jobs` | 작업 목록과 각 작업 상태·지표 조회 |
| `POST /api/jobs` | 작업 추가 (`201 { job }`) |
| `PUT /api/jobs/:id` | 작업 수정 (안 보낸 항목은 유지, 실행 중이면 409) |
| `DELETE /api/jobs/:id` | 작업 삭제 (실행 중이면 409) |
| `POST /api/jobs/:id/start` | 작업 시작 |
| `POST /api/jobs/:id/stop` | 작업 중지 |
| `GET /api/jobs/:id/metrics` | 작업 메트릭 조회 |
| `GET /api/jobs/:id/messages` | 작업 최근 처리 메시지 조회 |
| `GET /api/jobs/:id/logs` | 작업 최근 로그(300줄) 조회 |

`app.use(express.static(staticDir))`는 `public/` 폴더 안의 `index.html`, `dashboard.js`, `app.js`를 브라우저가 그냥 파일처럼 받아갈 수 있게 해주는 설정.

### 3.6 `server.js` — 진입점

`app.js`의 `createApp({ manager, staticDir, auth })`를 호출하고, 실제로 포트를 열어 서버를 띄운다. `npm start`가 실행하는 파일이 이것. 추가로 하는 일:

- `HOST`(기본 `127.0.0.1`)에만 바인딩하고, `BRIDGE_USERNAME`/`BRIDGE_PASSWORD`가 있으면 `createApp`에 `auth`로 넘겨 Basic 인증을 켠다.
- 브릿지 로그를 콘솔에도 출력한다(pm2 로그에서 볼 수 있게).
- 서버를 켜기만 해서는 아무 작업도 시작하지 않는다. `BRIDGE_AUTO_START=true`일 때만 `autoStart`가 켜진 작업을 항상 `resume`으로 시작한다.
- `SIGTERM`/`SIGINT`를 받으면 연결을 정상 종료한 뒤 프로세스를 끝낸다.

### 3.7 `public/index.html` + `public/dashboard.js` + `public/app.js` — 웹 화면

브라우저에서 실행되는 순수 HTML/CSS/JS. 특별한 프레임워크 없이 `fetch()`로 서버의 `/api/*`를 호출한다. `dashboard.js`가 먼저, `app.js`가 나중에 로드된다.

- `public/app.js`: 첫 화면 대시보드(맨 위 A/B 주소와 **로그인 없음/사용** SSL/SASL 입력, 합계, 한 줄 추가칸, 작업별 한 줄과 톱니바퀴 설정/삭제, 작업별 작은 속도 그래프), 상세 화면(**자세히**, **최근 메시지와 로그**, **← 목록**), 3초마다 `GET /api/jobs` 호출(`recentRates` 포함)을 맡는다.
- `public/dashboard.js`: `window.JobDashboard = { setJob(idOrNull) }`를 제공하고, 상세 화면의 숫자와 큰 그래프만 맡아 3초마다 `/api/jobs/:id/metrics`를 호출한다.

```js
async function refreshJobs() {
  const res = await fetch('/api/jobs');
  const data = await res.json();
  // 받아온 목록으로 각 작업의 상태 배지, 건/초, 밀림 등을 갱신
}
setInterval(refreshJobs, 3000); // 3초마다 반복
```

사용자가 작업의 **시작** 또는 **전체 시작** 확인 버튼을 누를 때만 `POST /api/jobs/:id/start`를 부른다. 화면을 열거나 조회·저장·작업 추가만 해서는 절대 시작하지 않는다. **전체 중단**은 확인 없이 진행 중인 전체 시작을 취소하고 실행 중·시작 중인 작업에 `POST /api/jobs/:id/stop`을 보낸다.

### 3.8 `__mocks__/kafkajs.js` + `test/*.test.js` — 테스트

진짜 카프카 서버 없이 코드를 검증하기 위해 `kafkajs` 라이브러리를 가짜로 대체한다.

```js
jest.mock('kafkajs'); // 이 줄이 있으면, 테스트 안에서 require('kafkajs')는
                       // 진짜 라이브러리 대신 __mocks__/kafkajs.js를 가져온다
```

가짜 `Kafka` 클래스는 실제로 네트워크에 연결하지 않고, `connect()`/`send()` 등을 호출하면 즉시 "성공했다"는 가짜 Promise를 돌려준다. 테스트에서는 이 가짜 producer/consumer를 붙잡아서:

- `consumer.eachBatch(...)`를 테스트 코드가 직접 호출해서 "메시지 묶음이 도착한 상황"을 흉내내고
- `producer.send`가 호출됐는지, 어떤 인자로 호출됐는지 확인한다

`test/app.test.js`는 `supertest`라는 라이브러리로 실제 포트를 열지 않고도 `GET /api/jobs` 같은 HTTP 요청을 코드로 직접 날려서 응답을 검증한다.

```bash
npm test              # 테스트만 실행
npm run test:coverage # 커버리지(코드가 테스트로 얼마나 검증됐는지) 리포트까지 출력
```

### 3.9 `continuous-producer.js` — 부하 테스트 도구

애플리케이션 코드가 아니라, 소스 클러스터(`localhost:9092`)로 초당 10건씩 랜덤 메시지를 계속 보내주는 개발용 스크립트. `node continuous-producer.js`로 직접 실행.

---

## 4. 전체 동작 흐름

### 메시지가 A에서 B로 가는 흐름

```mermaid
sequenceDiagram
    participant A as Cluster A (source topic)
    participant Bridge as bridge.js (consumer + producer)
    participant B as Cluster B (target topic)

    A->>Bridge: 메시지 묶음 도착 (eachBatch 콜백 실행)
    Bridge->>Bridge: 최대 500건씩 잘라서 stats.consumed 증가, 미리보기 생성
    Bridge->>B: producer.send(묶음 전체, 같은 key/value/headers)
    B-->>Bridge: 전송 성공/실패
    Bridge->>Bridge: 성공이면 resolveOffset + heartbeat, 실패면 에러를 다시 던짐(커밋 안 됨)
```

### 웹 화면에서 설정을 바꾸는 흐름

```mermaid
sequenceDiagram
    participant Browser as 브라우저 (public/app.js)
    participant Server as app.js (Express)
    participant Manager as jobManager.js
    participant Store as jobStore.js (config.json)
    participant Bridge as bridge.js

    Browser->>Server: PUT /api/clusters { source, target }
    Server->>Manager: 실행 중 작업 없으면 검사 후 저장 요청
    Manager->>Store: config.json(v2) 저장
    Server-->>Browser: 200 OK

    Browser->>Server: PUT /api/jobs/:id (또는 POST /api/jobs)
    Server->>Manager: 작업 설정 검사 후 저장 요청
    Manager->>Store: config.json(v2) 저장
    Server-->>Browser: 200/201 { job }

    Note over Browser,Server: 사용자가 시작 버튼을 눌렀을 때만 실행
    Browser->>Server: POST /api/jobs/:id/start
    Server->>Manager: 해당 작업 시작 요청
    Manager->>Bridge: bridge.start(config)
    Bridge-->>Manager: 연결 완료
    Server-->>Browser: 200 OK { ok: true, status: { status: "running", ... } }
```

---

## 5. 자주 헷갈리는 부분 Q&A

**Q. `app.js`가 왜 두 개(최상위, `public/` 안)인가요?**
하나는 서버용, 하나는 브라우저용. 서로 참조하지 않는 완전히 별개 파일이다. (혼동을 줄이려면 `public/app.js`를 `public/client.js`로 이름을 바꿔도 되는데, 지금은 그대로 유지 중.)

**Q. `config.json`이 왜 git에 없나요?**
카프카 접속 정보(특히 비밀번호)가 담기기 때문에 `.gitignore`로 제외했다. 서버를 새로 클론한 환경에서는 웹 화면에서 다시 입력하고 "설정 저장"을 눌러야 파일이 생긴다.

**Q. `async function`인데 왜 `await` 없이 쓰는 곳도 있나요?**
`app.post('/api/jobs/:id/stop', async (req, res) => { await ... })`처럼, 함수 안에서 시간이 걸리는 작업을 기다려야 할 때만 `await`을 쓴다. 함수 자체를 `async`로 선언해야 그 안에서 `await`을 쓸 수 있다는 규칙 때문에 붙어있는 것.

**Q. 테스트에서 진짜 카프카가 필요 없나요?**
필요 없다. `jest.mock('kafkajs')`로 가짜 라이브러리를 쓰기 때문에 카프카 서버 없이도 `npm test`가 동작한다. 다만 이건 "코드가 의도한 대로 동작하는가"만 검증하는 것이고, 실제 카프카 클러스터와 잘 붙는지는 [README.md](README.md)에 설명된 대로 직접 두 클러스터를 띄워서 확인해야 한다.
