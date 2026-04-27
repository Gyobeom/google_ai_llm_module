# Google AI LLM 모듈

Node.js + TypeScript 기반 백엔드 서비스입니다.  
CSV 파일을 업로드해 LLM 작업 요청을 생성하고, 요청별 상태를 Redis/MongoDB에 저장하며, 결과를 CSV로 다운로드할 수 있습니다.

## 주요 기능

- CSV 업로드 기반 LLM 요청 접수 (`/api/llm-request`)
- 요청 단위 UUID 발급 및 상태 추적
- MongoDB 컬렉션(요청 UUID 단위) 저장
- RabbitMQ 큐(`llm-data-queue`)로 비동기 메시지 발행
- Redis 기반 진행률/상태 관리 및 사용자(이메일) 인덱싱
- 완료 시 이메일 발송(백그라운드 스케줄러)
- 결과/오류 결과 페이지네이션 조회
- 처리 완료 결과 CSV 다운로드

## 기술 스택

- Express 5, TypeScript
- MongoDB (`mongodb`)
- Redis (`ioredis`)
- RabbitMQ (`amqplib`)
- Multer (대용량 파일 업로드, 최대 10GB)
- `csv-parser`, `csv-stringify`, `iconv-lite`
- Winston + `winston-daily-rotate-file`
- Nodemailer

## 실행 전 준비사항

로컬 기준으로 아래 서비스가 실행 중이어야 합니다.

- MongoDB: `mongodb://localhost:27017`
- Redis: `127.0.0.1:6379` (기본)
- RabbitMQ: `amqp://localhost`

기본 서버 포트는 `3001`입니다.

## 시작하기

### 1) 의존성 설치

```bash
npm install
```

### 2) 환경 변수 설정

```bash
cp .env.example .env
```

`.env`에 실제 운영/개발 값을 채워주세요.

### 환경 변수 목록

| 변수명 | 기본값 | 설명 |
|---|---|---|
| `PORT` | `3001` | API 서버 포트 |
| `MONGO_URL` | `mongodb://localhost:27017` | MongoDB 연결 URL |
| `MONGO_DB_NAME` | `llm_results` | MongoDB 데이터베이스 이름 |
| `RABBITMQ_URL` | `amqp://localhost` | RabbitMQ 연결 URL |
| `RABBITMQ_QUEUE` | `llm-data-queue` | 메시지 발행 큐 이름 |
| `REDIS_HOST` | `127.0.0.1` | Redis 호스트 |
| `REDIS_PORT` | `6379` | Redis 포트 |
| `MAIL_SERVICE` | `gmail` | Nodemailer 서비스 이름 |
| `MAIL_USER` | 없음 | 메일 발신 계정 |
| `MAIL_PASS` | 없음 | 메일 앱 비밀번호(또는 SMTP 비밀번호) |
| `MAIL_RECEIVER_EMAIL` | 없음 | 기본 수신자 이메일 |
| `DASHBOARD_URL` | `http://localhost:5173` | 완료 알림 메일에 포함되는 대시보드 URL |

> `MAIL_USER`, `MAIL_PASS`는 민감 정보이므로 절대 Git에 커밋하지 마세요.

### 3) 개발 모드 실행

```bash
npm run dev
```

### 4) 빌드 후 실행

```bash
npm run build
npm start
```

## 프로젝트 구조

- `src/index.ts`: API 서버 진입점 및 라우트 정의
- `src/taskScheduler.ts`: 주기적 상태 점검/완료 메일 발송/취소 요청 정리
- `src/logger.ts`: 콘솔 + 일별 파일 로그 설정
- `src/configs.ts`: 메일/모니터링 관련 설정
- `dist/`: 빌드 산출물
- `uploads/`: 업로드 임시 파일 저장 경로(런타임 생성)
- `logs/`: 애플리케이션 로그 저장 경로(런타임 생성)

## API 요약

### 1) 헬스 체크

- `GET /`
- 응답: `Hello World!`

### 2) LLM 요청 생성

- `POST /api/llm-request` (`multipart/form-data`)
- 필드:
  - `file`: CSV 파일 (필수)
  - `apiKey`, `name`, `memo`, `prompt`, `email`
- 동작:
  - UUID 생성
  - Redis 해시 상태 초기화 (`pending`)
  - 메타데이터를 MongoDB에 저장
  - CSV를 읽어 배치(100건) 단위로 MongoDB 저장 + RabbitMQ 발행
- 응답 예시:

```json
{
  "message": "LLM 요청이 처리되었고 데이터가 저장되었습니다.",
  "uuid": "생성된-uuid"
}
```

### 3) 요청 취소

- `POST /api/llm-request/cancel`
- Body: `{ "uuid": "..." }`
- 동작: Redis 상태를 `cancel`로 변경

### 4) 요청 상태 조회

- `GET /api/llm-request/status?uuid=...&page=1&limit=10&result_status=success`
- 쿼리:
  - `uuid` (필수)
  - `page`, `limit` (기본 1, 10)
  - `result_status` (`success`면 성공 결과, 그 외는 오류 결과 조회)
- 응답:
  - 진행 수치(`processed_tasks`, `error_tasks`, `cancel_tasks`, `total_tasks`)
  - 상태(`pending`, `success`, `cancel` 등)
  - Mongo 결과 목록 및 페이지네이션 정보

### 5) 결과 CSV 다운로드

- `GET /api/llm-request/download-csv/:uuid`
- MongoDB의 `result` 필드가 있는 문서를 CSV 스트리밍 반환

### 6) 사용자 요청 목록 조회

- `GET /api/user/info?name=...&email=...`
- 이메일 인덱스(`email:{email}`) 기반 UUID 목록 조회 후 `name`으로 필터링

### 7) 요청 삭제

- `DELETE /api/llm-request/delete`
- Body: `{ "email": "...", "uuid": "..." }`
- 조건: Redis 상태가 `success`여야 삭제 허용
- 동작: Redis 해시 삭제 + 이메일 Set 멤버 제거 + MongoDB 컬렉션 드롭

## 데이터 처리 흐름

1. 클라이언트가 CSV 업로드와 요청 메타데이터 전송
2. 서버가 UUID 발급 후 Redis 상태 초기화
3. CSV를 읽어 문서화 후 MongoDB에 배치 저장
4. 동일 문서를 RabbitMQ 큐로 발행
5. 백그라운드 태스크가 완료 상태를 감시하고 완료 메일 전송

## 로그

- 경로: `logs/application-%DATE%.log`
- 보관: 14일, 파일당 최대 20MB, 압축 보관
- 콘솔 로그도 함께 출력

## 주의사항

- 민감 정보(DB/Queue/메일 계정/비밀번호)는 반드시 `.env`로 관리하고 저장소에는 커밋하지 마세요.
- 기본 환경 변수 템플릿은 `.env.example`을 참고하세요.
- 기존에 코드에 노출된 비밀번호/토큰이 있었다면 즉시 폐기(회전) 후 새 값으로 교체하세요.