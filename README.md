# Google AI LLM 모듈

이 프로젝트는 Node.js 기반의 백엔드 애플리케이션으로, 다양한 기능을 제공합니다. TypeScript로 개발되었으며, 다음과 같은 주요 기술 스택을 활용합니다:

## 주요 기능 및 기술 스택

*   **웹 프레임워크**: Express.js를 사용하여 RESTful API를 구축합니다.
*   **데이터베이스**: MongoDB를 사용하여 데이터를 저장하고 관리합니다.
*   **메시지 큐**: RabbitMQ (amqplib)를 통해 비동기 메시징 및 작업 처리를 수행합니다.
*   **캐싱/데이터 스토어**: Redis (ioredis)를 활용하여 고성능 캐싱 및 세션 관리를 지원합니다.
*   **로깅**: Winston을 사용하여 애플리케이션 로그를 체계적으로 관리합니다. (winston-daily-rotate-file을 통한 일별 로그 파일 관리)
*   **파일 업로드**: Multer를 사용하여 파일 업로드 기능을 처리합니다.
*   **CSV 처리**: `csv-parser`와 `csv-stringify`를 사용하여 CSV 파일 파싱 및 생성을 지원합니다.
*   **이메일 전송**: Nodemailer를 사용하여 이메일 알림 및 기타 이메일 관련 기능을 구현합니다.
*   **CORS**: `cors` 미들웨어를 사용하여 교차 출처 리소스 공유를 관리합니다.
*   **개발 도구**: `ts-node`와 `nodemon`을 사용하여 개발 편의성을 높입니다.

## 프로젝트 구조

*   `src/`: 소스 코드 디렉토리
    *   `configs.ts`: 애플리케이션 설정 파일
    *   `index.ts`: 애플리케이션 진입점
    *   `logger.ts`: 로깅 설정 및 유틸리티
    *   `taskScheduler.ts`: 작업 스케줄러 관련 로직 (추정)
    *   `logs/`: 로그 파일 저장 디렉토리 (런타임 생성)
*   `dist/`: TypeScript 컴파일 후 JavaScript 파일이 생성되는 디렉토리
*   `uploads/`: 파일 업로드 저장 디렉토리 (추정)
*   `logs/`: 애플리케이션 로그 저장 디렉토리

## 시작하기

### 의존성 설치

```bash
npm install
```

### 빌드

```bash
npm run build
```

### 실행

```bash
npm start
```

### 개발 모드 실행 (nodemon)

```bash
npm run dev
```