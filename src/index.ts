import express, { Request, Response } from 'express';
import multer from 'multer';
import { MongoClient } from 'mongodb';
import fs from 'fs';
import csv from 'csv-parser';
import iconv from 'iconv-lite';
import logger from './logger';
import amqp from 'amqplib';
import Redis from 'ioredis';
import startBackgroundTask from './taskScheduler';
import cors from 'cors';
import { stringify } from 'csv-stringify';
import crypto from 'crypto';
import { configs } from './configs';


const app = express();
const port = configs.server.port;
app.use(express.json({ limit: '10gb' }));
app.use(express.urlencoded({ extended: true, limit: '10gb' }));
app.use(cors());
const upload = multer({
  dest: 'uploads/',
  limits: {
    fileSize: 1024 * 1024 * 1024 * 10 // 10GB
  }
});

// MongoDB Connection URL
const mongoUrl = configs.mongo.url;
const dbName = configs.mongo.dbName;

// RabbitMQ Connection URL and Queue Name
const rabbitmqUrl = configs.rabbitmq.url;
const queueName = configs.rabbitmq.queueName;

// Redis Client
const redis = new Redis({
  host: configs.redis.host,
  port: configs.redis.port,
});

// MongoDB 클라이언트를 전역으로 관리
let mongoClient: MongoClient | null = null;

const getMongoClient = async (): Promise<MongoClient> => {
  if (!mongoClient) {
    mongoClient = new MongoClient(mongoUrl, {
      maxPoolSize: 20, // 연결 풀 크기
      minPoolSize: 5,
      maxIdleTimeMS: 30000,
      serverSelectionTimeoutMS: 5000,
    });
    await mongoClient.connect();
    logger.info('MongoDB 연결 풀이 초기화되었습니다.');
  }
  return mongoClient;
};

// 개선된 MongoDB 삽입 함수
const insertMongoDBFast = async (collectionName: string, documents: any[]) => {
  const client = await getMongoClient();
  const startTime = Date.now();

  try {
    const db = client.db(dbName);
    const collection = db.collection(collectionName);

    // 1. 병렬 처리를 위한 배치 분할
    const maxBatchSize = 10 * 1024 * 1024; // 10MB로 증가
    const maxDocumentsPerBatch = 1000; // 문서 개수 제한도 추가
    const batches: any[][] = [];
    let currentBatch: any[] = [];
    let currentBatchSize = 0;

    for (const doc of documents) {
      const docSize = JSON.stringify(doc).length;

      if (docSize > 15 * 1024 * 1024) {
        logger.warn(`문서가 너무 큽니다 (${docSize} bytes). 스킵합니다.`);
        continue;
      }

      if ((currentBatchSize + docSize > maxBatchSize || currentBatch.length >= maxDocumentsPerBatch)
        && currentBatch.length > 0) {
        batches.push([...currentBatch]);
        currentBatch = [doc];
        currentBatchSize = docSize;
      } else {
        currentBatch.push(doc);
        currentBatchSize += docSize;
      }
    }

    if (currentBatch.length > 0) {
      batches.push(currentBatch);
    }

    // 2. 병렬 삽입 (최대 5개 배치 동시 처리)
    let totalInserted = 0;
    const maxConcurrency = 5;

    for (let i = 0; i < batches.length; i += maxConcurrency) {
      const concurrentBatches = batches.slice(i, i + maxConcurrency);

      const insertPromises = concurrentBatches.map(async (batch, index) => {
        try {
          const result = await collection.insertMany(batch, {
            ordered: false, // 순서 무시로 성능 향상
            writeConcern: { w: 1, j: false } // 저널링 비활성화로 성능 향상
          });
          return result.insertedCount;
        } catch (error) {
          logger.error(`배치 ${i + index} 삽입 실패: ${error}`);
          return 0;
        }
      });

      const results = await Promise.all(insertPromises);
      totalInserted += results.reduce((sum, count) => sum + count, 0);

      logger.info(`배치 ${i + 1}-${Math.min(i + maxConcurrency, batches.length)}/${batches.length} 완료 (${totalInserted}개 삽입됨)`);
    }

    const endTime = Date.now();
    logger.info(`컬렉션 '${collectionName}'에 ${totalInserted}개 문서 삽입 완료 (${endTime - startTime}ms)`);

    return totalInserted;
  } catch (err) {
    logger.error(`MongoDB에 문서 삽입 중 오류 발생: ${err}`);
    throw err;
  }
  // 연결을 닫지 않고 풀에서 재사용
};

app.get('/', (req: Request, res: Response) => {
  res.send('Hello World!');
});

const insertMongoDBSafely = async (collectionName: string, documents: any[]) => {
  const client = new MongoClient(mongoUrl);
  try {
    logger.info(`MongoDB에 연결하여 컬렉션 '${collectionName}'에 문서 삽입을 시도합니다.`);
    await client.connect();
    const db = client.db(dbName);
    const collection = db.collection(collectionName);

    // 큰 문서들을 개별적으로 처리
    const smallBatches: any[][] = [];
    let currentBatch: any[] = [];
    let currentBatchSize = 0;
    const maxBatchSize = 15 * 1024 * 1024; // 15MB (안전 마진)

    for (const doc of documents) {
      const docSize = JSON.stringify(doc).length;

      // 개별 문서가 너무 큰 경우 경고 및 스킵
      if (docSize > 15 * 1024 * 1024) {
        logger.warn(`문서가 너무 큽니다 (${docSize} bytes). 스킵합니다.`);
        continue;
      }

      if (currentBatchSize + docSize > maxBatchSize && currentBatch.length > 0) {
        smallBatches.push([...currentBatch]);
        currentBatch = [doc];
        currentBatchSize = docSize;
      } else {
        currentBatch.push(doc);
        currentBatchSize += docSize;
      }
    }

    if (currentBatch.length > 0) {
      smallBatches.push(currentBatch);
    }

    let totalInserted = 0;
    for (const batch of smallBatches) {
      const result = await collection.insertMany(batch, {
        ordered: false, // 순서 무시로 성능 향상 (30% 빠름)
        writeConcern: { w: 1, j: false } // 저널링 비활성화 (20% 빠름)
      });
      totalInserted += result.insertedCount;
    }

    logger.info(`컬렉션 '${collectionName}'에 ${totalInserted}개의 문서가 성공적으로 삽입되었습니다.`);
  } catch (err) {
    logger.error(`MongoDB에 문서 삽입 중 오류 발생: ${err}`);
    throw err;
  } finally {
    await client.close();
    logger.info('MongoDB 연결이 종료되었습니다.');
  }
};

const sendToRabbitMQ = async (messages: any[]) => {
  let connection;
  try {
    logger.info('RabbitMQ 연결을 시도합니다.');
    connection = await amqp.connect(rabbitmqUrl);
    const channel = await connection.createChannel();
    logger.info('RabbitMQ에 성공적으로 연결되었고 채널이 생성되었습니다.');
    await channel.assertQueue(queueName, { durable: true });
    logger.info(`RabbitMQ 큐 '${queueName}'가 성공적으로 선언되었습니다.`);

    for (let message of messages) {
      message._id = message._id.toString();
      channel.sendToQueue(queueName, Buffer.from(JSON.stringify(message)), { persistent: true });
      logger.info(`RabbitMQ에 메시지 전송: ${JSON.stringify(message._id)}`);
    }
    await channel.close();
    logger.info('RabbitMQ 채널이 닫혔습니다.');
  } catch (error) {
    logger.error(`RabbitMQ 메시지 전송 중 오류 발생: ${error}`);
  } finally {
    if (connection) {
      await connection.close();
      logger.info('RabbitMQ 연결이 종료되었습니다.');
    }
  }
};

async function saveAndDispatchMessages(collectionName: string, messages: any[]) {
  await insertMongoDBSafely(collectionName, messages);
  await sendToRabbitMQ(messages);
}

const processCsv = (filePath: string, uuid: string, apiKey: string, prompt: string) => {
  return new Promise<void>((resolve, reject) => {
    let totalTasks = 0;
    const documents: any[] = [];
    logger.info(`CSV 파일 처리 시작: ${filePath} (UUID: ${uuid})`);
    fs.createReadStream(filePath)
      .pipe(iconv.decodeStream('utf8'))
      .pipe(csv())
      .on('data', async function (this: fs.ReadStream, data) {
        const document: { seq?: number; context?: string; length_count?: number, objectId?: string, apiKey?: string, uuid?: string, prompt?: string } = { uuid, apiKey, prompt };
        if (data.seq) {
          document.seq = data.seq;
        }
        if (data.context) {
          // 큰 텍스트 데이터를 잘라내기 (예: 1MB 제한)
          const maxContextSize = 1024 * 1024; // 1MB
          document.context = data.context.length > maxContextSize
            ? data.context.substring(0, maxContextSize) + '...[truncated]'
            : data.context;
          document.length_count = data.context.length;
        }
        documents.push(document);
        totalTasks++;

        if (documents.length >= 100) {
          logger.info(`CSV 데이터 일시 중지 및 ${documents.length}개 문서 디스패치 (UUID: ${uuid})`);
          this.pause();
          await saveAndDispatchMessages(uuid, documents);
          documents.length = 0;
          this.resume();
          logger.info(`CSV 데이터 처리 재개 (UUID: ${uuid})`);
        }
      })
      .on('end', async () => {
        try {
          if (documents.length > 0) {
            logger.info(`CSV 파일 처리 종료: 남은 ${documents.length}개 문서 디스패치 (UUID: ${uuid})`);
            await saveAndDispatchMessages(uuid, documents);
          }
          await redis.hset(uuid, 'total_tasks', totalTasks);
          fs.unlinkSync(filePath);
          logger.info(`CSV 파일 처리 완료 및 임시 파일 삭제: ${filePath} (UUID: ${uuid})`);
          resolve();
        } catch (error) {
          logger.error(`CSV 파일 처리 중 오류 발생 (end 이벤트): ${error} (UUID: ${uuid})`);
          reject(error);
        }
      })
      .on('error', (error) => {
        logger.error(`CSV 파일 스트림 오류 발생: ${error} (UUID: ${uuid})`);
        reject(error);
      });
  });
};

app.post('/api/llm-request', upload.single('file'), async (req: Request, res: Response) => {
  const { apiKey, name, memo, prompt, email } = req.body;
  const csvFile = req.file;
  const uuid = crypto.randomUUID(); // Generate UUID here

  logger.info(`새로운 LLM 요청 접수 (UUID: ${uuid})`);

  if (!csvFile) {
    logger.warn(`CSV 파일 누락: LLM 요청 처리 불가 (UUID: ${uuid})`);
    res.status(400).send('CSV 파일이 필요합니다.');
    return;
  }
  try {
    logger.info(`UUID: ${uuid}에 대한 요청 처리 시작`);

    // Initialize Redis state for this UUID
    await redis.hset(uuid, 'total_tasks', 0, 'processed_task', 0, 'error_tasks', 0, 'cancel_tasks', 0, 'status', 'pending', 'name', name, 'memo', memo, 'email', email, 'prompt', prompt, 'email_sent', 'pending');
    await redis.sadd(`email:${email}`, uuid); // 이메일을 키로 사용하여 Set에 UUID 추가
    logger.info(`UUID: ${uuid}에 대한 Redis 상태가 초기화되었고, 이메일 인덱스에 추가되었습니다.`);

    await insertMongoDBSafely(uuid, [{
      type: 'metadata',
      name,
      memo,
      prompt,
      email,
      createdAt: new Date()
    }])
    logger.info(`UUID: ${uuid}에 대한 메타데이터가 MongoDB에 저장되었습니다.`);

    await processCsv(csvFile.path, uuid, apiKey, prompt);
    logger.info(`UUID: ${uuid}에 대한 CSV 파일 처리가 완료되었습니다.`);

    res.status(201).send({ message: 'LLM 요청이 처리되었고 데이터가 저장되었습니다.', uuid });
    logger.info(`UUID: ${uuid}에 대한 LLM 요청이 성공적으로 응답되었습니다.`);

  } catch (error) {
    logger.error(`UUID: ${uuid}에 대한 요청 처리 중 오류 발생: ${error}`);
    res.status(500).send('요청 처리 중 오류가 발생했습니다.');
    // Clean up the file in case of an error
    if (csvFile) {
      fs.unlinkSync(csvFile.path);
      logger.warn(`오류 발생으로 인해 임시 파일 삭제: ${csvFile.path} (UUID: ${uuid})`);
    }
  }
});

app.post('/api/llm-request/cancel', async (req: Request, res: Response) => {
  const { uuid } = req.body;
  logger.info(`LLM 요청 취소 요청 접수 (UUID: ${uuid})`);
  if (!uuid) {
    logger.warn('취소 요청에 UUID가 누락되었습니다.');
    res.status(400).send('UUID가 필요합니다.');
    return;
  }

  try {
    logger.info(`UUID: ${uuid}에 대한 요청 취소 처리 시작`);
    await redis.hset(uuid, 'status', 'cancel');
    logger.info(`UUID: ${uuid}에 대한 요청이 성공적으로 취소되었습니다.`);
    res.send(`UUID: ${uuid}에 대한 요청이 취소되었습니다.`);
  } catch (error) {
    logger.error(`UUID: ${uuid}에 대한 요청 취소 중 오류 발생: ${error}`);
    res.status(500).send('요청 취소 중 오류가 발생했습니다.');
  }
});

app.get('/api/llm-request/status', async (req: Request, res: Response) => {
  const uuid = req.query.uuid as string;
  const page = parseInt(req.query.page as string) || 1;
  const limit = parseInt(req.query.limit as string) || 10;
  const skip = (page - 1) * limit;
  const result_status = req.query.result_status as string;

  logger.info(`LLM 요청 상태 조회 요청 접수 (UUID: ${uuid}, 페이지: ${page}, 제한: ${limit})`);

  if (!uuid || typeof uuid !== 'string') {
    logger.warn('상태 조회 요청에 UUID가 누락되었거나 잘못된 형식입니다.');
    res.status(400).send('유효한 UUID가 필요합니다.');
    return;
  }

  let mongoClient: MongoClient | undefined;
  try {
    const hgetData = await redis.hgetall(uuid);

    if (Object.keys(hgetData).length === 0) {
      logger.warn(`Redis에서 UUID: ${uuid}에 대한 상태 정보를 찾을 수 없습니다.`);
      res.status(404).send('UUID를 찾을 수 없습니다.');
      return;
    }

    const { name, memo, processed_task, error_tasks, cancel_tasks, total_tasks, status, prompt } = hgetData;

    //완료 처리 체크
    if (parseInt(processed_task) + parseInt(error_tasks) === parseInt(total_tasks) && status != 'success') {
      await redis.hset(uuid, 'status', 'success');
      logger.info(`All tasks for uuid ${uuid} completed. Status set to 'success'.`);
    }

    mongoClient = new MongoClient(mongoUrl);
    await mongoClient.connect();
    const db = mongoClient.db(dbName);
    const collection = db.collection(uuid);

    let mongoData: any[] = [];
    let totalMongoDocuments = 0;
    if (result_status === 'success') {
      totalMongoDocuments = await collection.countDocuments({ result: { $exists: true } });
      mongoData = await collection.find({ result: { $exists: true } })
        .skip(skip)
        .limit(limit)
        .toArray();
    } else {
      totalMongoDocuments = await collection.countDocuments({ error_result: { $exists: true } });
      mongoData = await collection.find({ error_result: { $exists: true } })
        .skip(skip)
        .limit(limit)
        .toArray();
    }

    res.json({
      uuid,
      name: name || '',
      memo: memo || '',
      prompt: prompt,
      processed_tasks: parseInt(processed_task || '0', 10),
      error_tasks: parseInt(error_tasks || '0', 10),
      cancel_tasks: parseInt(cancel_tasks || '0', 10),
      total_tasks: parseInt(total_tasks || '0', 10),
      status: status || 'unknown',
      mongo_results: mongoData,
      mongo_pagination: {
        total_documents: totalMongoDocuments,
        current_page: page,
        per_page: limit,
        total_pages: Math.ceil(totalMongoDocuments / limit),
      },
    });
    logger.info(`UUID: ${uuid}에 대한 상태 정보가 성공적으로 조회되었습니다.`);
  } catch (error) {
    logger.error(`UUID: ${uuid}에 대한 상태 조회 중 오류 발생: ${error}`);
    res.status(500).send('상태 조회 중 오류가 발생했습니다.');
  } finally {
    if (mongoClient) {
      await mongoClient.close();
    }
  }
});

app.get('/api/llm-request/download-csv/:uuid', async (req: Request, res: Response) => {
  const { uuid } = req.params;

  logger.info(`CSV 다운로드 요청 접수 (UUID: ${uuid})`);

  if (!uuid) {
    logger.warn('CSV 다운로드 요청에 UUID가 누락되었습니다.');
    res.status(400).send('UUID가 필요합니다.');
    return;
  }

  let mongoClient: MongoClient | undefined;
  try {
    mongoClient = new MongoClient(mongoUrl);
    logger.info(`MongoDB 연결 시도 (CSV 다운로드, UUID: ${uuid})`);
    await mongoClient.connect();
    const db = mongoClient.db(dbName);
    const collection = db.collection(uuid);
    logger.info(`MongoDB에 성공적으로 연결되었습니다. 컬렉션 '${uuid}' 사용.`);

    res.setHeader('Content-Type', 'text/csv; charset=UTF-8');
    res.setHeader('Content-Disposition', `attachment; filename=${uuid}.csv`);
    // UTF-8 BOM 추가
    res.write('\uFEFF');

    const stringifier = stringify({ header: true });
    stringifier.pipe(res);

    const cursor = collection.find({ result: { $exists: true } });
    logger.info(`CSV 스트림 시작 (UUID: ${uuid})`);
    for await (const doc of cursor) {
      logger.info(`CSV용 문서 처리: ${JSON.stringify(doc)}`);
      const { seq, context, prompt, result } = doc;
      stringifier.write({ seq, context, result });
    }
    stringifier.end();
    logger.info(`CSV 스트림 종료 (UUID: ${uuid})`);
  } catch (error) {
    logger.error(`UUID: ${uuid}에 대한 CSV 다운로드 중 오류 발생: ${error}`);
    res.status(500).send('CSV 생성 중 오류가 발생했습니다.');
  } finally {
    if (mongoClient) {
      await mongoClient.close();
      logger.info(`MongoDB 연결 종료 (CSV 다운로드, UUID: ${uuid})`);
    }
  }
});

app.get('/api/user/info', async (req: Request, res: Response) => {
  const { name, email } = req.query;

  logger.info(`사용자 정보 배열 조회 요청: name=${name}, email=${email}`);

  if (!name || !email) {
    logger.warn('사용자 정보 조회 요청에 이름 또는 이메일이 누락되었습니다.');
    res.status(400).send('이름과 이메일은 필수입니다.');
  }

  try {
    const emailKey = `email:${email}`;
    const uuids = await redis.smembers(emailKey);

    const results = [];
    for (const uuid of uuids) {
      const data = await redis.hgetall(uuid);
      if (data && data.name === name) {
        results.push({
          uuid: uuid,
          name: data.name,
          memo: data.memo,
          email: data.email,
          status: data.status,
        });
      }
    }

    if (results.length > 0) {
      logger.info(`${results.length}개의 일치하는 사용자 정보를 찾았습니다.`);
    } else {
      logger.warn(`일치하는 요청을 찾지 못했습니다: name=${name}, email=${email}`);
    }

    res.json(results);

  } catch (error) {
    logger.error(`사용자 정보 조회 중 오류 발생: ${error}`);
    res.status(500).send('서버 오류가 발생했습니다.');
  }
});

app.delete('/api/llm-request/delete', async (req: Request, res: Response) => {
  const { email, uuid } = req.body;

  logger.info(`LLM 요청 삭제 요청 접수 (UUID: ${uuid}, Email: ${email})`);

  if (!email || !uuid) {
    logger.warn('삭제 요청에 이메일 또는 UUID가 누락되었습니다.');
    res.status(400).send('이메일과 UUID가 필요합니다.');
  }

  let mongoClient: MongoClient | undefined;
  try {
    const status = await redis.hget(uuid, 'status');

    if (!status) {
      logger.warn(`Redis에서 UUID: ${uuid}에 대한 상태 정보를 찾을 수 없습니다.`);
      res.status(404).send('UUID를 찾을 수 없습니다.');
    }

    if (status !== 'success') {
      logger.warn(`UUID: ${uuid}의 상태가 'success'가 아니므로 삭제할 수 없습니다 (현재 상태: ${status}).`);
      res.status(400).send('요청이 아직 처리 중이므로 삭제할 수 없습니다.');
    }

    logger.info(`UUID: ${uuid} 삭제 절차 시작 (상태: ${status}).`);

    // 1. Redis에서 해시 삭제
    await redis.del(uuid);
    logger.info(`Redis에서 UUID 해시 삭제 완료: ${uuid}`);

    // 2. Redis의 이메일 Set에서 UUID 멤버 삭제
    await redis.srem(`email:${email}`, uuid);
    logger.info(`Redis의 이메일 집합에서 UUID 멤버 삭제 완료: email:${email}, member:${uuid}`);

    // 3. MongoDB에서 컬렉션 삭제
    mongoClient = new MongoClient(mongoUrl);
    await mongoClient.connect();
    const db = mongoClient.db(dbName);
    await db.collection(uuid).drop();
    logger.info(`MongoDB에서 컬렉션 삭제 완료: ${uuid}`);

    res.send({ message: `요청(UUID: ${uuid})이 성공적으로 삭제되었습니다.` });
    logger.info(`UUID: ${uuid}에 대한 삭제 요청이 성공적으로 처리되었습니다.`);

  } catch (error) {
    if (error instanceof Error && error.message.includes('ns not found')) {
      logger.warn(`MongoDB 컬렉션 '${uuid}'을(를) 찾을 수 없어 삭제하지 못했습니다. 이미 삭제되었을 수 있습니다.`);
      res.send({ message: `요청(UUID: ${uuid})이 성공적으로 삭제되었거나 이미 삭제되었습니다.` });
    } else {
      logger.error(`UUID: ${uuid}에 대한 요청 삭제 중 오류 발생: ${error}`);
      res.status(500).send('요청 삭제 중 오류가 발생했습니다.');
    }
  } finally {
    if (mongoClient) {
      await mongoClient.close();
    }
  }
});

app.listen(port, '0.0.0.0', () => {
  logger.info(`Server running at http://localhost:${port}`);
  startBackgroundTask();
});