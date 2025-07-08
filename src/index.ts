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


const app = express();
const port = 3001;
app.use(express.json());
app.use(cors());
const upload = multer({ dest: 'uploads/' });

// MongoDB Connection URL
const mongoUrl = 'mongodb://localhost:27017';
const dbName = 'llm_results';

// RabbitMQ Connection URL and Queue Name
const rabbitmqUrl = 'amqp://localhost';
const queueName = 'llm-data-queue';

// Redis Client
const redis = new Redis(); // Connects to 127.0.0.1:6379 by default

app.get('/', (req: Request, res: Response) => {
  res.send('Hello World!');
});

const insertMongoDB = async (collectionName: string, documents: any) => {
  const client = new MongoClient(mongoUrl);
  try {
    await client.connect();
    const db = client.db(dbName);
    const collection = db.collection(collectionName);
    await collection.insertMany(documents);
  } catch (err) {
    logger.error(err);
  } finally {
    await client.close();
  }
}

const sendToRabbitMQ = async (messages: any[]) => {
  let connection;
  try {
    connection = await amqp.connect(rabbitmqUrl);
    const channel = await connection.createChannel();
    await channel.assertQueue(queueName, { durable: true });

    for (let message of messages) {
      message._id = message._id.toString();
      channel.sendToQueue(queueName, Buffer.from(JSON.stringify(message)), { persistent: true });
      logger.info(`Sent message to RabbitMQ: ${JSON.stringify(message._id)}`);
    }
    await channel.close();
  } catch (error) {
    logger.error('Error sending message to RabbitMQ:', error);
  } finally {
    if (connection) {
      await connection.close();
    }
  }
};

async function saveAndDispatchMessages(collectionName: string, messages: any[]) {
  await insertMongoDB(collectionName, messages);
  await sendToRabbitMQ(messages);
}

const processCsv = (filePath: string, uuid: string, apiKey: string, prompt: string) => {
  return new Promise<void>((resolve, reject) => {
    let totalTasks = 0;
    const documents: any[] = [];
    fs.createReadStream(filePath)
      .pipe(iconv.decodeStream('euc-kr'))
      .pipe(csv())
      .on('data', async function (this: fs.ReadStream, data) {
        const document: { seq?: number; context?: string; length_count?: number, objectId?: string, apiKey?: string, uuid?: string, prompt?: string } = { uuid, apiKey, prompt };
        if (data.seq) {
          document.seq = data.seq;
        }
        if (data.context) {
          document.context = data.context;
          document.length_count = data.context.length;
        }
        documents.push(document); // No longer pushing to results array as data is sent to RabbitMQ directly
        totalTasks++;
        if (documents.length > 100) {
          this.pause();
          await saveAndDispatchMessages(uuid, documents);
          documents.length = 0;
          this.resume();
        }
      })
      .on('end', async () => {
        try {
          if (documents.length > 0) {
            await saveAndDispatchMessages(uuid, documents);
          }
          // Update total_tasks in Redis after all CSV rows are processed
          await redis.hset(uuid, 'total_tasks', totalTasks);
          fs.unlinkSync(filePath); // Clean up the uploaded file
          resolve();
        } catch (error) {
          reject(error);
        }
      })
      .on('error', (error) => {
        reject(error);
      });
  });
};

app.post('/api/llm-request', upload.single('file'), async (req: Request, res: Response) => {
  const { apiKey, uuid, name, memo, prompt, email } = req.body;
  const csvFile = req.file;

  if (!uuid || !csvFile) {
    logger.warn('UUID or CSV file is missing');
    res.status(400).send('UUID and CSV file are required.');
    return;
  }
  try {
    logger.info(`Processing request for UUID: ${uuid}`);

    // Initialize Redis state for this UUID
    await redis.hset(uuid, 'total_tasks', 0, 'processed_task', 0, 'error_tasks', 0, 'cancel_tasks', 0, 'status', 'pending', 'name', name, 'memo', memo, 'email', email, 'email_sent', 'pending');
    logger.info(`Redis state initialized for UUID: ${uuid}`);

    await insertMongoDB(uuid, [{
      type: 'metadata',
      name,
      memo,
      prompt,
      email,
      createdAt: new Date()
    }])

    await processCsv(csvFile.path, uuid, apiKey, prompt);

    res.status(201).send(`LLM request processed and data stored.`);

  } catch (error) {
    logger.error('Error processing request:', error);
    res.status(500).send('An error occurred while processing your request.');
    // Clean up the file in case of an error
    if (csvFile) {
      fs.unlinkSync(csvFile.path);
    }
  }
});

app.post('/api/llm-request/cancel', async (req: Request, res: Response) => {
  const { uuid } = req.body;
  if (!uuid) {
    logger.warn('UUID is missing from cancel request');
    res.status(400).send('UUID is required.');
  }

  try {
    logger.info(`Canceling request for UUID: ${uuid}`);
    await redis.hset(uuid, 'status', 'cancel');
    logger.info(`Request for UUID: ${uuid} has been canceled.`);
    res.send(`Request for UUID: ${uuid} has been canceled.`);
  } catch (error) {
    logger.error(`Error canceling request for UUID: ${uuid}`, error);
    res.status(500).send('An error occurred while canceling the request.');
  }
});

app.get('/api/llm-request/status', async (req: Request, res: Response) => {
  const { uuid } = req.query;
  const page = parseInt(req.query.page as string) || 1;
  const limit = parseInt(req.query.limit as string) || 10;
  const skip = (page - 1) * limit;

  if (!uuid) {
    logger.warn('UUID is missing from status request');
    res.status(400).send('UUID is required.');
  }

  let mongoClient: MongoClient | undefined;
  try {
    const hsetData = await redis.hgetall(uuid as string);

    if (Object.keys(hsetData).length === 0) {
      logger.warn(`Status request for non-existent UUID: ${uuid}`);
      res.status(404).send('UUID not found.');
    }

    const { name, memo, processed_task, error_tasks, cancel_tasks, total_tasks, status } = hsetData;

    mongoClient = new MongoClient(mongoUrl);
    await mongoClient.connect();
    const db = mongoClient.db(dbName);
    const collection = db.collection(uuid as string);

    const mongoData = await collection.find({ result: { $exists: true } })
      .skip(skip)
      .limit(limit)
      .toArray();

    const totalMongoDocuments = await collection.countDocuments({ result: { $exists: true } });

    res.json({
      uuid,
      name: name || '',
      memo: memo || '',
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
  } catch (error) {
    logger.error(`Error getting status for UUID: ${uuid}`, error);
    res.status(500).send('An error occurred while retrieving the status.');
  } finally {
    if (mongoClient) {
      await mongoClient.close();
    }
  }
});

app.get('/api/llm-request/download-csv/:uuid', async (req: Request, res: Response) => {
  const { uuid } = req.params;

  if (!uuid) {
    logger.warn('UUID is missing from download-csv request');
    res.status(400).send('UUID is required.');
    return;
  }

  let mongoClient: MongoClient | undefined;
  try {
    mongoClient = new MongoClient(mongoUrl);
    await mongoClient.connect();
    const db = mongoClient.db(dbName);
    const collection = db.collection(uuid);

    res.setHeader('Content-Type', 'text/csv; charset=UTF-8');
    res.setHeader('Content-Disposition', `attachment; filename=${uuid}.csv`);
    // UTF-8 BOM 추가
    res.write('\uFEFF');

    const stringifier = stringify({ header: true });
    stringifier.pipe(res);

    const cursor = collection.find({ result: { $exists: true } });
    for await (const doc of cursor) {
      logger.info(`Processing document for CSV: ${JSON.stringify(doc)}`);
      const { seq, context, result } = doc;
      stringifier.write({ seq, context, result });
    }
    stringifier.end();
    logger.info(`CSV stream ended for UUID: ${uuid}`);
  } catch (error) {
    logger.error(`Error downloading CSV for UUID: ${uuid}:`, error);
    res.status(500).send('An error occurred while generating the CSV.');
  } finally {
    if (mongoClient) {
      await mongoClient.close();
    }
  }
});

app.listen(port, () => {
  logger.info(`Server running at http://localhost:${port}`);
  startBackgroundTask();
});