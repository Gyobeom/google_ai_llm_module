import Redis from 'ioredis';
import { MongoClient } from 'mongodb';
import logger from './logger';
import nodemailer from 'nodemailer';
import { configs } from './configs';

// Configure Nodemailer transporter
const transporter = nodemailer.createTransport({
  service: configs.mailConfigs.service,
  auth: {
    user: configs.mailConfigs.user,
    pass: configs.mailConfigs.pass  // Google 앱 비밀번호 사용
  }
});

const sendCompletionEmail = async (to: string, uuid: string, memo: string, dashboardUrl: string) => {
  const mailOptions = {
    from: configs.mailConfigs.user, // Sender address
    to: to, // List of recipients
    subject: `[데이터 사업부 LLM 요청 완료 안내] ${memo}`, // Subject line
    html: `
      <p>요청 하신 LLM 작업이 완료되었습니다.</p>
      <p><strong>UUID:</strong> ${uuid}</p>
      <p><strong>Memo:</strong> ${memo}</p>
      <p>대시보드에서 요청 결과를 확인하세요.: <a href="${dashboardUrl}">LLM 요청 대시보드</a></p>
    ` + configs.mailConfigs.signature, // html body
  };

  try {
    await transporter.sendMail(mailOptions);
    logger.info(`Completion email sent to ${to} for UUID: ${uuid}`);
    await redis.hset(uuid, 'email_sent', 'sent'); // Update Redis after successful email dispatch
  } catch (error) {
    logger.error(`Failed to send completion email to ${to} for UUID: ${uuid}:`, error);
  }
};

const redis = new Redis(); // Connects to 127.0.0.1:6379 by default
const mongoUrl = 'mongodb://localhost:27017';
const dbName = 'llm_results';

const startBackgroundTask = () => {
  logger.info('Starting background task scheduler...');

  setInterval(async () => {
    logger.info('Running scheduled background task...');
    let mongoClient: MongoClient | undefined;
    try {
      mongoClient = new MongoClient(mongoUrl);
      await mongoClient.connect();
      const db = mongoClient.db(dbName);

      let cursor = '0';
      do {
        const [nextCursor, keys] = await redis.scan(cursor, 'MATCH', '*', 'COUNT', 100);
        cursor = nextCursor;

        for (const key of keys) {
          // Skip internal Redis keys if any, or keys not related to UUIDs
          // For now, we assume all keys are UUIDs for LLM requests
          const hsetData = await redis.hgetall(key);
          if (hsetData && hsetData.status) {
            if (hsetData.status === 'success' && hsetData.email_sent !== 'sent') {
              logger.info(`Task for UUID: ${key} is successful. Sending email and cleaning up.`);
              const dashboardUrl = 'http://211.39.140.247:5173'; // TODO: Replace with your actual dashboard URL
              if (hsetData.email && hsetData.email_sent !== 'sent') {
                await sendCompletionEmail(hsetData.email, key, hsetData.memo || '', dashboardUrl);
              } else if (hsetData.email_sent === 'sent') {
                logger.info(`Email for UUID: ${key} already sent. Skipping email notification.`);
              } else {
                logger.warn(`No email address found for UUID: ${key}. Skipping email notification.`);
              }

              // Delete MongoDB collection
              // try {
              //   await db.collection(key).drop();
              //   logger.info(`MongoDB collection for UUID: ${key} dropped.`);
              // } catch (mongoErr: any) {
              //   if (mongoErr.code === 26) { // 26 is the error code for "ns not found" (collection does not exist)
              //     logger.warn(`MongoDB collection for UUID: ${key} not found, skipping drop.`);
              //   } else {
              //     logger.error(`Error dropping MongoDB collection for UUID: ${key}:`, mongoErr);
              //   }
              // }

              // Delete Redis key
              // await redis.del(key);
              // logger.info(`Redis key for UUID: ${key} deleted.`);
            } else if (hsetData.status === 'cancel') {
              const processed = parseInt(hsetData.processed_task || '0', 10);
              const errors = parseInt(hsetData.error_tasks || '0', 10);
              const cancelled = parseInt(hsetData.cancel_tasks || '0', 10);
              const total = parseInt(hsetData.total_tasks || '0', 10);

              if (processed + errors + cancelled >= total) {
                logger.info(`Canceled task for UUID: ${key} is fully processed/accounted for. Cleaning up.`);
                // Delete MongoDB collection
                try {
                  await db.collection(key).drop();
                  logger.info(`MongoDB collection for UUID: ${key} dropped.`);
                } catch (mongoErr: any) {
                  if (mongoErr.code === 26) { // 26 is the error code for "ns not found" (collection does not exist)
                    logger.warn(`MongoDB collection for UUID: ${key} not found, skipping drop.`);
                  } else {
                    logger.error(`Error dropping MongoDB collection for UUID: ${key}:`, mongoErr);
                  }
                }

                // Delete Redis key
                await redis.del(key);
                logger.info(`Redis key for UUID: ${key} deleted.`);
              } else {
                logger.info(`Canceled task for UUID: ${key} is not yet fully processed/accounted for. (Processed: ${processed}, Errors: ${errors}, Cancelled: ${cancelled}, Total: ${total})`);
              }
            }
          }
        }
      } while (cursor !== '0');

    } catch (error) {
      logger.error('Error in background task:', error);
    } finally {
      if (mongoClient) {
        await mongoClient.close();
      }
    }
  }, 5 * 60 * 1000); // Run every 5 minutes
};

export default startBackgroundTask;
