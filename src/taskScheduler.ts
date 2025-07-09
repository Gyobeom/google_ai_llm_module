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
  logger.info('요청 태스크 수행 완료 백그라운드 체크...');

  setInterval(async () => {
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
          const type = await redis.type(key);
          if (type == 'hash') {
            const hsetData = await redis.hgetall(key);
            if (hsetData && hsetData.status) {
              if (hsetData.status === 'success' && hsetData.email_sent !== 'sent') {
                logger.info(`작업-UUID: ${key} 요청 수행 완료 됐습니다. 이메일 발송을 진행합니다.`);
                const dashboardUrl = 'http://211.39.140.247:5173'; // TODO: Replace with your actual dashboard URL
                if (hsetData.email && hsetData.email_sent !== 'sent') {
                  await sendCompletionEmail(hsetData.email, key, hsetData.memo || '', dashboardUrl);
                } else if (hsetData.email_sent === 'sent') {
                  logger.info(`이메일-UUID: ${key} 이미 발송된 UUID 입니다. 이메일 알림을 스킵합니다.`);
                } else {
                  logger.warn(`UUID 키에서 이메일을 찾을 수 없습니다.: ${key}. 이메일 알림을 스킵합니다.`);
                }
              } else if (hsetData.status === 'cancel') {
                const processed = parseInt(hsetData.processed_task || '0', 10);
                const errors = parseInt(hsetData.error_tasks || '0', 10);
                const cancelled = parseInt(hsetData.cancel_tasks || '0', 10);
                const total = parseInt(hsetData.total_tasks || '0', 10);

                if (processed + errors + cancelled >= total) {
                  logger.info(`UUID 삭제 요청: ${key} 삭제 진행합니다.`);
                  // Delete MongoDB collection
                  try {
                    await db.collection(key).drop();
                    logger.info(`UUID 몽고 컬렉션 연결: ${key} 컬렉션 삭제`);
                  } catch (mongoErr: any) {
                    if (mongoErr.code === 26) { // 26 is the error code for "ns not found" (collection does not exist)
                      logger.warn(`UUID 몽고 컬렉션: ${key} 찾을 수 없으므로 삭제 하지 않습니다.`);
                    } else {
                      logger.error(`UUID 몽고 컬렉션 삭제 중에 에러 발생: ${key}:`, mongoErr);
                    }
                  }
                  // Delete Redis key
                  await redis.del(key);
                  logger.info(`UUID Redis: ${key} 삭제합니다.`);
                } else {
                  logger.info(`UUID 삭제 취소: ${key} 삭제에 필요한 작업이 진행 되지 않았습니다. (Processed: ${processed}, Errors: ${errors}, Cancelled: ${cancelled}, Total: ${total})`);
                }
              }
            }
          }
        }
      } while (cursor !== '0');

    } catch (error) {
      logger.error('백그라운드 작업 중 에러 발생:', error);
    } finally {
      if (mongoClient) {
        await mongoClient.close();
      }
    }
  }, 60 * 1000); // Run every 1 minutes
};

export default startBackgroundTask;
