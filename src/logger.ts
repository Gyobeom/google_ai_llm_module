import winston from 'winston';
import 'winston-daily-rotate-file';

const logFormat = winston.format.combine(
  winston.format((info) => {
    info.timestamp = new Date().toLocaleString('ko-KR', { timeZone: 'Asia/Seoul' });
    return info;
  })(),
  winston.format.printf((info) => `${info.timestamp} ${info.level}: ${info.message}`),
);

const transport = new winston.transports.DailyRotateFile({
  filename: 'logs/application-%DATE%.log',
  datePattern: 'YYYY-MM-DD',
  zippedArchive: true,
  maxSize: '20m',
  maxFiles: '14d',
  format: logFormat,
});

const logger = winston.createLogger({
  transports: [
    transport,
    new winston.transports.Console({
      format: winston.format.combine(
        winston.format.colorize(),
        logFormat,
      ),
    }),
  ],
});

export default logger;
