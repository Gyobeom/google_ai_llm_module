import dotenv from 'dotenv';

dotenv.config();

export const configs = {
  server: {
    port: Number(process.env.PORT || 3001),
  },
  mongo: {
    url: process.env.MONGO_URL || 'mongodb://localhost:27017',
    dbName: process.env.MONGO_DB_NAME || 'llm_results',
  },
  rabbitmq: {
    url: process.env.RABBITMQ_URL || 'amqp://localhost',
    queueName: process.env.RABBITMQ_QUEUE || 'llm-data-queue',
  },
  redis: {
    host: process.env.REDIS_HOST || '127.0.0.1',
    port: Number(process.env.REDIS_PORT || 6379),
  },
  dashboard: {
    url: process.env.DASHBOARD_URL || 'http://localhost:5173',
  },
  mailConfigs: {
    service: process.env.MAIL_SERVICE || 'gmail',
    user: process.env.MAIL_USER || '',
    pass: process.env.MAIL_PASS || '',
    receiverEmail: process.env.MAIL_RECEIVER_EMAIL || '',
    signature: `
  <br><br>
  <div>
    <table
        style="
            color: rgb(0, 0, 0);
            font-family: 'Malgun Gothic';
            font-size: medium;
            border-collapse: collapse;
            background-image: url('https://ci3.googleusercontent.com/meips/ADKq_NZp9V9bKIt9oxe7EGVljFn_8-HOsf56z92BMY24SrYcWYiIhXbJie_CTjgSk9TjFBPNTJyiRUbfr488_6XoF7rPe02-G1XCouE9YG-cmOCaXtCPsVf4Lng=s0-d-e1-ft#http://www.wisenut.com/wp-content/uploads/2017/08/wisenut_mail.jpg');
            width: 546px;
        "
    >
        <tbody>
            <tr>
                <td style="height: 66px; border-top: 1px solid rgb(22, 10, 103); border-left: 1px solid rgb(22, 10, 103); border-right: 1px solid rgb(22, 10, 103);"></td>
            </tr>
            <tr>
                <td style="padding: 5px; border-left: 1px solid rgb(22, 10, 103); border-right: 1px solid rgb(22, 10, 103); border-bottom: 1px solid rgb(22, 10, 103);">
                    <table style="width: 536px; border-collapse: collapse; font-family: dotum; font-size: 0.75em; line-height: 1.5em;">
                        <tbody>
                            <tr>
                                <td style="padding: 5px; border-top: 1px solid rgb(160, 160, 160);">
                                    <strong>이교범 사원</strong><span style="color: rgb(112, 112, 112);">&nbsp;|&nbsp;</span>AIDX사업부문&nbsp; | AIDX개발본부<span style="color: rgb(112, 112, 112);">&nbsp;</span>
                                    <font color="#666666">| AIDX데이터개발팀<br /></font>FAX.&nbsp;<span style="color: rgb(112, 112, 112);">02-3404-6109</span><br />
                                    Mobile.&nbsp;<span style="color: rgb(112, 112, 112);">010-9404-6663</span>&nbsp; |&nbsp;&nbsp;E-mail.
                                    <a href="mailto:gbl0915@wisenut.co.kr" target="_blank">gbl0915<font color="#1155cc">@wisenut.co.kr</font></a><br />
                                    경기도 성남시 분당구 대왕판교로 644번길 49 DTC타워(1관) 5,6층
                                </td>
                            </tr>
                        </tbody>
                    </table>
                </td>
            </tr>
            <tr>
                <td style="padding: 3px; font-size: 0.7em; color: rgb(98, 98, 98);">
                    상기 메일은 지정된 수신인만을 위한 것이며, 부정경쟁방지 및 영업비밀의 보호에 관한 법률을 포함하여 관계 법령에 따라 보호의 대상이 되는 영업비밀, 기밀정보 등을 포함하고 있을 수 있습니다. 본 문서에 포함된 정보의 전부 또는
                    일부를 무단으로 제3자에게 공개, 배포, 복사 또는 사용하는 것은 엄격히 금지됩니다.
                </td>
            </tr>
        </tbody>
    </table>
</div>
  `
  },
  wikiUser: {
    id: 'Eric B. Duong',
  },
  monitoringPeriod: 7,
  revisionPeriod: 1,
};