import http from 'k6/http';
import { check } from 'k6';

export const options = {
  vus: Number(__ENV.VUS || '12'),
  duration: __ENV.DURATION || '20s',
  summaryTrendStats: ['avg', 'min', 'med', 'max', 'p(50)', 'p(90)', 'p(95)', 'p(99)', 'count'],
};

export default function () {
  const baseUrl = __ENV.BASE_URL;
  const accountId = __ENV.ACCOUNT_ID;
  const keyPrefix = __ENV.KEY_PREFIX || 'k6';
  const payload = JSON.stringify({
    accountId,
    recipient: '+15550001001',
    body: 'benchmark webhook payload',
  });
  const params = {
    headers: {
      'Content-Type': 'application/json',
      'Idempotency-Key': `${keyPrefix}-${__VU}-${__ITER}`,
    },
    timeout: '5s',
  };
  const response = http.post(`${baseUrl}/messages`, payload, params);
  check(response, {
    'message accepted': (r) => r.status === 200 || r.status === 201,
  });
}
