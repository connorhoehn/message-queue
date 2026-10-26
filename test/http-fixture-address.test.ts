import { createServer, type Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import request from 'supertest';

it.each(['IPv4', 'IPv6'])('targets the owned %s listener family', family => {
  const server = { address: () => ({ address: family === 'IPv6' ? '::' : '127.0.0.1', family, port: 12345 }) } as Server;
  const test = new request.Test(server, 'GET', '/fixture');
  expect(test.url).toBe(`http://${family === 'IPv6' ? '[::1]' : '127.0.0.1'}:12345/fixture`);
});

// Real same-number/different-family collision. Opt in on hosts with IPv6;
// ordinary suite coverage above remains portable to IPv4-only CI runners.
(process.env.MQ_IPV6_TEST === '1' ? it : it.skip)('never sends to the IPv4 service sharing a fixture port', async () => {
  let foreignRequests = 0;
  const ipv4 = createServer((_request, response) => { foreignRequests++; response.writeHead(405).end(); });
  const ipv6 = createServer((_request, response) => response.end('owned fixture'));
  await new Promise<void>(resolve => ipv4.listen(0, '127.0.0.1', resolve));
  try {
    await new Promise<void>((resolve, reject) => {
      ipv6.once('error', reject);
      ipv6.listen({ port: (ipv4.address() as AddressInfo).port, host: '::', ipv6Only: true }, resolve);
    });
    await request(ipv6).get('/').expect(200, 'owned fixture');
    expect(foreignRequests).toBe(0);
  } finally {
    ipv4.closeAllConnections(); ipv6.closeAllConnections();
    await Promise.all([ipv4, ipv6].map(server => new Promise<void>(resolve => server.close(() => resolve()))));
  }
});
