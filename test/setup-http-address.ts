import request from 'supertest';
import type { Server } from 'node:http';

// Supertest 6 binds an ephemeral wildcard listener but always targets IPv4.
// On macOS an IPv4-only service can own the same numeric port as that IPv6
// listener. Keep the upstream start/close lifecycle; correct only its URL.
// Remove this shim when the pinned Supertest handles the listener's family.
const address = request.Test.prototype.serverAddress;
request.Test.prototype.serverAddress = function (app, path) {
  const url = address.call(this, app, path);
  const bound = (app as Server).address();
  if (bound && typeof bound === 'object' && bound.family === 'IPv6') {
    return url.replace('://127.0.0.1:', '://[::1]:');
  }
  return url;
};
