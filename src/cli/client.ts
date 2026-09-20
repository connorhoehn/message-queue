// HTTP client for CLI commands

import { createServiceRequestHeaders } from '@connorhoehn/service-runtime';
import { loadConfig } from '../config.js';

const config = loadConfig();
const baseUrl = process.env.MQ_URL || `http://${config.host}:${config.port}`;

async function request(url: string, init?: RequestInit): Promise<Response> {
  const secret = process.env.MQ_SERVICE_AUTH_SECRET;
  if (!secret?.trim()) return init ? fetch(url, init) : fetch(url);
  const headers = createServiceRequestHeaders({ secret,
    serviceId: process.env.SERVICE_ID || 'mq-cli', audience: 'message-queue' })({
    url, method: init?.method ?? 'GET', body: typeof init?.body === 'string' ? init.body : '',
  });
  return fetch(url, { ...init, headers: { ...init?.headers, ...headers }, redirect: 'error' });
}

export async function httpGet(path: string): Promise<unknown> {
  const response = await request(`${baseUrl}${path}`);
  if (!response.ok) {
    const error = await response.json();
    throw new Error(`HTTP ${response.status}: ${JSON.stringify(error)}`);
  }
  return response.json();
}

export async function httpGetText(path: string): Promise<string> {
  const response = await request(`${baseUrl}${path}`);
  if (!response.ok) {
    throw new Error(`HTTP ${response.status}`);
  }
  return response.text();
}

export async function httpPost(path: string, body: unknown): Promise<unknown> {
  const response = await request(`${baseUrl}${path}`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  });
  if (!response.ok) {
    const error = await response.json();
    throw new Error(`HTTP ${response.status}: ${JSON.stringify(error)}`);
  }
  return response.json();
}

export async function httpDelete(path: string): Promise<unknown> {
  const response = await request(`${baseUrl}${path}`, {
    method: 'DELETE',
  });
  if (!response.ok) {
    const error = await response.json();
    throw new Error(`HTTP ${response.status}: ${JSON.stringify(error)}`);
  }
  return response.json();
}

export async function httpPut(path: string, body: unknown): Promise<unknown> {
  const response = await request(`${baseUrl}${path}`, {
    method: 'PUT',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  });
  if (!response.ok) {
    const error = await response.json();
    throw new Error(`HTTP ${response.status}: ${JSON.stringify(error)}`);
  }
  return response.json();
}

export async function httpPatch(path: string, body: unknown): Promise<unknown> {
  const response = await request(`${baseUrl}${path}`, {
    method: 'PATCH',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  });
  if (!response.ok) {
    const error = await response.json();
    throw new Error(`HTTP ${response.status}: ${JSON.stringify(error)}`);
  }
  return response.json();
}
