#!/usr/bin/env node
/**
 * 从 JSON 场景文件读取 producer ID、tenant、分区、quota、throttle time、
 * 重试和 broker 反馈，输出每个请求的允许写入、累计速率、超限请求、
 * 错误重试和恢复条件。所有 broker 状态均为模拟。
 *
 * 用法: node src/cli.js <scenario.json>
 */
import { readFileSync } from 'node:fs';
import { QuotaValidator } from './quota-validator.js';

const file = process.argv[2];
if (!file) {
  console.error('用法: node src/cli.js <scenario.json>');
  process.exit(1);
}

const scenario = JSON.parse(readFileSync(file, 'utf8'));
const validator = new QuotaValidator({ windowMs: scenario.windowMs ?? 1000 });

for (const q of scenario.quotas ?? []) {
  validator.setQuota(q.tenant, q.bytesPerSecond);
}

const decisions = [];
for (const event of scenario.events ?? []) {
  if (event.type === 'submit') {
    decisions.push(validator.submit(event));
  } else if (event.type === 'feedback') {
    decisions.push({ type: 'feedback', ...validator.applyBrokerFeedback(event) });
  }
}

const now = scenario.now ?? Math.max(0, ...decisions.map((d) => d.throttleUntil ?? 0));
const reports = [...validator.tenants.keys()].map((tenant) => validator.report(tenant, now));

console.log(JSON.stringify({ decisions, reports }, null, 2));
