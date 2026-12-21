'use strict';
const assert = require('node:assert/strict');
const test = require('node:test');
const {audit} = require('./audit-rpc-coverage.cjs');
const event = (event, extra={}) => JSON.stringify({fields:{event,request_id:'r',trace_id:'t',span_id:'s',...extra}});
const start = event('rpc.method.started');
const end = event('rpc.method.failed');
const tag = event('rpc.business.failure',{reason:'customer_not_in_catalog'});

test('joins out-of-order events and counts one reason per failed span',async()=>{
  const r = await audit([end,tag,start,tag]);
  assert.equal(r.reason_percent,100);
  assert.equal(r.covered,1);
  assert.equal((await audit([start,event('rpc.method.rejected',{business_reason:'registration_rates_only'})])).covered,1);
});
test('does not credit another hop, invalid reasons or duplicate terminal events',async()=>{
  for(const extra of [event('rpc.business.failure',{span_id:'other',reason:'valid'}),event('rpc.business.failure',{reason:'invalid_reason'}),end]){
    assert.equal((await audit([start,end,extra])).covered,0);
  }
  assert.equal((await audit([start,end,end,tag])).incomplete,1);
});
test('no sample is not 100 percent',async()=>{
  const r=await audit(['bad',event('rpc.method.completed',{span_id:''})]);
  assert.equal(r.reason_percent,null);
  assert.equal(r.unlinked,1);
  assert.equal(r.malformed,1);
  assert.equal(r.paired_percent,0);
});
