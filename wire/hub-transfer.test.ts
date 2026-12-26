import {test,expect} from 'bun:test'
import {Transfer,forward,chunk,limit} from './hub-transfer'

const fixture = Buffer.alloc(262145,42)
const record = {name:'sample.bin', bytes:fixture}
test('only above inline through 50 MiB, bounded RPC, exact bytes',async()=>{
  const hub = new Transfer()
  const args = {peer:'peer-a', path:'/private',text:'fixture'}
  let calls=0
  const result=await forward(async (tool,a)=>{
    expect(tool).toBe('codex_nats_chunk')
    expect(JSON.stringify(a).length).toBeLessThan(1024*1024)
    expect(a.path).toBeUndefined()
    expect(a.data).toBe(fixture.subarray(calls*chunk,(calls+1)*chunk).toString('hex'))
    calls++
    const data=hub.add('one',a)
    if(!data)return {more:true}
    expect(data.bytes.equals(fixture)).toBe(true)
    expect(data.name).toBe(record.name)
    expect(a.peer).toBe('peer-a')
    return {done:true}
  },args,record)
  expect(calls).toBeGreaterThan(1)
  expect(result).toEqual({done:true})
  expect(limit).toBe(52428800)
})
test('bind fragments to a single client and transfer, cap and release on disconnect',()=>{
 const h=new Transfer()
 const start={id:'a'.repeat(32),size:262145,offset:0,name:'a',data:Buffer.alloc(chunk).toString('hex')}
 for(const delta of [{offset:1},{size:262144},{size:limit+1},{data:'???'},{name:'../x'},{data:'64'}]){
  expect(()=>h.add('one',{...start,...delta})).toThrow()
 }
 expect(h.add('one',start)).toBeUndefined()
 expect(()=>h.add('two',start)).toThrow()
 h.leave('two')
 expect(()=>h.add('one',start)).toThrow()
 expect(()=>h.add('one',{...start,offset:chunk,id:'b'.repeat(32)})).toThrow()
 h.leave('one')
 expect(h.add('two',start)).toBeUndefined()
 h.leave('two')
})
test('no retry or silent success on lost fragments',async()=>{
 await expect(forward(async()=>({}),{},record)).rejects.toThrow()
})

const start={id:'a'.repeat(32),size:chunk+1,offset:0,name:'a',data:Buffer.alloc(chunk).toString('hex')}
const last={...start,offset:chunk,data:'64'}

test('only the original client and transfer id can finish at the correct offset',()=>{
  const h=new Transfer()
  h.add('one',start)
  expect(()=>h.add('two',last)).toThrow()
  expect(()=>h.add('one',{...last,id:'b'.repeat(32)})).toThrow()
  for(const data of ['6','6A','6g','64ff','64 ','ZA==']){
    expect(()=>h.add('one',{...last,data})).toThrow()
  }
  expect(h.add('one',last)?.bytes[chunk]).toBe(100)
  expect(h.add('two',start)).toBeUndefined()
  h.leave('two')
})

test('expire after 30 seconds of inactivity, refresh only on accepted fragments',()=>{
  const timers=new Map<number,()=>void>()
  let seq=0
  const h=new Transfer({
    set(fn:()=>void,ms:number){expect(ms).toBe(30000);timers.set(++seq,fn);return seq},
    clear(id:number){timers.delete(id)},
  })
  const first={...start,size:2*chunk+1}
  h.add('one',first)
  expect([...timers.keys()]).toEqual([1])
  expect(()=>h.add('two',{...first,offset:chunk})).toThrow()
  expect([...timers.keys()]).toEqual([1])
  h.add('one',{...first,offset:chunk})
  expect([...timers.keys()]).toEqual([2])
  timers.get(2)!()
  expect(h.add('two',start)).toBeUndefined()
  h.leave('two')
  expect(timers.size).toBe(0)
})
