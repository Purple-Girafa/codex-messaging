import {test,expect} from 'bun:test'
import {pick} from './priority'

test('inbox is fallback only, keep live session order',()=>{
 const inbox={handle:'inbox',seq:1}
 const a={handle:'a',seq:2}
 const b={handle:'b',seq:3}
 expect(pick([inbox])).toBe(inbox)
 expect(pick([inbox,b,a])).toBe(a)
 expect(pick([inbox,b])).toBe(b)
 expect(pick([])).toBeUndefined()
})
