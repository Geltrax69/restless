# @geltraxgt/restless-protocol

Wire format for Restless, protocol version 1: JSON frames over one
WebSocket. Every server data frame (welcome/snapshot/diff/ack) carries
a monotonically increasing per-session `seq`; error/pong don't.

```ts
import { PROTOCOL_VERSION, diff, applyPatch, RestlessError } from "@geltraxgt/restless-protocol";

const patch = diff(oldState, newState);   // PatchOp[]
const next = applyPatch(oldState, patch); // pure, input untouched
```

Patch ops: `{op:"set",path,value}`, `{op:"delete",path}`,
`{op:"splice",path,index,deleteCount,items}` where `path` is
`(string|number)[]`. Arrays diff by common prefix/suffix trim, so
appending a row is one splice and changing one field in one row is
one granular `set`.

Also exports: all frame types (`HelloFrame`, `SnapshotFrame`, …),
`parseClientFrame` / `parseServerFrame` validators (throw
`RestlessError("bad_request")`), `clone`, `deepEqual`, and
`RestlessError` with codes
`unauthorized|forbidden|not_found|bad_request|conflict|internal|version`.

Frame shapes are fixed by CONTRACT.md at the repo root.
