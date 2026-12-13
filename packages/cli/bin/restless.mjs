#!/usr/bin/env node
// Committed bin wrapper (exec bit in git): imports the built CLI.
// Build first with `npm run build` so ../dist/src/index.js exists.
import { main } from '../dist/src/index.js';

await main();
