# Three avoidable allocations in the Redis client

1. **Hash field and set member expiry.** The argument count is known before building the command.
   Filling the final array directly avoids a temporary list, its backing arrays and a final copy.
   The message still gets a snapshot of the caller's array.
2. **Sorted set ranges with LIMIT.** The five or six arguments after the key fit existing
   `Message.Create` overloads. Passing them directly saves one array per paged request.
3. **CLIENT LIST.** Splitting each line allocated an array, a string per token and another
   string per field name. Scanning spans keeps the raw line and the existing value parsers.

## Allocated bytes per call

| Case | Before | After |
| --- | ---: | ---: |
| HEXPIRE, one field | 392 | 272 |
| HEXPIRE GT, two fields | 520 | 248 |
| SEXPIRE, 32 members | 1,416 | 712 |
| HPTTL, two fields | 456 | 336 |
| ZRANGEBYSCORE LIMIT 5 20 | 232 | 200 |
| ZRANGEBYSCORE WITHSCORES LIMIT 5 20 | 248 | 216 |
| ZRANGEBYLEX LIMIT 5 20 | 296 | 264 |
| CLIENT LIST, 100 IPv4 lines | 255,048 | 108,648 |

Measured against `ec723598` in Release on Linux x64, .NET 10.0.16, with tiered compilation
disabled. A local harness measured `GC.GetAllocatedBytesForCurrentThread()` after warmup.
It captured messages at `ExecuteSync` with prebuilt inputs (100,000 calls per sample) and
called `ClientInfo.TryParse` on 100 repeats of the IPv4 test line (100 calls per sample).
The figures cover client-side allocations only. Across 374 command variants, serialized
RESP bytes, argument counts and flags matched the baseline.
